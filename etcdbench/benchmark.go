// Package etcdbench measures a local three-member etcd cluster using its v3
// JSON gateway. The caller supplies the server executable.
package etcdbench

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Executable      string
	Requests        int
	Concurrency     int
	ValueBytes      int
	DataDir         string // Parent directory for disposable member data.
	ElectionTimeout time.Duration
	Heartbeat       time.Duration
}

type Result struct {
	Requests        int           `json:"requests"`
	Concurrency     int           `json:"concurrency"`
	ValueBytes      int           `json:"value_bytes"`
	Duration        time.Duration `json:"duration"`
	Failover        time.Duration `json:"failover"`
	OpsPerSecond    float64       `json:"ops_per_second"`
	Version         string        `json:"version"`
	ElectionTimeout time.Duration `json:"election_timeout"`
	Heartbeat       time.Duration `json:"heartbeat"`
}

var errMemberExited = errors.New("etcd member exited")

// Benchmark writes distinct keys to a fresh cluster, then kills its leader and
// measures the time until a survivor acknowledges another write.
func Benchmark(ctx context.Context, cfg Config) (result Result, err error) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 50 * time.Millisecond
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 250 * time.Millisecond
	}
	if cfg.Requests < 1 || cfg.Concurrency < 1 || cfg.ValueBytes < 0 {
		return Result{}, errors.New("etcd benchmark requires positive requests and concurrency, and nonnegative value size")
	}
	if cfg.Heartbeat <= 0 || cfg.ElectionTimeout <= 0 || cfg.Heartbeat%time.Millisecond != 0 ||
		cfg.ElectionTimeout%time.Millisecond != 0 || cfg.ElectionTimeout/cfg.Heartbeat < 5 ||
		cfg.ElectionTimeout > 50*time.Second {
		return Result{}, errors.New("etcd requires whole-millisecond intervals and an election timeout between five heartbeats and 50 seconds")
	}
	executable, err := exec.LookPath(cfg.Executable)
	if err != nil {
		return Result{}, fmt.Errorf("find etcd executable: %w", err)
	}
	executable, err = filepath.Abs(executable)
	if err != nil {
		return Result{}, err
	}
	if cfg.DataDir == "" {
		cfg.DataDir = os.TempDir()
	}
	base, err := filepath.Abs(cfg.DataDir)
	if err != nil {
		return Result{}, err
	}
	root, err := os.MkdirTemp(base, "raftsim-etcd-")
	if err != nil {
		return Result{}, fmt.Errorf("create benchmark data directory: %w", err)
	}
	clusterCtx, cancel := context.WithCancel(ctx)
	members := make([]member, 3)
	defer func() {
		cancel()
		for i := range members {
			if stopErr := members[i].stop(); stopErr != nil {
				err = errors.Join(err, stopErr)
			}
		}
		if err != nil {
			for _, member := range members {
				if log := tail(member.logPath); log != "" {
					err = errors.Join(err, fmt.Errorf("%s log: %s", member.name, log))
				}
			}
		}
		err = errors.Join(err, os.RemoveAll(root))
	}()
	if err := startMembers(clusterCtx, executable, root, cfg, members); err != nil {
		return Result{}, err
	}

	workers := min(cfg.Requests, cfg.Concurrency)
	transport := &http.Transport{MaxIdleConnsPerHost: workers, IdleConnTimeout: 10 * time.Second}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	probe := &http.Client{Transport: transport, Timeout: 200 * time.Millisecond}
	readyCtx, finishReady := context.WithTimeout(ctx, max(10*time.Second, 4*cfg.ElectionTimeout))
	var leader int
	var version string
	err = retry(readyCtx, func(ctx context.Context) error {
		var statusErr error
		leader, version, statusErr = currentLeader(ctx, probe, members)
		if statusErr != nil {
			return statusErr
		}
		return put(ctx, probe, members[leader].clientURL, "warmup", nil)
	})
	finishReady()
	if err != nil {
		return Result{}, fmt.Errorf("initialize three-member etcd cluster: %w", err)
	}

	value := bytes.Repeat([]byte("v"), cfg.ValueBytes)
	start := time.Now()
	if err := writeWorkload(ctx, client, members[leader].clientURL, cfg.Requests, workers, value); err != nil {
		return Result{}, err
	}
	duration := time.Since(start)
	leader, _, err = currentLeader(ctx, probe, members)
	if err != nil {
		return Result{}, fmt.Errorf("find leader before failover measurement: %w", err)
	}
	start = time.Now()
	if err := members[leader].stop(); err != nil {
		return Result{}, err
	}
	failoverCtx, finishFailover := context.WithTimeout(ctx, max(10*time.Second, 4*cfg.ElectionTimeout))
	defer finishFailover()
	if err := retry(failoverCtx, func(ctx context.Context) error {
		var failures error
		for i, member := range members {
			if i == leader {
				continue
			}
			if err := put(ctx, probe, member.clientURL, "failover", value); err == nil {
				return nil
			} else {
				failures = errors.Join(failures, err)
			}
		}
		return failures
	}); err != nil {
		return Result{}, fmt.Errorf("wait for a survivor write after killing the leader: %w", err)
	}
	return Result{
		Requests: cfg.Requests, Concurrency: cfg.Concurrency, ValueBytes: cfg.ValueBytes,
		Duration: duration, Failover: time.Since(start), OpsPerSecond: float64(cfg.Requests) / duration.Seconds(),
		Version: version, ElectionTimeout: cfg.ElectionTimeout, Heartbeat: cfg.Heartbeat,
	}, nil
}

type member struct {
	name      string
	clientURL string
	peerURL   string
	logPath   string
	process   *os.Process
	done      chan struct{}
}

func startMembers(ctx context.Context, executable, root string, cfg Config, members []member) error {
	// Hold all reservations at once so the addresses are distinct. Release
	// them before startup because etcd opens its own sockets.
	listeners := make([]net.Listener, 0, 2*len(members))
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	for range 2 * len(members) {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			return fmt.Errorf("reserve an etcd port: %w", err)
		}
		listeners = append(listeners, listener)
	}
	cluster := make([]string, len(members))
	for i := range members {
		m := &members[i]
		m.name = fmt.Sprintf("member-%d", i+1)
		m.clientURL = "http://" + listeners[2*i].Addr().String()
		m.peerURL = "http://" + listeners[2*i+1].Addr().String()
		m.logPath = filepath.Join(root, m.name+".log")
		cluster[i] = m.name + "=" + m.peerURL
	}
	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			return fmt.Errorf("release an etcd port: %w", err)
		}
	}
	listeners = nil
	for i := range members {
		m := &members[i]
		cmd := exec.CommandContext(ctx, executable,
			"--name", m.name,
			"--data-dir", filepath.Join(root, m.name),
			"--listen-client-urls", m.clientURL,
			"--advertise-client-urls", m.clientURL,
			"--listen-peer-urls", m.peerURL,
			"--initial-advertise-peer-urls", m.peerURL,
			"--initial-cluster", strings.Join(cluster, ","),
			"--initial-cluster-token", filepath.Base(root),
			"--initial-cluster-state", "new",
			"--heartbeat-interval", strconv.FormatInt(cfg.Heartbeat.Milliseconds(), 10),
			"--election-timeout", strconv.FormatInt(cfg.ElectionTimeout.Milliseconds(), 10),
			"--log-level", "warn",
		)
		cmd.Dir = root
		cmd.Env = cleanEnvironment()
		log, err := os.Create(m.logPath)
		if err != nil {
			return err
		}
		cmd.Stdout, cmd.Stderr = log, log
		startErr := cmd.Start()
		_ = log.Close()
		if startErr != nil {
			return fmt.Errorf("start etcd %s: %w", m.name, startErr)
		}
		m.process = cmd.Process
		m.done = make(chan struct{})
		go func() {
			_ = cmd.Wait()
			close(m.done)
		}()
	}
	return nil
}

func cleanEnvironment() []string {
	var environment []string
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(strings.ToUpper(variable), "ETCD_") {
			environment = append(environment, variable)
		}
	}
	return environment
}

func (m *member) stop() error {
	if m.process == nil {
		return nil
	}
	select {
	case <-m.done:
		return nil
	default:
	}
	if err := m.process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("stop etcd %s: %w", m.name, err)
	}
	<-m.done
	return nil
}

func tail(path string) string {
	file, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer file.Close()
	if info, err := file.Stat(); err == nil && info.Size() > 1500 {
		_, _ = file.Seek(-1500, io.SeekEnd)
	}
	data, _ := io.ReadAll(io.LimitReader(file, 1500))
	return strings.TrimSpace(string(data))
}

func currentLeader(ctx context.Context, client *http.Client, members []member) (int, string, error) {
	for _, member := range members {
		select {
		case <-member.done:
			return 0, "", fmt.Errorf("%w: %s", errMemberExited, member.name)
		default:
		}
	}
	var agreedLeader json.Number
	leader := -1
	version := ""
	for i, member := range members {
		var status struct {
			Header struct {
				MemberID      json.Number `json:"member_id"`
				MemberIDCamel json.Number `json:"memberId"`
			} `json:"header"`
			Leader  json.Number `json:"leader"`
			Version string      `json:"version"`
		}
		if err := post(ctx, client, member.clientURL+"/v3/maintenance/status", []byte("{}"), &status); err != nil {
			return 0, "", err
		}
		if status.Leader == "" || status.Leader == "0" || (agreedLeader != "" && agreedLeader != status.Leader) {
			return 0, "", errors.New("etcd members are electing a leader")
		}
		agreedLeader = status.Leader
		if agreedLeader == status.Header.MemberID || agreedLeader == status.Header.MemberIDCamel {
			leader, version = i, status.Version
		}
	}
	if leader < 0 {
		return 0, "", errors.New("etcd leader is absent from benchmark members")
	}
	return leader, version, nil
}

func retry(ctx context.Context, attempt func(context.Context) error) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := attempt(ctx)
		if err == nil || errors.Is(err, errMemberExited) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func writeWorkload(ctx context.Context, client *http.Client, endpoint string, count, workers int, value []byte) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var tasks sync.WaitGroup
	errs := make(chan error, 1)
	for worker := range workers {
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			for index := worker; index < count; index += workers {
				key := "bench-" + strconv.Itoa(index)
				if err := put(ctx, client, endpoint, key, value); err != nil {
					select {
					case errs <- fmt.Errorf("write etcd key %s: %w", key, err):
						cancel()
					default:
					}
					return
				}
			}
		}()
	}
	tasks.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}

func put(ctx context.Context, client *http.Client, endpoint, key string, value []byte) error {
	payload, err := json.Marshal(struct {
		Key   []byte `json:"key"`
		Value []byte `json:"value"`
	}{Key: []byte(key), Value: value})
	if err != nil {
		return err
	}
	return post(ctx, client, endpoint+"/v3/kv/put", payload, nil)
}

func post(ctx context.Context, client *http.Client, url string, body []byte, result any) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 1024))
		return fmt.Errorf("etcd %s: %s %s", url, response.Status, strings.TrimSpace(string(message)))
	}
	if result != nil {
		return json.NewDecoder(response.Body).Decode(result)
	}
	_, err = io.Copy(io.Discard, response.Body)
	return err
}
