package real

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"raftsim/linear"
	"raftsim/raft"
)

type BenchmarkConfig struct {
	Requests    int
	Concurrency int
	ValueBytes  int
	DataDir     string
	ElectionMin time.Duration
	ElectionMax time.Duration
	Heartbeat   time.Duration
}

type BenchmarkResult struct {
	Requests     int           `json:"requests"`
	Concurrency  int           `json:"concurrency"`
	ValueBytes   int           `json:"value_bytes"`
	Duration     time.Duration `json:"duration_ns"`
	OpsPerSecond float64       `json:"ops_per_second"`
	Failover     time.Duration `json:"failover_ns"`
}

// Benchmark measures acknowledged TCP puts and the first successful write
// after stopping the leader in a three-member cluster with separate WALs.
func Benchmark(ctx context.Context, cfg BenchmarkConfig) (result BenchmarkResult, err error) {
	if cfg.Requests <= 0 || cfg.Concurrency <= 0 || cfg.ValueBytes < 0 || cfg.ValueBytes > 1<<20 {
		return result, fmt.Errorf("benchmark needs positive requests and concurrency, and a value size between 0 and %d bytes", 1<<20)
	}
	dir, err := os.MkdirTemp(cfg.DataDir, "raftsim-bench-")
	if err != nil {
		return result, err
	}
	defer func() {
		if removeErr := os.RemoveAll(dir); err == nil {
			err = removeErr
		}
	}()
	cluster, peers, err := startBenchmarkCluster(cfg, dir, 0)
	if err != nil {
		return result, err
	}
	defer func() {
		for _, node := range cluster {
			if closeErr := node.Close(); err == nil {
				err = closeErr
			}
		}
	}()
	value := strings.Repeat("x", cfg.ValueBytes)
	leader, err := benchmarkWritableLeader(ctx, peers, 0, benchmarkPut(1, "warmup", value))
	if err != nil {
		return result, fmt.Errorf("wait for first write: %w", err)
	}
	result = BenchmarkResult{Requests: cfg.Requests, Concurrency: cfg.Concurrency, ValueBytes: cfg.ValueBytes}
	result.Duration, err = benchmarkWrites(ctx, peers[leader], cfg.Requests, cfg.Concurrency, value)
	if err != nil {
		return result, err
	}
	result.OpsPerSecond = float64(cfg.Requests) / result.Duration.Seconds()

	started := time.Now()
	if err := cluster[leader].Close(); err != nil {
		return result, err
	}
	if _, err := benchmarkWritableLeader(ctx, peers, leader, benchmarkPut(uint64(cfg.Requests)+2, "failover", value)); err != nil {
		return result, fmt.Errorf("wait for failover write: %w", err)
	}
	result.Failover = time.Since(started)
	return result, nil
}

func startBenchmarkCluster(cfg BenchmarkConfig, dir string, compactEvery uint64) (map[int]*Runtime, map[int]string, error) {
	const members = 3
	listeners := make(map[int]net.Listener, members)
	peers := make(map[int]string, members)
	cluster := make(map[int]*Runtime, members)
	var started bool
	defer func() {
		if !started {
			for _, listener := range listeners {
				listener.Close()
			}
			for _, node := range cluster {
				node.Close()
			}
		}
	}()
	for id := 1; id <= members; id++ {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, nil, err
		}
		listeners[id], peers[id] = listener, listener.Addr().String()
	}
	for id := 1; id <= members; id++ {
		node, err := Start(Config{
			ID: id, Peers: peers, WALPath: filepath.Join(dir, strconv.Itoa(id)+".wal"),
			Listener: listeners[id], CompactEvery: compactEvery,
			Heartbeat: cfg.Heartbeat, ElectionMin: cfg.ElectionMin, ElectionMax: cfg.ElectionMax,
		})
		if err != nil {
			return nil, nil, err
		}
		cluster[id] = node
		delete(listeners, id)
	}
	started = true
	return cluster, peers, nil
}

func benchmarkWritableLeader(ctx context.Context, peers map[int]string, exclude int, command raft.Command) (int, error) {
	for {
		for id, address := range peers {
			if id == exclude {
				continue
			}
			probe, cancel := context.WithTimeout(ctx, 125*time.Millisecond)
			status, err := RemoteStatus(probe, address)
			if err == nil && status.Role == "leader" {
				_, err = RemotePropose(probe, address, command)
				if err == nil {
					cancel()
					return id, nil
				}
			}
			cancel()
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func benchmarkPut(id uint64, key, value string) raft.Command {
	return raft.Command{ID: id, Input: linear.Input{Kind: linear.Put, Key: key, Value: value}}
}

func benchmarkWrites(ctx context.Context, address string, requests, concurrency int, value string) (time.Duration, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var next atomic.Uint64
	var workers sync.WaitGroup
	var reportOnce sync.Once
	var failure error
	recordFailure := func(err error) {
		reportOnce.Do(func() {
			failure = err
			cancel()
		})
	}
	started := time.Now()
	for i := 0; i < min(concurrency, requests); i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			conn, err := dialRemote(ctx, address)
			if err != nil {
				recordFailure(err)
				return
			}
			defer conn.Close()
			for index := next.Add(1); index <= uint64(requests); index = next.Add(1) {
				command := benchmarkPut(index+1, "key-"+strconv.FormatUint(index, 10), value)
				if _, err := proposeRemote(ctx, conn, command); err != nil {
					recordFailure(fmt.Errorf("write %d: %w", index, err))
					return
				}
			}
		}()
	}
	workers.Wait()
	return time.Since(started), failure
}
