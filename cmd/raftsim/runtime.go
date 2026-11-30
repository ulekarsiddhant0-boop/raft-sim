package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"raftsim/etcdbench"
	"raftsim/linear"
	"raftsim/raft"
	"raftsim/real"
)

func node(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	id := flags.Int("id", 0, "this member's numeric ID")
	membership := flags.String("peers", "", "comma-separated id=host:port list, including this node")
	wal := flags.String("wal", "", "WAL file (default data/node-<id>.wal)")
	compact := flags.Uint64("compact-every", 256, "applied entries between snapshots")
	electionMin := flags.Duration("election-min", 250*time.Millisecond, "minimum election timeout")
	electionMax := flags.Duration("election-max", 500*time.Millisecond, "maximum election timeout")
	heartbeat := flags.Duration("heartbeat", 50*time.Millisecond, "heartbeat interval")
	if err := parse(flags, args); err != nil {
		return err
	}
	peers := make(map[int]string)
	for _, entry := range strings.Split(*membership, ",") {
		key, address, found := strings.Cut(strings.TrimSpace(entry), "=")
		peer, err := strconv.Atoi(key)
		if err != nil || !found || peer <= 0 || peers[peer] != "" {
			return fmt.Errorf("invalid or duplicate peer %q, expected id=host:port", entry)
		}
		if _, _, err := net.SplitHostPort(address); err != nil {
			return err
		}
		peers[peer] = address
	}
	if _, exists := peers[*id]; !exists {
		return fmt.Errorf("-id must name a member in -peers")
	}
	if *wal == "" {
		*wal = filepath.Join("data", fmt.Sprintf("node-%d.wal", *id))
	}
	runtime, err := real.Start(real.Config{
		ID: *id, Peers: peers, WALPath: *wal, CompactEvery: *compact,
		ElectionMin: *electionMin, ElectionMax: *electionMax, Heartbeat: *heartbeat,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "Raft node %d listening on %s\n", *id, runtime.Addr())
	select {
	case <-ctx.Done():
	case <-runtime.Done():
	}
	return runtime.Close()
}

func client(parent context.Context, args []string) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	addresses := flags.String("addresses", "127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103", "comma-separated member addresses")
	op := flags.String("op", "get", "get, put, delete, cas, or status")
	key := flags.String("key", "", "KV key")
	value := flags.String("value", "", "value for put or successful CAS")
	expected := flags.String("expected", "", "value CAS must find when -expected-found is set")
	expectedFound := flags.Bool("expected-found", false, "CAS compares with an existing value")
	id := flags.Uint64("id", 0, "explicit command ID for retries (default random)")
	timeout := flags.Duration("timeout", 3*time.Second, "overall client deadline")
	if err := parse(flags, args); err != nil {
		return err
	}
	members := strings.Split(*addresses, ",")
	for i, member := range members {
		members[i] = strings.TrimSpace(member)
		if _, _, err := net.SplitHostPort(members[i]); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	if *op == "status" {
		var status []real.Status
		for _, address := range members {
			remote, err := real.RemoteStatus(ctx, address)
			if err != nil {
				fmt.Fprintf(os.Stderr, "%s: %v\n", address, err)
				continue
			}
			status = append(status, remote)
		}
		if len(status) == 0 {
			return fmt.Errorf("no node returned its status")
		}
		return printJSON(os.Stdout, status)
	}
	input := linear.Input{Kind: linear.Kind(*op), Key: *key, Value: *value, Expected: *expected, ExpectedFound: *expectedFound}
	switch input.Kind {
	case linear.Get, linear.Put, linear.Delete, linear.CAS:
	default:
		return fmt.Errorf("unknown operation %q", *op)
	}
	for *id == 0 {
		var data [8]byte
		if _, err := rand.Read(data[:]); err != nil {
			return err
		}
		*id = binary.LittleEndian.Uint64(data[:])
	}
	command := raft.Command{ID: *id, Input: input}
	var last error
	for ctx.Err() == nil {
		for _, address := range members {
			attempt, done := context.WithTimeout(ctx, 350*time.Millisecond)
			output, err := real.RemotePropose(attempt, address, command)
			done()
			if err == nil {
				return printJSON(os.Stdout, struct {
					ID     uint64        `json:"id"`
					Output linear.Output `json:"output"`
				}{*id, output})
			}
			last = err
		}
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	return fmt.Errorf("command %d failed: %w (last attempt: %v)", *id, ctx.Err(), last)
}

type benchmarkMetrics struct {
	Requests       int     `json:"requests"`
	Concurrency    int     `json:"concurrency"`
	ValueBytes     int     `json:"value_bytes"`
	WallSeconds    float64 `json:"wall_seconds"`
	OpsPerSecond   float64 `json:"operations_per_second"`
	FailoverMillis float64 `json:"failover_milliseconds"`
}

func benchmark(parent context.Context, args []string) error {
	flags := flag.NewFlagSet("bench", flag.ContinueOnError)
	requests := flags.Int("requests", 1000, "number of successful puts")
	parallel := flags.Int("concurrency", 8, "parallel clients")
	size := flags.Int("value-bytes", 128, "value payload size")
	dataDir := flags.String("data-dir", "", "parent directory for temporary benchmark data")
	electionMin := flags.Duration("election-min", 250*time.Millisecond, "minimum Raft election timeout and etcd election baseline")
	electionMax := flags.Duration("election-max", 500*time.Millisecond, "maximum Raft election timeout")
	heartbeat := flags.Duration("heartbeat", 50*time.Millisecond, "heartbeat interval for both clusters")
	etcd := flags.String("etcd", "", "path to etcd executable for same-host calibration")
	timeout := flags.Duration("timeout", 90*time.Second, "combined benchmark deadline")
	if err := parse(flags, args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, *timeout)
	defer cancel()
	target, err := real.Benchmark(ctx, real.BenchmarkConfig{
		Requests: *requests, Concurrency: *parallel, ValueBytes: *size, DataDir: *dataDir,
		ElectionMin: *electionMin, ElectionMax: *electionMax, Heartbeat: *heartbeat,
	})
	if err != nil {
		return err
	}
	report := struct {
		Raft        benchmarkMetrics  `json:"raftsim"`
		Etcd        *benchmarkMetrics `json:"etcd,omitempty"`
		EtcdVersion string            `json:"etcd_version,omitempty"`
	}{
		Raft: benchmarkMetrics{
			target.Requests, target.Concurrency, target.ValueBytes,
			target.Duration.Seconds(), target.OpsPerSecond, float64(target.Failover) / float64(time.Millisecond),
		},
	}
	if *etcd == "" {
		return printJSON(os.Stdout, report)
	}
	baseline, err := etcdbench.Benchmark(ctx, etcdbench.Config{
		Executable: *etcd, Requests: *requests, Concurrency: *parallel, ValueBytes: *size,
		DataDir: *dataDir, ElectionTimeout: *electionMin, Heartbeat: *heartbeat,
	})
	if err != nil {
		if outputErr := printJSON(os.Stdout, report); outputErr != nil {
			return outputErr
		}
		return fmt.Errorf("etcd calibration: %w", err)
	}
	report.EtcdVersion = baseline.Version
	report.Etcd = &benchmarkMetrics{
		baseline.Requests, baseline.Concurrency, baseline.ValueBytes,
		baseline.Duration.Seconds(), baseline.OpsPerSecond, float64(baseline.Failover) / float64(time.Millisecond),
	}
	return printJSON(os.Stdout, report)
}
