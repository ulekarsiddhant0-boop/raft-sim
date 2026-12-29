package real

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"raftsim/linear"
	"raftsim/raft"
)

func TestTCPWALFailoverAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	// Give generous election margins so -race scheduling jitter on shared CI runners
	// does not trigger spurious re-elections during steady-state compaction writes.
	cfg := BenchmarkConfig{Heartbeat: 40 * time.Millisecond, ElectionMin: 200 * time.Millisecond, ElectionMax: 400 * time.Millisecond}
	cluster, peers, err := startBenchmarkCluster(cfg, dir, 3)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, node := range cluster {
			node.Close()
		}
	})
	leader, err := benchmarkWritableLeader(ctx, peers, 0, benchmarkPut(1, "before", "value"))
	if err != nil {
		t.Fatal(err)
	}
	for id, address := range peers {
		if id != leader {
			if _, err := RemotePropose(ctx, address, benchmarkPut(20, "follower", "rejected")); !errors.Is(err, ErrNotLeader) {
				t.Fatalf("follower write returned %v, want redirect", err)
			}
		}
	}
	for id := uint64(2); id <= 8; id++ {
		leader, err = benchmarkWritableLeader(ctx, peers, 0, benchmarkPut(id, "other", "another"))
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, address := range peers {
		waitForStatus(t, ctx, address, func(status Status) bool { return status.BaseIndex >= 3 })
	}
	if err := cluster[leader].Close(); err != nil {
		t.Fatal(err)
	}
	newLeader, err := benchmarkWritableLeader(ctx, peers, leader, benchmarkPut(9, "after", "failover"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"before", "after"} {
		id := uint64(10)
		if key == "after" {
			id++
		}
		value, err := RemotePropose(ctx, peers[newLeader], raft.Command{ID: id, Input: linear.Input{Kind: linear.Get, Key: key}})
		if err != nil || !value.Found || value.Value == "" {
			t.Fatalf("get %q after failover: %+v %v", key, value, err)
		}
	}
	restarted, err := Start(Config{
		ID: leader, Peers: peers, WALPath: filepath.Join(dir, strconv.Itoa(leader)+".wal"),
		Heartbeat: cfg.Heartbeat, ElectionMin: cfg.ElectionMin, ElectionMax: cfg.ElectionMax, CompactEvery: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	cluster[leader] = restarted
	waitForStatus(t, ctx, peers[leader], func(status Status) bool {
		return status.Leader == newLeader && status.Applied >= 13 && status.BaseIndex >= 3
	})
}

func TestPersistenceFailureClosesRuntimeWithoutReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	failure := errors.New("disk is unavailable")
	node, err := Start(Config{
		ID: 1, Peers: map[int]string{1: "127.0.0.1:0"}, Disk: proposalFailureDisk{failure: failure},
		Heartbeat: 10 * time.Millisecond, ElectionMin: 25 * time.Millisecond, ElectionMax: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { node.Close() })
	waitForStatus(t, ctx, node.Addr(), func(status Status) bool { return status.Role == string(raft.Leader) })
	if _, err := node.Propose(ctx, benchmarkPut(1, "x", "value")); !errors.Is(err, ErrClosed) {
		t.Fatalf("proposal returned %v, want runtime closed", err)
	}
	if err := node.Close(); !errors.Is(err, failure) {
		t.Fatalf("runtime returned %v, want persistence error", err)
	}
}

type proposalFailureDisk struct {
	failure error
}

func (disk proposalFailureDisk) Load() (raft.Persistent, error) { return raft.Persistent{}, nil }

func (disk proposalFailureDisk) Save(state raft.Persistent) error {
	for _, entry := range state.Log {
		if entry.Command.ID != 0 {
			return disk.failure
		}
	}
	return nil
}

func TestTCPPeerReadDeadlineAllowsLongHeartbeats(t *testing.T) {
	const electionMax = 12 * time.Second
	server, peer := net.Pipe()
	deadlines := make(chan time.Time, 2)
	network := &tcpNetwork{
		id: 1, inbox: make(chan raft.Message, 1), queues: map[int]chan raft.Message{2: make(chan raft.Message)},
		runtime: &Runtime{stop: make(chan struct{}), clock: &timers{electionMax: electionMax}},
	}
	network.workers.Add(1)
	go network.receive(deadlineReportingConn{Conn: server, deadlines: deadlines})
	defer func() {
		peer.Close()
		network.workers.Wait()
	}()
	var first time.Time
	select {
	case first = <-deadlines:
	case <-time.After(time.Second):
		t.Fatal("new connection did not set a deadline for its first frame")
	}
	peer.SetWriteDeadline(time.Now().Add(time.Second))
	message := raft.Message{Kind: raft.AppendEntries, From: 2, To: 1, Term: 1}
	if err := writeFrame(peer, wireRequest{Kind: wireRaft, Message: &message}); err != nil {
		t.Fatal(err)
	}
	select {
	case next := <-deadlines:
		if next.Sub(first) < electionMax-clientLimit {
			t.Fatalf("Raft connection retained the client idle timeout: deadline moved by %v", next.Sub(first))
		}
	case <-time.After(time.Second):
		t.Fatal("Raft connection did not set a deadline for its next frame")
	}
}

type deadlineReportingConn struct {
	net.Conn
	deadlines chan<- time.Time
}

func (conn deadlineReportingConn) SetReadDeadline(deadline time.Time) error {
	conn.deadlines <- deadline
	return conn.Conn.SetReadDeadline(deadline)
}

func waitForStatus(t *testing.T, ctx context.Context, address string, predicate func(Status) bool) {
	t.Helper()
	for {
		status, err := RemoteStatus(ctx, address)
		if err == nil && predicate(status) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for %s: last status %+v, last error %v: %v", address, status, err, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
