package sim

import (
	"crypto/sha256"
	"testing"

	"raftsim/linear"
	"raftsim/raft"
)

func TestObservationChecksDurableLogAndSnapshot(t *testing.T) {
	for _, test := range []struct {
		name   string
		active raft.Persistent
		stable raft.Persistent
	}{
		{
			name:   "log",
			active: raft.Persistent{Term: 2, VotedFor: 1, Log: []raft.Entry{{Term: 2}}},
			stable: raft.Persistent{Term: 2, VotedFor: 1},
		},
		{
			name: "snapshot contents",
			active: raft.Persistent{Term: 2, VotedFor: 1, Snapshot: raft.Snapshot{
				Index: 1, Term: 2, KV: map[string]string{"key": "value"},
			}},
			stable: raft.Persistent{Term: 2, VotedFor: 1, Snapshot: raft.Snapshot{Index: 1, Term: 2}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			core, err := raft.New(1, []int{1}, test.active, "")
			if err != nil {
				t.Fatal(err)
			}
			s := simulation{digest: sha256.New(), checks: newInvariants()}
			p := peer{id: 1, core: core, disk: simulatedDisk{stable: test.stable}}
			s.observe(&p, raft.Event{}, nil)
			if failure := s.result.Failure; failure == nil || failure.Kind != "persist-before-effects" {
				t.Fatalf("expected the durability invariant to fail, got %v", failure)
			}
		})
	}
}

func TestLivenessAllowsTimeForElection(t *testing.T) {
	config := Config{Duration: 500, ElectionMin: 100, ElectionMax: 100, NetworkMin: 2, NetworkMax: 2, CheckLiveness: true}
	for _, test := range []struct {
		name   string
		offset []int64
		disk   int64
	}{
		{name: "election offsets", offset: []int64{1000, 1020, 1040}},
		{name: "disk latency", disk: 600},
	} {
		t.Run(test.name, func(t *testing.T) {
			config.ElectionOffsets = test.offset
			config.DiskLatency = test.disk
			if result := Run(config, nil); result.Failure != nil {
				t.Fatal(result.Failure)
			}
		})
	}
}

func TestLivenessWindowsTrackPendingFaults(t *testing.T) {
	// Identical deterministic election timeouts keep all candidates tied.
	config := Config{Duration: 600, ElectionMin: 100, ElectionMax: 100, NetworkMin: 2, NetworkMax: 2, CheckLiveness: true}
	fault := Action{Kind: DropNext, Node: 1, Peer: 2, Message: raft.Message{Kind: raft.AppendEntries}}
	if result := Run(config, []Action{fault}); result.Failure != nil {
		t.Fatal(result.Failure)
	}
	if result := Run(config, []Action{fault, {At: 450, Kind: ClearFaults}}); result.Failure != nil {
		t.Fatal(result.Failure)
	}
	result := Run(config, []Action{fault, {At: 100, Kind: ClearFaults}})
	if result.Failure == nil || result.Failure.Kind != "leadership-progress" {
		t.Fatalf("expected a leadership failure after a fully healthy window, got %v", result.Failure)
	}
}

func TestLivenessAllowsTimeForLateClientRetries(t *testing.T) {
	config := Config{Duration: 750, ElectionMin: 100, ElectionMax: 100, ElectionOffsets: []int64{0, 20, 40},
		NetworkMin: 8, NetworkMax: 8, DiskLatency: 1, ClientRetry: 1, CheckLiveness: true}
	result := Run(config, []Action{{At: 741, Kind: Propose, Retry: true, Command: raft.Command{
		ID: 1, Input: linear.Input{Kind: linear.Put, Key: "key", Value: "value"},
	}}})
	if result.Failure != nil || result.Completed != 0 {
		t.Fatalf("a late client should still be waiting at the deadline: completed %d, failure %v", result.Completed, result.Failure)
	}
}

func TestRetryCanSwitchToAutomaticRouting(t *testing.T) {
	config := Config{Duration: 500, ElectionMin: 100, ElectionMax: 100, ElectionOffsets: []int64{0, 20, 40},
		NetworkMin: 2, NetworkMax: 2, DiskLatency: 1, ClientRetry: 20}
	command := raft.Command{ID: 1, Input: linear.Input{Kind: linear.Put, Key: "key", Value: "value"}}
	result := Run(config, []Action{
		{Kind: Propose, Node: 2, Command: command},
		{At: 10, Kind: Propose, Command: command, Retry: true},
		{At: 400, Kind: RequireComplete, Command: command},
	})
	if result.Failure != nil || result.Completed != 1 || len(result.History) != 1 {
		t.Fatalf("retry should complete the original invocation once: completed %d, failure %v", result.Completed, result.Failure)
	}
}

func TestReplayDigestIgnoresTraceAndShrinkKeepsFirstFailure(t *testing.T) {
	config := Config{Nodes: 1, Duration: 100}
	actions := []Action{{At: 10, Kind: Compact}, {At: 20, Kind: RequireLeader}, {At: 30, Kind: Crash, Node: 1}}
	result := Run(config, actions)
	if result.Failure == nil || result.Failure.Kind != "leadership-progress" {
		t.Fatalf("expected a leadership failure, got %v", result.Failure)
	}
	config.Trace = true
	traced := Run(config, actions)
	if traced.Digest != result.Digest || len(traced.Trace) == 0 || len(result.Trace) != 0 {
		t.Fatalf("trace changed replay digest or was missing: %s, %s, %d events", result.Digest, traced.Digest, len(traced.Trace))
	}
	minimal, reduced := Shrink(config, actions)
	if len(minimal) != 1 || minimal[0].Kind != RequireLeader || reduced.Failure == nil || reduced.Failure.Kind != result.Failure.Kind {
		t.Fatalf("expected a reduced schedule with the same failure, got %+v and %v", minimal, reduced.Failure)
	}
}
