package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"

	"raftsim/linear"
	"raftsim/raft"
	"raftsim/sim"
)

var suite = []raft.Mutation{
	raft.DoubleVote, raft.DuplicateVotes, raft.MinorityElection, raft.IgnoreLogFreshness,
	raft.StaleVoteResponse, raft.NoHeartbeatReset, raft.SkipPrevTerm,
	raft.LeaveConflictingTail, raft.TruncateOnHeartbeat, raft.AckBeforePersist, raft.ForgetVote,
	raft.CommitWithoutQuorum, raft.CommitOldTerm, raft.FollowerCommitUnmatched,
	raft.DuplicateAppendAcks, raft.ApplyUncommitted, raft.SnapshotKeepConflict, raft.SnapshotDropDedup,
}

func knownMutation(mutation raft.Mutation) bool {
	return mutation == "" || slices.Contains(suite, mutation)
}

type trial struct {
	name    string
	config  sim.Config
	actions []sim.Action
}

type kill struct {
	Mutation  raft.Mutation `json:"mutation"`
	Killed    bool          `json:"killed"`
	Seed      *uint64       `json:"seed,omitempty"`
	Scenario  string        `json:"scenario,omitempty"`
	Detection int           `json:"seeds_to_detection,omitempty"`
	Replay    string        `json:"replay_digest,omitempty"`
	Failure   *sim.Failure  `json:"failure,omitempty"`
}

func mutations(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("mutations", flag.ContinueOnError)
	start := flags.Uint64("seed", 1, "first common-corpus seed")
	count := flags.Int("seeds", 40, "maximum number of seeds per mutant")
	out := flags.String("out-dir", "", "write original and minimized failure replays here")
	only := flags.String("only", "", "run one named mutation")
	target := flags.Float64("target", 0.90, "required fraction of mutations killed")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *count < 1 || math.IsNaN(*target) || *target < 0 || *target > 1 {
		return fmt.Errorf("invalid mutation budget or target")
	}
	list := suite
	if *only != "" {
		if !knownMutation(raft.Mutation(*only)) {
			return fmt.Errorf("unknown mutation %q", *only)
		}
		list = []raft.Mutation{raft.Mutation(*only)}
	}
	trials := make([]trial, *count)
	for i := range trials {
		if err := ctx.Err(); err != nil {
			return err
		}
		trials[i] = corpus(*start + uint64(i))
		base := trials[i]
		if result := sim.Run(base.config, base.actions); result.Failure != nil {
			if *out != "" {
				path := filepath.Join(*out, "baseline.json")
				if err := writeReplay(path, detectReplay(base.config, base.actions, result)); err != nil {
					return err
				}
			}
			return fmt.Errorf("healthy Raft failed seed %d (%s): %v", base.config.Seed, base.name, result.Failure)
		}
	}
	results := make([]kill, 0, len(list))
	var detections []int
	for _, mutation := range list {
		record := kill{Mutation: mutation}
		for i, entry := range trials {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry.config.Mutation = mutation
			result := sim.Run(entry.config, entry.actions)
			if result.Failure == nil {
				continue
			}
			if result.Digest != sim.Run(entry.config, entry.actions).Digest {
				return fmt.Errorf("non-deterministic replay for %s at seed %d", mutation, entry.config.Seed)
			}
			detections = append(detections, i+1)
			record = kill{mutation, true, &entry.config.Seed, entry.name, i + 1, result.Digest, result.Failure}
			if *out != "" {
				path := filepath.Join(*out, string(mutation))
				if err := writeReplay(path+".json", detectReplay(entry.config, entry.actions, result)); err != nil {
					return err
				}
				minimal, minimized := sim.Shrink(entry.config, entry.actions)
				if err := writeReplay(path+".min.json", detectReplay(entry.config, minimal, minimized)); err != nil {
					return err
				}
			}
			break
		}
		results = append(results, record)
	}
	slices.Sort(detections)
	var median float64
	if n := len(detections); n > 0 {
		median = float64(detections[(n-1)/2]+detections[n/2]) / 2
	}
	rate := float64(len(detections)) / float64(len(results))
	if err := printJSON(os.Stdout, struct {
		Total       int     `json:"total"`
		Killed      int     `json:"killed"`
		Fraction    float64 `json:"killed_fraction"`
		Median      float64 `json:"median_seeds_to_detection_among_killed"`
		SeedBudget  int     `json:"seed_budget_per_mutation"`
		ReplayCount int     `json:"identical_failure_replays"`
		Cases       []kill  `json:"cases"`
	}{len(results), len(detections), rate, median, *count, len(detections), results}); err != nil {
		return err
	}
	if rate < *target {
		return fmt.Errorf("mutation score %.1f%% falls below target %.1f%%", rate*100, *target*100)
	}
	return nil
}

func corpus(seed uint64) trial {
	config := sim.Config{Seed: seed, Nodes: 3, Duration: 700, ElectionMin: 100, ElectionMax: 100,
		ElectionOffsets: []int64{0, 20, 40}, Heartbeat: 20, NetworkMin: 2, NetworkMax: 2, DiskLatency: 1}
	t := trial{config: config}
	switch seed % 16 {
	case 2:
		t.name = "concurrent campaigns"
		t.config.ElectionOffsets = []int64{0, 0, 40}
	case 3:
		t.name = "duplicated vote on a minority link"
		t.five()
		for peer := 3; peer <= 5; peer++ {
			t.link(0, sim.Partition, 1, peer)
		}
		t.packet(50, sim.DuplicateNext, 2, 1, raft.VoteResponse, 0)
	case 4:
		t.name = "vote response delayed across terms"
		t.link(0, sim.Partition, 3, 0)
		t.packet(50, sim.DelayNext, 2, 1, raft.VoteResponse, 110)
		t.packet(180, sim.DropNext, 2, 1, raft.VoteResponse, 0)
	case 5:
		t.name = "crash, torn journal, and vote recovery"
		t.action(138, sim.Crash, 2)
		t.action(152, sim.Restart, 2)
		t.action(180, sim.TornWrite, 2)
		t.put(185, 1, 1)
		t.action(240, sim.Restart, 2)
	case 6:
		t.name = "snapshot and retry"
		command := sim.Action{At: 132, Kind: sim.Propose, Node: 1, Client: 1, Command: raft.Command{
			ID: 1, Input: linear.Input{Kind: linear.CAS, Key: "snapshot", Value: "created"},
		}}
		t.actions = append(t.actions, command)
		t.action(148, sim.Compact, 1)
		t.action(154, sim.Compact, 2)
		t.action(162, sim.Crash, 1)
		t.action(320, sim.Restart, 1)
		command.At, command.Node = 360, 0
		t.actions = append(t.actions, command)
	case 7:
		t.name = "conflicting uncommitted follower tail"
		t.diverge()
		t.link(345, sim.Heal, 2, 3)
	case 8:
		t.name = "snapshot over a conflicting follower tail"
		t.diverge()
		t.action(332, sim.Compact, 3)
		t.link(345, sim.Heal, 2, 3)
	case 9:
		t.name = "empty heartbeat reordered after append"
		t.packet(125, sim.DelayNext, 1, 2, raft.AppendEntries, 62)
		t.put(135, 1, 1)
	case 10:
		t.name = "duplicated replication acknowledgement on a minority link"
		t.five()
		for peer := 3; peer <= 5; peer++ {
			t.link(137, sim.Partition, 1, peer)
		}
		t.packet(150, sim.DuplicateNext, 2, 1, raft.AppendResponse, 0)
		t.put(151, 1, 1)
	case 11:
		t.name = "stale candidate after successful write"
		t.config.ElectionOffsets = []int64{0, 50, 25}
		t.link(0, sim.Partition, 3, 0)
		t.put(135, 1, 1)
		t.action(173, sim.Crash, 1)
		t.link(176, sim.Heal, 2, 3)
	case 12:
		t.name = "replication batch ends in a previous term"
		t.config.Duration = 1000
		t.config.ElectionOffsets = []int64{0, 130, 550}
		t.link(137, sim.Partition, 1, 3)
		t.actions = append(t.actions, sim.Action{At: 138, Kind: sim.Partition, Node: 2, Peer: 1, Directed: true})
		for id := uint64(1); id <= 128; id++ {
			t.put(145, 1, id)
		}
		t.action(315, sim.Crash, 1)
	case 13:
		t.name = "heartbeat commit index beyond matched prefix"
		t.diverge()
		t.link(341, sim.Heal, 2, 3)
		// Raft permits a leader to send an empty AppendEntries independently
		// of replication. The known leader has committed its term-two no-op.
		t.inject(342, raft.Message{Kind: raft.AppendEntries, From: 3, To: 2, Term: 2,
			PrevIndex: 1, PrevTerm: 1, LeaderCommit: 2})
	case 14:
		t.name = "leader probes a previous index from a different term"
		t.diverge()
		t.action(335, sim.Crash, 3)
		t.link(340, sim.Heal, 1, 4)
		t.link(340, sim.Heal, 1, 5)
		t.link(590, sim.Heal, 2, 4)
	default:
		t.name = "generated workload and faults"
		t.config = sim.Config{Seed: seed, Nodes: 3 + int(seed%2)*2, Duration: 3500}
		t.actions = sim.Generate(seed, t.config)
	}
	return t
}

func (t *trial) five() {
	t.config.Nodes = 5
	t.config.ElectionOffsets = []int64{0, 20, 40, 60, 80}
}

func (t *trial) diverge() {
	t.five()
	for node := 1; node <= 2; node++ {
		for peer := 3; peer <= 5; peer++ {
			t.link(150, sim.Partition, node, peer)
		}
	}
	t.put(156, 1, 1)
	t.put(172, 1, 2)
	t.put(188, 1, 3)
}

func (t *trial) action(at int64, kind sim.ActionKind, node int) {
	t.actions = append(t.actions, sim.Action{At: at, Kind: kind, Node: node})
}

func (t *trial) link(at int64, kind sim.ActionKind, from, to int) {
	t.actions = append(t.actions, sim.Action{At: at, Kind: kind, Node: from, Peer: to})
}

func (t *trial) packet(at int64, kind sim.ActionKind, from, to int, packet raft.MessageKind, delay int64) {
	t.actions = append(t.actions, sim.Action{
		At: at, Kind: kind, Node: from, Peer: to, Delay: delay, Message: raft.Message{Kind: packet},
	})
}

func (t *trial) put(at int64, node int, id uint64) {
	t.actions = append(t.actions, sim.Action{At: at, Kind: sim.Propose, Node: node, Client: int(id),
		Command: raft.Command{ID: id, Input: linear.Input{Kind: linear.Put, Key: "log", Value: fmt.Sprint(id)}},
	})
}

func (t *trial) inject(at int64, message raft.Message) {
	t.actions = append(t.actions, sim.Action{At: at, Kind: sim.Inject, Message: message})
}
