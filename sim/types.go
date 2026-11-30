// Package sim runs Raft nodes on a single-threaded virtual clock.
package sim

import (
	"fmt"

	"raftsim/linear"
	"raftsim/raft"
)

// Config defines all timing and workload-independent simulation parameters.
// Durations are virtual milliseconds. Zero values select the defaults.
type Config struct {
	Nodes           int           `json:"nodes,omitempty"`
	Duration        int64         `json:"duration_ms,omitempty"`
	Seed            uint64        `json:"seed"`
	Mutation        raft.Mutation `json:"mutation,omitempty"`
	ElectionMin     int64         `json:"election_min_ms,omitempty"`
	ElectionMax     int64         `json:"election_max_ms,omitempty"`
	ElectionOffsets []int64       `json:"election_offsets_ms,omitempty"`
	Heartbeat       int64         `json:"heartbeat_ms,omitempty"`
	NetworkMin      int64         `json:"network_min_ms,omitempty"`
	NetworkMax      int64         `json:"network_max_ms,omitempty"`
	DiskLatency     int64         `json:"disk_latency_ms,omitempty"`
	ClientRetry     int64         `json:"client_retry_ms,omitempty"`
	MaxEvents       uint64        `json:"max_events,omitempty"`
	CheckLiveness   bool          `json:"check_liveness,omitempty"`
	Trace           bool          `json:"trace,omitempty"`
}

func (config Config) defaults() Config {
	if config.Nodes == 0 {
		config.Nodes = 3
	}
	if config.Duration == 0 {
		config.Duration = 4000
	}
	if config.ElectionMin == 0 {
		config.ElectionMin = 150
	}
	if config.ElectionMax == 0 {
		config.ElectionMax = 300
	}
	if config.Heartbeat == 0 {
		config.Heartbeat = 45
	}
	if config.NetworkMin == 0 {
		config.NetworkMin = 2
	}
	if config.NetworkMax == 0 {
		config.NetworkMax = 17
	}
	if config.DiskLatency == 0 {
		config.DiskLatency = 3
	}
	if config.ClientRetry == 0 {
		config.ClientRetry = 110
	}
	if config.MaxEvents == 0 {
		config.MaxEvents = 2_000_000
	}
	return config
}

func (config Config) validate() error {
	if config.Nodes < 1 || config.Nodes > 64 {
		return fmt.Errorf("nodes must be between 1 and 64")
	}
	if config.Duration < 1 || config.Duration > 1<<60 {
		return fmt.Errorf("duration must be between 1 and 2^60 milliseconds")
	}
	if config.ElectionMin < 1 || config.ElectionMax < config.ElectionMin ||
		config.Heartbeat < 1 || config.NetworkMin < 1 || config.NetworkMax < config.NetworkMin ||
		config.DiskLatency < 1 || config.ClientRetry < 1 {
		return fmt.Errorf("invalid timer or latency range")
	}
	if config.ElectionMax > 1<<60 || config.Heartbeat > 1<<60 || config.NetworkMax > 1<<60 ||
		config.DiskLatency > 1<<60 || config.ClientRetry > 1<<60 {
		return fmt.Errorf("timer and latency periods must be at most 2^60 milliseconds")
	}
	if config.MaxEvents > 1<<60 {
		return fmt.Errorf("event limit must be at most 2^60")
	}
	if len(config.ElectionOffsets) != 0 && len(config.ElectionOffsets) != config.Nodes {
		return fmt.Errorf("election offsets must be empty or contain one value per node")
	}
	for _, offset := range config.ElectionOffsets {
		if offset < 0 || offset > 1<<60 {
			return fmt.Errorf("election offsets must be between 0 and 2^60 milliseconds")
		}
	}
	return nil
}

type ActionKind string

const (
	Propose         ActionKind = "propose"
	Crash           ActionKind = "crash"
	Restart         ActionKind = "restart"
	Partition       ActionKind = "partition"
	Heal            ActionKind = "heal"
	HealAll         ActionKind = "heal-all"
	ClearFaults     ActionKind = "clear-faults"
	DropNext        ActionKind = "drop-next"
	DuplicateNext   ActionKind = "duplicate-next"
	DelayNext       ActionKind = "delay-next"
	TornWrite       ActionKind = "torn-write"
	LoseSync        ActionKind = "lose-sync"
	LoseAckedSync   ActionKind = "lose-acked-sync"
	Compact         ActionKind = "compact"
	Inject          ActionKind = "inject"
	Replay          ActionKind = "replay"
	RequireLeader   ActionKind = "require-leader"
	RequireComplete ActionKind = "require-complete"
)

// Action is an external intervention. Equal timestamps use schedule order.
// Node zero routes proposals automatically and selects all nodes for Compact.
// A proposal with Retry uses that action's Node for subsequent retry attempts.
// Partition and Heal with Peer zero isolate or reconnect a node on every link.
// Directed changes just the outgoing direction of each selected link.
// Delay is additional latency for a single directed message with DelayNext.
// For message faults and Replay, Node is the sender and Peer is the receiver.
// An optional Message.Kind filters packet selection. Replay also accepts an
// optional Message.Term filter and delivers the most recent matching packet.
type Action struct {
	At       int64        `json:"at_ms"`
	Kind     ActionKind   `json:"kind"`
	Node     int          `json:"node,omitempty"`
	Peer     int          `json:"peer,omitempty"`
	Client   int          `json:"client,omitempty"`
	Command  raft.Command `json:"command"`
	Message  raft.Message `json:"message"`
	Delay    int64        `json:"delay_ms,omitempty"`
	Retry    bool         `json:"retry,omitempty"`
	Directed bool         `json:"directed,omitempty"`
}

func (action Action) validate(config Config) error {
	if action.At < 0 || action.At > config.Duration {
		return fmt.Errorf("action time %d is outside the run", action.At)
	}
	validNode := func(id int) bool { return id >= 1 && id <= config.Nodes }
	switch action.Kind {
	case Propose:
		if action.Node < 0 || action.Node > config.Nodes || action.Client < 0 || action.Command.ID == 0 {
			return fmt.Errorf("proposal has invalid node, client, or command ID")
		}
		switch action.Command.Input.Kind {
		case linear.Put, linear.Get, linear.Delete, linear.CAS:
		default:
			return fmt.Errorf("invalid operation kind %q", action.Command.Input.Kind)
		}
	case Crash, Restart, TornWrite, LoseSync, LoseAckedSync:
		if !validNode(action.Node) {
			return fmt.Errorf("invalid node %d", action.Node)
		}
	case Compact, RequireLeader:
		if action.Node < 0 || action.Node > config.Nodes {
			return fmt.Errorf("invalid node %d", action.Node)
		}
	case Partition, Heal:
		if !validNode(action.Node) || action.Peer < 0 || action.Peer > config.Nodes || action.Node == action.Peer {
			return fmt.Errorf("invalid link %d to %d", action.Node, action.Peer)
		}
	case DropNext, DuplicateNext, DelayNext, Replay:
		if !validNode(action.Node) || !validNode(action.Peer) || action.Node == action.Peer {
			return fmt.Errorf("invalid directed link %d to %d", action.Node, action.Peer)
		}
		if action.Kind == DelayNext && (action.Delay < 1 || action.Delay > 1<<60) {
			return fmt.Errorf("message delay must be between 1 and 2^60 milliseconds")
		}
	case Inject:
		if !validNode(action.Message.From) || !validNode(action.Message.To) || action.Message.From == action.Message.To {
			return fmt.Errorf("invalid injected message from %d to %d", action.Message.From, action.Message.To)
		}
	case RequireComplete:
		if action.Command.ID == 0 {
			return fmt.Errorf("require-complete needs a command ID")
		}
	case HealAll, ClearFaults:
	default:
		return fmt.Errorf("unknown action kind %q", action.Kind)
	}
	return nil
}

// Failure identifies the first violated property and its location in the run.
type Failure struct {
	Kind   string `json:"kind"`
	At     int64  `json:"at_ms"`
	Step   uint64 `json:"step"`
	Node   int    `json:"node,omitempty"`
	Detail string `json:"detail"`
}

func (failure *Failure) Error() string {
	return fmt.Sprintf("%s at %dms (step %d, node %d): %s", failure.Kind, failure.At, failure.Step, failure.Node, failure.Detail)
}

type TraceEvent struct {
	At     int64  `json:"at_ms"`
	Step   uint64 `json:"step"`
	Kind   string `json:"kind"`
	Node   int    `json:"node,omitempty"`
	Detail string `json:"detail,omitempty"`
}

type Result struct {
	Digest    string             `json:"digest"`
	Failure   *Failure           `json:"failure,omitempty"`
	History   []linear.Operation `json:"history"`
	Events    uint64             `json:"events"`
	Duration  int64              `json:"duration_ms"`
	Completed int                `json:"completed"`
	Linear    linear.Report      `json:"linear"`
	Trace     []TraceEvent       `json:"trace,omitempty"`
}

// normalized assigns stable IDs to proposals before a run or shrink. Explicit
// repeated IDs represent retries of the same client operation.
func normalized(actions []Action) []Action {
	result := append([]Action(nil), actions...)
	reserved := make(map[uint64]bool, len(result))
	for _, action := range result {
		if action.Command.ID != 0 {
			reserved[action.Command.ID] = true
		}
	}
	var next uint64 = 1
	for index := range result {
		action := &result[index]
		if action.Kind == Propose && action.Command.ID == 0 {
			for reserved[next] {
				next++
			}
			action.Command.ID = next
			next++
		}
	}
	return result
}
