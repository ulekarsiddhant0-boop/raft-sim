// Package raft implements a deterministic, effect-driven replicated log.
package raft

import (
	"encoding/json"
	"fmt"

	"raftsim/linear"
)

type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

type MessageKind string

const (
	RequestVote      MessageKind = "request-vote"
	VoteResponse     MessageKind = "vote-response"
	AppendEntries    MessageKind = "append-entries"
	AppendResponse   MessageKind = "append-response"
	InstallSnapshot  MessageKind = "install-snapshot"
	SnapshotResponse MessageKind = "snapshot-response"
)

// Command IDs must be unique across clients. Retries use the original command
// and ID. Zero identifies Raft's internal no-op.
type Command struct {
	ID    uint64       `json:"id"`
	Input linear.Input `json:"input"`
}

type Entry struct {
	Term    uint64  `json:"term"`
	Command Command `json:"command"`
}

type Snapshot struct {
	Index        uint64                   `json:"index"`
	Term         uint64                   `json:"term"`
	KV           map[string]string        `json:"kv,omitempty"`
	Results      map[uint64]linear.Output `json:"results,omitempty"`
	ResultHashes map[uint64][32]byte      `json:"result_hashes,omitempty"`
}

type Persistent struct {
	Term     uint64   `json:"term"`
	VotedFor int      `json:"voted_for"`
	Log      []Entry  `json:"log,omitempty"`
	Snapshot Snapshot `json:"snapshot"`
}

// LastIndex and EntryAt use absolute indices. The snapshot retains only the
// term and state at its last included index.
func (p Persistent) LastIndex() uint64 { return p.Snapshot.Index + uint64(len(p.Log)) }

func (p Persistent) EntryAt(index uint64) (Entry, bool) {
	if index <= p.Snapshot.Index || index > p.LastIndex() {
		return Entry{}, false
	}
	return p.Log[index-p.Snapshot.Index-1], true
}

func (p Persistent) TermAt(index uint64) (uint64, bool) {
	if index == p.Snapshot.Index {
		return p.Snapshot.Term, true
	}
	entry, ok := p.EntryAt(index)
	return entry.Term, ok
}

func EncodeState(p Persistent) ([]byte, error) { return json.Marshal(p) }

func DecodeState(data []byte) (Persistent, error) {
	if len(data) == 0 {
		return Persistent{}, nil
	}
	var p Persistent
	if err := json.Unmarshal(data, &p); err != nil {
		return Persistent{}, err
	}
	if err := p.validate(); err != nil {
		return Persistent{}, err
	}
	return p, nil
}

func (p Persistent) validate() error {
	if p.VotedFor < 0 || (p.Term == 0 && p.VotedFor != 0) ||
		p.Snapshot.Term > p.Term || (p.Snapshot.Index == 0) != (p.Snapshot.Term == 0) ||
		p.LastIndex() < p.Snapshot.Index {
		return fmt.Errorf("invalid persistent Raft metadata")
	}
	previous := p.Snapshot.Term
	for _, entry := range p.Log {
		if entry.Term == 0 || entry.Term < previous || entry.Term > p.Term {
			return fmt.Errorf("invalid persisted log term %d after %d", entry.Term, previous)
		}
		previous = entry.Term
	}
	return nil
}

type Message struct {
	Kind         MessageKind `json:"kind"`
	From         int         `json:"from"`
	To           int         `json:"to"`
	Term         uint64      `json:"term"`
	VoteGranted  bool        `json:"vote_granted,omitempty"`
	Success      bool        `json:"success,omitempty"`
	PrevIndex    uint64      `json:"prev_index,omitempty"`
	PrevTerm     uint64      `json:"prev_term,omitempty"`
	LastIndex    uint64      `json:"last_index,omitempty"`
	LastTerm     uint64      `json:"last_term,omitempty"`
	LeaderCommit uint64      `json:"leader_commit,omitempty"`
	Index        uint64      `json:"index,omitempty"`
	Entries      []Entry     `json:"entries,omitempty"`
	Snapshot     Snapshot    `json:"snapshot"`
}

type EventKind string

const (
	ElectionTimeout  EventKind = "election-timeout"
	HeartbeatTimeout EventKind = "heartbeat-timeout"
	Receive          EventKind = "receive"
	Propose          EventKind = "propose"
	Compact          EventKind = "compact"
)

type Event struct {
	Kind    EventKind
	Message Message
	Command Command
}

type EffectKind string

const (
	Persist        EffectKind = "persist"
	Send           EffectKind = "send"
	ResetElection  EffectKind = "reset-election"
	ResetHeartbeat EffectKind = "reset-heartbeat"
	Reply          EffectKind = "reply"
	Reject         EffectKind = "reject"
)

type Effect struct {
	Kind     EffectKind
	State    Persistent
	Message  Message
	Command  Command
	Output   linear.Output
	Leader   int
	Conflict bool
}

// Clock, Network and Disk are the runtime ports. Step and Advance expose the
// ports as effects so the Raft core never calls an external implementation.
type Clock interface {
	ResetElection()
	ResetHeartbeat()
}

type Network interface {
	Send(Message)
}

type Disk interface {
	Load() (Persistent, error)
	Save(Persistent) error
}

type View struct {
	ID        int
	Term      uint64
	Role      Role
	Leader    int
	Commit    uint64
	Applied   uint64
	BaseIndex uint64
	State     Persistent
	KV        map[string]string
	Matches   map[int]uint64
}

type Mutation string

const (
	DoubleVote              Mutation = "double-vote"
	DuplicateVotes          Mutation = "duplicate-votes"
	MinorityElection        Mutation = "minority-election"
	IgnoreLogFreshness      Mutation = "ignore-log-freshness"
	StaleVoteResponse       Mutation = "stale-vote-response"
	NoHeartbeatReset        Mutation = "no-heartbeat-reset"
	SkipPrevTerm            Mutation = "skip-prev-term"
	LeaveConflictingTail    Mutation = "leave-conflicting-tail"
	TruncateOnHeartbeat     Mutation = "truncate-on-heartbeat"
	AckBeforePersist        Mutation = "ack-before-persist"
	ForgetVote              Mutation = "forget-vote-on-restart"
	CommitWithoutQuorum     Mutation = "commit-without-quorum"
	CommitOldTerm           Mutation = "commit-old-term"
	FollowerCommitUnmatched Mutation = "follower-commit-unmatched"
	DuplicateAppendAcks     Mutation = "duplicate-append-acks"
	ApplyUncommitted        Mutation = "apply-uncommitted"
	SnapshotKeepConflict    Mutation = "snapshot-keep-conflict"
	SnapshotDropDedup       Mutation = "snapshot-drop-dedup"
)
