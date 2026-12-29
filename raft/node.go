package raft

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"

	"raftsim/linear"
)

// Node is driven serially by a runtime. Step is the only input boundary and
// Advance releases effects that depend on an acknowledged disk save.
type Node struct {
	id       int
	peers    []int
	mutation Mutation
	state    Persistent

	role         Role
	leader       int
	commit       uint64
	applied      uint64
	kv           map[string]string
	results      map[uint64]linear.Output
	resultHashes map[uint64][32]byte

	votes      map[int]bool
	voteCount  int
	next       map[int]uint64
	match      map[int]uint64
	appendAcks map[uint64]int
	effects    []Effect
	dirty      bool
	pending    []Effect
	awaiting   bool
}

func New(id int, peers []int, state Persistent, mutation Mutation) (*Node, error) {
	peers = slices.Clone(peers)
	slices.Sort(peers)
	if id <= 0 || !slices.Contains(peers, id) || peers[0] <= 0 {
		return nil, fmt.Errorf("invalid Raft membership for node %d", id)
	}
	for i := 1; i < len(peers); i++ {
		if peers[i-1] == peers[i] {
			return nil, fmt.Errorf("duplicate Raft member %d", peers[i])
		}
	}
	if err := state.validate(); err != nil {
		return nil, err
	}
	if state.VotedFor != 0 && !slices.Contains(peers, state.VotedFor) {
		return nil, fmt.Errorf("persisted vote for unknown member %d", state.VotedFor)
	}
	if mutation == ForgetVote {
		state.VotedFor = 0
	}
	state = copyState(state)
	return &Node{
		id: id, peers: peers, mutation: mutation, state: state,
		role: Follower, commit: state.Snapshot.Index, applied: state.Snapshot.Index,
		kv: mutableMap(state.Snapshot.KV), results: mutableMap(state.Snapshot.Results),
		resultHashes: mutableMap(state.Snapshot.ResultHashes),
	}, nil
}

func (n *Node) View() View {
	return View{
		ID: n.id, Term: n.state.Term, Role: n.role, Leader: n.leader,
		Commit: n.commit, Applied: n.applied, BaseIndex: n.state.Snapshot.Index,
		State: copyState(n.state), KV: maps.Clone(n.kv), Matches: maps.Clone(n.match),
	}
}

func (n *Node) Step(event Event) []Effect {
	if n.awaiting {
		panic("Raft Step called before disk acknowledged")
	}
	switch event.Kind {
	case ElectionTimeout:
		if n.role != Leader {
			n.campaign()
		}
	case HeartbeatTimeout:
		if n.role == Leader {
			n.broadcast()
			n.emit(Effect{Kind: ResetHeartbeat})
		}
	case Receive:
		n.receive(event.Message)
	case Propose:
		n.propose(event.Command)
	case Compact:
		n.compact()
	}
	effects := n.effects
	n.effects = nil
	if !n.dirty {
		return effects
	}
	n.dirty = false
	n.awaiting = true
	persist := Effect{Kind: Persist, State: copyState(n.state)}
	if n.mutation == AckBeforePersist {
		return append(effects, persist)
	}
	n.pending = effects
	return []Effect{persist}
}

// Advance acknowledges the Persist effect after the runtime has saved it.
func (n *Node) Advance() []Effect {
	if !n.awaiting {
		return nil
	}
	n.awaiting = false
	effects := n.pending
	n.pending = nil
	return effects
}

func (n *Node) emit(effect Effect) { n.effects = append(n.effects, effect) }

func (n *Node) send(message Message) {
	message.From, message.Term = n.id, n.state.Term
	n.emit(Effect{Kind: Send, Message: message})
}

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

func (n *Node) follow(term uint64, leader int) {
	if term > n.state.Term {
		n.state.Term, n.state.VotedFor = term, 0
		n.dirty = true
	}
	n.role, n.leader = Follower, leader
	n.votes, n.next, n.match, n.appendAcks = nil, nil, nil, nil
}

func (n *Node) campaign() {
	n.state.Term++
	n.state.VotedFor, n.role, n.leader = n.id, Candidate, 0
	n.votes, n.voteCount = map[int]bool{n.id: true}, 1
	n.dirty = true
	n.emit(Effect{Kind: ResetElection})
	if n.wonElection() {
		n.becomeLeader()
		return
	}
	lastIndex := n.state.LastIndex()
	lastTerm, _ := n.state.TermAt(lastIndex)
	for _, id := range n.peers {
		if id != n.id {
			n.send(Message{Kind: RequestVote, To: id, LastIndex: lastIndex, LastTerm: lastTerm})
		}
	}
}

func (n *Node) wonElection() bool {
	quorum := n.quorum()
	if n.mutation == MinorityElection {
		quorum = max(1, quorum-1)
	}
	return n.voteCount >= quorum
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.id
	n.next = make(map[int]uint64, len(n.peers))
	n.match = make(map[int]uint64, len(n.peers))
	n.appendAcks = make(map[uint64]int)
	next := n.state.LastIndex() + 1
	for _, id := range n.peers {
		n.next[id] = next
	}
	// The no-op commits earlier entries after an election, even with no clients.
	n.append(Command{})
	n.advanceCommit()
	n.broadcast()
	n.emit(Effect{Kind: ResetHeartbeat})
}

func (n *Node) receive(m Message) {
	if m.To != n.id || m.From == n.id || !slices.Contains(n.peers, m.From) || m.Term == 0 {
		return
	}
	if m.Term > n.state.Term {
		wasLeader := n.role == Leader
		n.follow(m.Term, 0)
		if wasLeader {
			n.emit(Effect{Kind: ResetElection})
		}
	}
	if m.Term < n.state.Term {
		switch m.Kind {
		case RequestVote:
			n.send(Message{Kind: VoteResponse, To: m.From})
		case AppendEntries:
			n.send(Message{Kind: AppendResponse, To: m.From, PrevIndex: m.PrevIndex})
		case InstallSnapshot:
			n.send(Message{Kind: SnapshotResponse, To: m.From})
		case VoteResponse:
			if n.mutation == StaleVoteResponse {
				n.voteResponse(m)
			}
		}
		return
	}
	switch m.Kind {
	case RequestVote:
		n.requestVote(m)
	case VoteResponse:
		n.voteResponse(m)
	case AppendEntries:
		n.receiveAppend(m)
	case AppendResponse:
		n.appendResponse(m)
	case InstallSnapshot:
		n.installSnapshot(m)
	case SnapshotResponse:
		if n.role == Leader && m.Success {
			n.recordMatch(m.From, m.Index)
		}
	}
}

func (n *Node) requestVote(m Message) {
	lastIndex := n.state.LastIndex()
	lastTerm, _ := n.state.TermAt(lastIndex)
	fresh := m.LastTerm > lastTerm || (m.LastTerm == lastTerm && m.LastIndex >= lastIndex)
	canVote := n.state.VotedFor == 0 || n.state.VotedFor == m.From
	grant := (canVote || n.mutation == DoubleVote) && (fresh || n.mutation == IgnoreLogFreshness)
	if grant {
		if n.state.VotedFor != m.From {
			n.state.VotedFor, n.dirty = m.From, true
		}
		n.emit(Effect{Kind: ResetElection})
	}
	n.send(Message{Kind: VoteResponse, To: m.From, VoteGranted: grant})
}

func (n *Node) voteResponse(m Message) {
	if n.role != Candidate || !m.VoteGranted {
		return
	}
	if n.mutation == DuplicateVotes || !n.votes[m.From] {
		n.votes[m.From] = true
		n.voteCount++
	}
	if n.wonElection() {
		n.becomeLeader()
	}
}

func commandInputHash(input linear.Input) [32]byte {
	encoded, _ := json.Marshal(input)
	return sha256.Sum256(encoded)
}

func (n *Node) propose(command Command) {
	if n.role != Leader || command.ID == 0 {
		n.emit(Effect{Kind: Reject, Command: command, Leader: n.leader})
		return
	}
	if output, exists := n.results[command.ID]; exists {
		if prevHash, hasHash := n.resultHashes[command.ID]; hasHash && prevHash != commandInputHash(command.Input) {
			n.emit(Effect{Kind: Reject, Command: command, Leader: n.id, Conflict: true})
			return
		}
		n.emit(Effect{Kind: Reply, Command: command, Output: output, Leader: n.id})
		return
	}
	n.append(command)
	n.advanceCommit()
	n.broadcast()
}

func (n *Node) append(command Command) {
	n.state.Log = append(n.state.Log, Entry{Term: n.state.Term, Command: command})
	n.match[n.id] = n.state.LastIndex()
	n.dirty = true
}

func copySnapshot(snapshot Snapshot) Snapshot {
	snapshot.KV = maps.Clone(snapshot.KV)
	snapshot.Results = maps.Clone(snapshot.Results)
	snapshot.ResultHashes = maps.Clone(snapshot.ResultHashes)
	return snapshot
}

func copyState(state Persistent) Persistent {
	state.Log = slices.Clone(state.Log)
	state.Snapshot = copySnapshot(state.Snapshot)
	return state
}

func mutableMap[K comparable, V any](values map[K]V) map[K]V {
	if values == nil {
		return make(map[K]V)
	}
	return maps.Clone(values)
}
