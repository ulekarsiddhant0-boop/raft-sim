package sim

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"

	"raftsim/linear"
	"raftsim/raft"
)

type appliedResult struct {
	index   uint64
	command raft.Command
	output  linear.Output
}

type invariants struct {
	leaders   map[uint64]int
	committed map[uint64]raft.Entry
	frontier  uint64
	outputs   map[uint64]appliedResult
	state     map[string]string
	states    map[uint64][32]byte
}

func newInvariants() invariants {
	return invariants{
		leaders:   make(map[uint64]int),
		committed: make(map[uint64]raft.Entry),
		outputs:   make(map[uint64]appliedResult),
		state:     make(map[string]string),
		states:    map[uint64][32]byte{0: stateHash(nil)},
	}
}

func (s *simulation) observe(p *peer, input raft.Event, effects []raft.Effect) {
	view := p.core.View()
	previous := p.view
	if !p.seen || view.Term != previous.Term || view.Role != previous.Role || view.Commit != previous.Commit ||
		view.Applied != previous.Applied || view.BaseIndex != previous.BaseIndex || view.State.LastIndex() != previous.State.LastIndex() ||
		view.State.VotedFor != previous.State.VotedFor || view.Leader != previous.Leader {
		s.record("state", p.id, fmt.Sprintf("term=%d role=%s leader=%d vote=%d commit=%d applied=%d base=%d last=%d",
			view.Term, view.Role, view.Leader, view.State.VotedFor, view.Commit, view.Applied, view.BaseIndex, view.State.LastIndex()))
	}
	if view.Term < previous.Term {
		s.fail("term-regression", p.id, "term decreased from %d to %d", previous.Term, view.Term)
		return
	}
	if view.Term == previous.Term && previous.State.VotedFor != 0 && view.State.VotedFor != previous.State.VotedFor {
		s.fail("one-vote-per-term", p.id, "term %d changed its vote from %d to %d", view.Term, previous.State.VotedFor, view.State.VotedFor)
		return
	}
	if p.disk.cache == nil {
		stable := p.disk.stable
		if view.State.Term != stable.Term || view.State.VotedFor != stable.VotedFor ||
			!slices.Equal(view.State.Log, stable.Log) || !snapshotsEqual(view.State.Snapshot, stable.Snapshot) {
			s.fail("persist-before-effects", p.id, "observed term, vote, log or snapshot differs from durable state")
			return
		}
	}
	if view.BaseIndex != view.State.Snapshot.Index || view.Applied < view.BaseIndex || view.Applied > view.Commit || view.Commit > view.State.LastIndex() {
		s.fail("apply-committed-only", p.id, "invalid base/applied/commit/last indexes %d/%d/%d/%d",
			view.BaseIndex, view.Applied, view.Commit, view.State.LastIndex())
		return
	}
	if input.Kind != "" && (view.Commit < previous.Commit || view.Applied < previous.Applied) {
		s.fail("commit-regression", p.id, "live commit/applied indexes decreased from %d/%d to %d/%d",
			previous.Commit, previous.Applied, view.Commit, view.Applied)
		return
	}
	s.checkElection(p, previous, view, input)
	if s.result.Failure != nil {
		return
	}
	s.checkRPC(p, previous, view, input, effects)
	if s.result.Failure != nil {
		return
	}
	if !p.seen || previous.BaseIndex != view.BaseIndex || !slices.Equal(previous.State.Log, view.State.Log) {
		s.checkLog(p, previous, view)
		if s.result.Failure != nil {
			return
		}
	}
	s.checkApplied(p, previous, view)
	p.view, p.seen = view, true
}

func (s *simulation) checkElection(p *peer, previous, view raft.View, input raft.Event) {
	if view.Term != previous.Term && (view.Role == raft.Candidate || view.Role == raft.Leader) {
		p.votes = make(map[int]bool)
		if view.State.VotedFor == p.id {
			p.votes[p.id] = true
		}
	}
	message := input.Message
	if p.votes != nil && previous.Role == raft.Candidate && view.Term == previous.Term &&
		input.Kind == raft.Receive && message.Kind == raft.VoteResponse && message.VoteGranted && message.Term == view.Term {
		p.votes[message.From] = true
	}
	if view.Role != raft.Leader {
		return
	}
	if other := s.checks.leaders[view.Term]; other != 0 && other != p.id {
		s.fail("election-safety", p.id, "nodes %d and %d both led term %d", other, p.id, view.Term)
		return
	}
	s.checks.leaders[view.Term] = p.id
	if previous.Role != raft.Leader || previous.Term != view.Term {
		if message.Kind == raft.VoteResponse && message.Term != view.Term {
			s.fail("stale-election-response", p.id, "term %d leader was elected using response term %d", view.Term, message.Term)
			return
		}
		if len(p.votes) <= s.config.Nodes/2 {
			s.fail("election-quorum", p.id, "term %d leader received only %d distinct votes", view.Term, len(p.votes))
			return
		}
		for index := view.BaseIndex + 1; index <= s.checks.frontier; index++ {
			committed := s.checks.committed[index]
			if committed.Term >= view.Term {
				break
			}
			entry, ok := view.State.EntryAt(index)
			if !ok || entry != committed {
				s.fail("leader-completeness", p.id, "term %d leader lacks committed entry %d from term %d", view.Term, index, committed.Term)
				return
			}
		}
	}
	if view.Commit <= previous.Commit {
		return
	}
	entry, exists := view.State.EntryAt(view.Commit)
	if !exists || entry.Term != view.Term {
		s.fail("current-term-commit", p.id, "leader of term %d advanced commit to entry %d of term %d", view.Term, view.Commit, entry.Term)
		return
	}
	witnesses := 0
	for _, id := range s.primaries {
		stable := s.peers[id].disk.stable
		other, exists := stable.EntryAt(view.Commit)
		if (exists && other == entry) || (stable.Snapshot.Index >= view.Commit && s.checks.committed[view.Commit] == entry) {
			witnesses++
		}
	}
	if witnesses <= s.config.Nodes/2 {
		s.fail("replication-quorum", p.id, "entry %d was committed with %d durable copies", view.Commit, witnesses)
	}
}

func (s *simulation) checkRPC(p *peer, previous, view raft.View, input raft.Event, effects []raft.Effect) {
	if input.Kind != raft.Receive {
		return
	}
	message := input.Message
	var reset bool
	for _, effect := range effects {
		if effect.Kind == raft.ResetElection {
			reset = true
		}
		if effect.Kind != raft.Send || effect.Message.To != message.From {
			continue
		}
		switch {
		case message.Kind == raft.RequestVote && effect.Message.Kind == raft.VoteResponse && effect.Message.VoteGranted:
			last := previous.State.LastIndex()
			term, _ := previous.State.TermAt(last)
			if message.LastTerm < term || (message.LastTerm == term && message.LastIndex < last) {
				s.fail("vote-log-freshness", p.id, "granted vote to node %d with log %d/%d behind local %d/%d",
					message.From, message.LastIndex, message.LastTerm, last, term)
			}
			if message.Term != view.Term || view.State.VotedFor != message.From {
				s.fail("invalid-vote-response", p.id, "grant to node %d lacks a matching term and vote", message.From)
			}
		case message.Kind == raft.AppendEntries && effect.Message.Kind == raft.AppendResponse && effect.Message.Success:
			s.checkAppend(p, previous, view, message)
		}
	}
	if message.Kind == raft.AppendEntries && message.Term == view.Term && message.Term >= previous.Term &&
		view.Role == raft.Follower && view.Leader == message.From && !reset {
		s.fail("election-timer-reset", p.id, "append from term %d leader %d did not reset the election timer", message.Term, message.From)
	}
	if message.Kind == raft.InstallSnapshot && view.BaseIndex > previous.BaseIndex && view.BaseIndex == message.Snapshot.Index {
		oldTerm, exists := previous.State.TermAt(view.BaseIndex)
		if view.State.LastIndex() > view.BaseIndex && (!exists || oldTerm != message.Snapshot.Term) {
			s.fail("snapshot-log-conflict", p.id, "installation retained a suffix after a mismatching snapshot at index %d", view.BaseIndex)
		}
	}
}

func (s *simulation) checkAppend(p *peer, previous, view raft.View, message raft.Message) {
	if message.Term != view.Term {
		s.fail("stale-append", p.id, "acknowledged append in term %d while in term %d", message.Term, view.Term)
		return
	}
	term, exists := previous.State.TermAt(message.PrevIndex)
	if (exists && term != message.PrevTerm) || message.PrevIndex > previous.State.LastIndex() {
		s.fail("append-predecessor", p.id, "acknowledged missing or mismatched predecessor %d/%d", message.PrevIndex, message.PrevTerm)
		return
	}
	verified := message.PrevIndex + uint64(len(message.Entries))
	if view.Commit > previous.Commit && view.Commit > verified {
		s.fail("follower-commit-matched-only", p.id, "advanced commit to %d past verified index %d", view.Commit, verified)
		return
	}
	if len(message.Entries) == 0 && view.State.LastIndex() < previous.State.LastIndex() {
		s.fail("heartbeat-preserves-log", p.id, "empty append shortened log from %d to %d", previous.State.LastIndex(), view.State.LastIndex())
		return
	}
	for offset, expected := range message.Entries {
		index := message.PrevIndex + uint64(offset) + 1
		if index <= view.BaseIndex {
			continue
		}
		actual, exists := view.State.EntryAt(index)
		if !exists || actual != expected {
			s.fail("append-acknowledges-stored-entry", p.id, "success for append that did not store index %d", index)
			return
		}
	}
}

func (s *simulation) checkLog(p *peer, previous, view raft.View) {
	if view.Role == raft.Leader && previous.Role == raft.Leader && view.Term == previous.Term {
		for index := max(previous.BaseIndex, view.BaseIndex) + 1; index <= previous.State.LastIndex(); index++ {
			before, _ := previous.State.EntryAt(index)
			after, exists := view.State.EntryAt(index)
			if !exists || before != after {
				s.fail("leader-append-only", p.id, "term %d leader changed its entry at %d", view.Term, index)
				return
			}
		}
	}
	for _, id := range s.primaries {
		other := &s.peers[id]
		if other.id == p.id || !other.seen || other.core == nil {
			continue
		}
		low := max(view.BaseIndex, other.view.BaseIndex) + 1
		high := min(view.State.LastIndex(), other.view.State.LastIndex())
		var firstMismatch uint64
		for index := low; index <= high; index++ {
			left, _ := view.State.EntryAt(index)
			right, _ := other.view.State.EntryAt(index)
			if firstMismatch == 0 && left != right {
				firstMismatch = index
			}
			if left.Term == right.Term && firstMismatch != 0 {
				s.fail("log-matching", p.id, "logs of nodes %d and %d share term %d at index %d but differ at index %d",
					p.id, other.id, left.Term, index, firstMismatch)
				return
			}
		}
	}
}

func (s *simulation) checkApplied(p *peer, previous, view raft.View) {
	checks := &s.checks
	if view.BaseIndex > checks.frontier {
		s.fail("unknown-snapshot-prefix", p.id, "snapshot at index %d exceeds the known committed prefix %d", view.BaseIndex, checks.frontier)
		return
	}
	if view.BaseIndex != 0 && (!p.seen || !snapshotsEqual(view.State.Snapshot, previous.State.Snapshot)) {
		s.checkSnapshot(p.id, view.State.Snapshot)
		if s.result.Failure != nil {
			return
		}
	}
	for index := view.BaseIndex + 1; index <= view.Commit; index++ {
		entry, _ := view.State.EntryAt(index)
		if committed, exists := checks.committed[index]; exists {
			if entry != committed {
				s.fail("committed-entry-immutability", p.id, "committed entry at index %d changed", index)
				return
			}
			continue
		}
		checks.committed[index] = entry
		checks.frontier = index
		if command := entry.Command; command.ID != 0 {
			if prior, exists := checks.outputs[command.ID]; exists {
				if prior.command != command {
					s.fail("command-id-reuse", p.id, "committed different commands with ID %d", command.ID)
					return
				}
			} else {
				checks.outputs[command.ID] = appliedResult{index, command, apply(checks.state, command.Input)}
			}
		}
		checks.states[index] = stateHash(checks.state)
	}
	var matches bool
	if view.Applied == checks.frontier {
		matches = maps.Equal(view.KV, checks.state)
	} else {
		matches = checks.states[view.Applied] == stateHash(view.KV)
	}
	if !matches {
		s.fail("state-machine-safety", p.id, "applied state at index %d differs from the committed prefix", view.Applied)
	}
}

func snapshotsEqual(left, right raft.Snapshot) bool {
	return left.Index == right.Index && left.Term == right.Term &&
		maps.Equal(left.KV, right.KV) && maps.Equal(left.Results, right.Results) &&
		maps.Equal(left.ResultHashes, right.ResultHashes)
}

func (s *simulation) checkSnapshot(node int, snapshot raft.Snapshot) {
	checks := &s.checks
	if checks.committed[snapshot.Index].Term != snapshot.Term || checks.states[snapshot.Index] != stateHash(snapshot.KV) {
		s.fail("snapshot-state", node, "snapshot at index %d differs from committed state", snapshot.Index)
		return
	}
	count := 0
	for id, applied := range checks.outputs {
		if applied.index <= snapshot.Index {
			count++
			result, exists := snapshot.Results[id]
			if !exists || result != applied.output {
				// Avoid including an arbitrary map key in the failure digest.
				s.fail("snapshot-deduplication", node, "snapshot at index %d omits or changes a committed response", snapshot.Index)
				return
			}
		}
	}
	if len(snapshot.Results) != count {
		s.fail("snapshot-deduplication", node, "snapshot at index %d has responses outside the committed prefix", snapshot.Index)
	}
}

func stateHash(state map[string]string) [32]byte {
	if len(state) == 0 {
		return sha256.Sum256(nil)
	}
	return sha256.Sum256([]byte(marshal(state)))
}

func apply(state map[string]string, input linear.Input) linear.Output {
	var output linear.Output
	switch input.Kind {
	case linear.Put:
		state[input.Key] = input.Value
	case linear.Get:
		output.Value, output.Found = state[input.Key]
	case linear.Delete:
		delete(state, input.Key)
	case linear.CAS:
		value, found := state[input.Key]
		output.Swapped = found == input.ExpectedFound && (!found || value == input.Expected)
		if output.Swapped {
			state[input.Key] = input.Value
		}
	}
	return output
}
