package raft

import (
	"maps"
	"slices"

	"raftsim/linear"
)

const appendBatch = 128

func (n *Node) broadcast() {
	for _, id := range n.peers {
		if id != n.id {
			n.replicate(id)
		}
	}
}

func (n *Node) replicate(peer int) {
	next := n.next[peer]
	base := n.state.Snapshot.Index
	if next <= base {
		n.send(Message{Kind: InstallSnapshot, To: peer, Snapshot: copySnapshot(n.state.Snapshot)})
		return
	}
	prev := next - 1
	term, _ := n.state.TermAt(prev)
	begin := prev - base
	end := min(begin+appendBatch, uint64(len(n.state.Log)))
	n.send(Message{
		Kind: AppendEntries, To: peer, PrevIndex: prev, PrevTerm: term,
		LeaderCommit: n.commit, Entries: slices.Clone(n.state.Log[begin:end]),
	})
}

func (n *Node) receiveAppend(m Message) {
	n.follow(m.Term, m.From)
	if n.mutation != NoHeartbeatReset {
		n.emit(Effect{Kind: ResetElection})
	}
	response := Message{Kind: AppendResponse, To: m.From, PrevIndex: m.PrevIndex}
	term, found := n.state.TermAt(m.PrevIndex)
	if !found || (term != m.PrevTerm && n.mutation != SkipPrevTerm) {
		response.Index = n.conflictHint(m.PrevIndex, term, found)
		n.send(response)
		return
	}
	previous := m.PrevTerm
	for _, entry := range m.Entries {
		if entry.Term == 0 || entry.Term < previous || entry.Term > m.Term {
			n.send(response)
			return
		}
		previous = entry.Term
	}
	n.mergeEntries(m)
	matched := m.PrevIndex + uint64(len(m.Entries))
	commitCeiling := matched
	if n.mutation == FollowerCommitUnmatched {
		commitCeiling = n.state.LastIndex()
	}
	n.commit = max(n.commit, min(m.LeaderCommit, commitCeiling))
	if n.mutation == ApplyUncommitted {
		n.applyThrough(max(n.commit, matched))
	} else {
		n.applyThrough(n.commit)
	}
	response.Index, response.Success = matched, true
	n.send(response)
}

func (n *Node) mergeEntries(m Message) {
	base := n.state.Snapshot.Index
	if n.mutation == TruncateOnHeartbeat && len(m.Entries) == 0 && m.PrevIndex < n.state.LastIndex() {
		n.state.Log = n.state.Log[:m.PrevIndex-base]
		n.dirty = true
		return
	}
	for i, entry := range m.Entries {
		index := m.PrevIndex + uint64(i) + 1
		old, exists := n.state.EntryAt(index)
		if exists && old.Term == entry.Term {
			continue
		}
		offset := index - base - 1
		if n.mutation == LeaveConflictingTail && exists {
			n.state.Log[offset] = entry
			n.dirty = true
			continue
		}
		n.state.Log = append(n.state.Log[:offset], m.Entries[i:]...)
		n.dirty = true
		return
	}
}

func (n *Node) conflictHint(index, term uint64, found bool) uint64 {
	base := n.state.Snapshot.Index
	switch {
	case index < base:
		return base + 1
	case !found:
		return n.state.LastIndex() + 1
	default:
		for index > base+1 {
			previous, _ := n.state.TermAt(index - 1)
			if previous != term {
				break
			}
			index--
		}
		return index
	}
}

func (n *Node) appendResponse(m Message) {
	if n.role != Leader {
		return
	}
	if m.Success {
		n.recordMatch(m.From, m.Index)
		return
	}
	next := n.next[m.From]
	if m.PrevIndex+1 != next || next <= n.match[m.From]+1 {
		return
	}
	hint := m.Index
	if hint == 0 || hint == next {
		hint = next - 1
	}
	n.next[m.From] = max(n.match[m.From]+1, min(hint, n.state.LastIndex()+1))
	n.replicate(m.From)
}

func (n *Node) recordMatch(peer int, index uint64) {
	if index > n.state.LastIndex() {
		return
	}
	if n.mutation == DuplicateAppendAcks {
		n.appendAcks[index]++
	}
	progress := index > n.match[peer]
	if progress {
		n.match[peer] = index
		n.next[peer] = index + 1
	}
	previousCommit := n.commit
	n.advanceCommit()
	if n.commit > previousCommit {
		n.broadcast()
	} else if progress && n.next[peer] <= n.state.LastIndex() {
		n.replicate(peer)
	}
}

func (n *Node) advanceCommit() {
	for index := n.state.LastIndex(); index > n.commit; index-- {
		term, _ := n.state.TermAt(index)
		if term != n.state.Term && n.mutation != CommitOldTerm {
			break
		}
		count := 0
		for _, id := range n.peers {
			if n.match[id] >= index {
				count++
			}
		}
		if n.mutation == DuplicateAppendAcks {
			count = 1 + n.appendAcks[index]
		}
		if count >= n.quorum() || n.mutation == CommitWithoutQuorum {
			n.commit = index
			n.applyThrough(index)
			return
		}
	}
}

func (n *Node) applyThrough(index uint64) {
	for n.applied < index {
		entry, ok := n.state.EntryAt(n.applied + 1)
		if !ok {
			return
		}
		n.applied++
		command := entry.Command
		if command.ID == 0 {
			continue
		}
		output, seen := n.results[command.ID]
		if !seen {
			output = n.execute(command.Input)
			n.results[command.ID] = output
			n.resultHashes[command.ID] = commandInputHash(command.Input)
		} else if prevHash, hasHash := n.resultHashes[command.ID]; hasHash && prevHash != commandInputHash(command.Input) {
			if n.role == Leader {
				n.emit(Effect{Kind: Reject, Command: command, Leader: n.id, Conflict: true})
			}
			continue
		}
		if n.role == Leader {
			n.emit(Effect{Kind: Reply, Command: command, Output: output, Leader: n.id})
		}
	}
}

func (n *Node) execute(input linear.Input) (output linear.Output) {
	switch input.Kind {
	case linear.Get:
		output.Value, output.Found = n.kv[input.Key]
	case linear.Put:
		n.kv[input.Key] = input.Value
	case linear.Delete:
		delete(n.kv, input.Key)
	case linear.CAS:
		value, exists := n.kv[input.Key]
		if exists == input.ExpectedFound && (!exists || value == input.Expected) {
			n.kv[input.Key] = input.Value
			output.Swapped = true
		}
	}
	return output
}

func (n *Node) compact() {
	if n.applied <= n.state.Snapshot.Index {
		return
	}
	term, ok := n.state.TermAt(n.applied)
	if !ok {
		return
	}
	snapshot := Snapshot{
		Index: n.applied, Term: term,
		KV: maps.Clone(n.kv), Results: maps.Clone(n.results),
		ResultHashes: maps.Clone(n.resultHashes),
	}
	if n.mutation == SnapshotDropDedup {
		snapshot.Results = nil
		snapshot.ResultHashes = nil
	}
	n.state.Log = slices.Clone(n.state.Log[snapshot.Index-n.state.Snapshot.Index:])
	n.state.Snapshot = snapshot
	n.dirty = true
}

func (n *Node) installSnapshot(m Message) {
	n.follow(m.Term, m.From)
	if n.mutation != NoHeartbeatReset {
		n.emit(Effect{Kind: ResetElection})
	}
	snapshot := m.Snapshot
	if snapshot.Index == 0 || snapshot.Term == 0 || snapshot.Term > m.Term {
		n.send(Message{Kind: SnapshotResponse, To: m.From})
		return
	}
	if snapshot.Index > n.commit {
		term, found := n.state.TermAt(snapshot.Index)
		var suffix []Entry
		if found && (term == snapshot.Term || n.mutation == SnapshotKeepConflict) {
			suffix = slices.Clone(n.state.Log[snapshot.Index-n.state.Snapshot.Index:])
		}
		n.state.Log, n.state.Snapshot = suffix, copySnapshot(snapshot)
		n.kv, n.results = mutableMap(snapshot.KV), mutableMap(snapshot.Results)
		n.resultHashes = mutableMap(snapshot.ResultHashes)
		n.applied, n.commit = snapshot.Index, snapshot.Index
		n.dirty = true
	}
	n.send(Message{Kind: SnapshotResponse, To: m.From, Success: true, Index: snapshot.Index})
}
