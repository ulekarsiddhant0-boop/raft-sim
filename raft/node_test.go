package raft

import (
	"slices"
	"testing"

	"raftsim/linear"
)

func TestSingleNodePersistsBeforeReplyAndRestoresSnapshot(t *testing.T) {
	n, err := New(1, []int{1}, Persistent{}, "")
	if err != nil {
		t.Fatal(err)
	}
	persisted, _ := saveStep(t, n, Event{Kind: ElectionTimeout})
	if n.View().Role != Leader || persisted.VotedFor != 1 {
		t.Fatalf("election did not establish a durable leader: %+v", n.View())
	}
	command := Command{ID: 8, Input: linear.Input{Kind: linear.CAS, Key: "x", Value: "new"}}
	_, effects := saveStep(t, n, Event{Kind: Propose, Command: command})
	if !slices.ContainsFunc(effects, func(effect Effect) bool {
		return effect.Kind == Reply && effect.Command == command && effect.Output.Swapped
	}) {
		t.Fatalf("missing successful reply: %+v", effects)
	}

	persisted, _ = saveStep(t, n, Event{Kind: Compact})
	if persisted.Snapshot.Index != 2 || len(persisted.Log) != 0 {
		t.Fatalf("unexpected compacted state: %+v", persisted)
	}
	n, err = New(1, []int{1}, persisted, "")
	if err != nil {
		t.Fatal(err)
	}
	saveStep(t, n, Event{Kind: ElectionTimeout})
	retry := n.Step(Event{Kind: Propose, Command: command})
	if len(retry) != 1 || retry[0].Kind != Reply || !retry[0].Output.Swapped {
		t.Fatalf("failed to replay the original successful CAS result: %+v", retry)
	}
	conflicting := Command{ID: 8, Input: linear.Input{Kind: linear.Put, Key: "x", Value: "different"}}
	conflictEffects := n.Step(Event{Kind: Propose, Command: conflicting})
	if len(conflictEffects) != 1 || conflictEffects[0].Kind != Reject || !conflictEffects[0].Conflict {
		t.Fatalf("expected Conflict rejection for reused command ID with different payload: %+v", conflictEffects)
	}
}

func TestFollowerCapsCommitAtVerifiedPrefix(t *testing.T) {
	n, err := New(2, []int{1, 2, 3}, Persistent{Term: 2, Log: []Entry{
		{Term: 1}, {Term: 1, Command: Command{ID: 1, Input: linear.Input{Kind: linear.Put, Key: "x", Value: "old"}}},
	}}, "")
	if err != nil {
		t.Fatal(err)
	}
	effects := n.Step(Event{Kind: Receive, Message: Message{
		Kind: AppendEntries, From: 1, To: 2, Term: 2, PrevIndex: 1, PrevTerm: 1, LeaderCommit: 2,
	}})
	if view := n.View(); view.Commit != 1 || view.Applied != 1 || view.State.LastIndex() != 2 || len(view.KV) != 0 {
		t.Fatalf("heartbeat affected the unverified suffix: %+v", view)
	}
	if len(effects) != 2 || !effects[1].Message.Success || effects[1].Message.Index != 1 {
		t.Fatalf("heartbeat should acknowledge only index 1: %+v", effects)
	}
}

func saveStep(t *testing.T, n *Node, event Event) (Persistent, []Effect) {
	t.Helper()
	effects := n.Step(event)
	if len(effects) != 1 || effects[0].Kind != Persist {
		t.Fatalf("Step(%s) returned effects before persistence: %+v", event.Kind, effects)
	}
	return effects[0].State, n.Advance()
}
