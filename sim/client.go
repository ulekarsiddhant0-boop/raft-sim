package sim

import (
	"fmt"

	"raftsim/linear"
	"raftsim/raft"
)

func (s *simulation) propose(action Action) {
	command := action.Command
	client := uint64(action.Client)
	if client == 0 {
		client = command.ID
	}
	pending, exists := s.requests[command.ID]
	if exists {
		operation := s.result.History[pending.index]
		if operation.Client != client || command != pending.command {
			s.fail("schedule", action.Node, "command ID %d was reused with a different operation or client", command.ID)
			return
		}
	} else {
		pending = &request{command: command, index: len(s.result.History)}
		s.requests[command.ID] = pending
		s.result.History = append(s.result.History, linear.Operation{
			ID: command.ID, Client: client, Call: int64(s.result.Events), Input: command.Input,
		})
	}
	s.sendProposal(pending, action.Node)
	if action.Retry {
		if !pending.retryQueued || pending.target != action.Node {
			pending.target = action.Node
			pending.retrySince = s.now
		}
		s.scheduleRetry(pending)
	}
}

func (s *simulation) sendProposal(request *request, target int) {
	if target == 0 {
		target = s.leader()
	}
	if target == 0 {
		start := (request.command.ID + request.attempts) % uint64(s.config.Nodes)
		for offset := range s.primaries {
			id := int((start+uint64(offset))%uint64(s.config.Nodes)) + 1
			if s.peers[id].core != nil {
				target = id
				break
			}
		}
	}
	request.attempts++
	if target != 0 {
		s.local(target, raft.Event{Kind: raft.Propose, Command: request.command})
	}
}

func (s *simulation) scheduleRetry(request *request) {
	if request.retryQueued || s.result.History[request.index].Output != nil {
		return
	}
	request.retryQueued = true
	s.push(scheduled{at: s.now + s.config.ClientRetry, kind: retryEvent, request: request.command.ID})
}

func (s *simulation) retry(id uint64) {
	request := s.requests[id]
	request.retryQueued = false
	if s.result.History[request.index].Output == nil {
		s.sendProposal(request, request.target)
		s.scheduleRetry(request)
	}
}

func (s *simulation) leader() int {
	var id int
	var term uint64
	for _, candidate := range s.primaries {
		p := &s.peers[candidate]
		if p.core != nil && p.view.Role == raft.Leader && (id == 0 || p.view.Term > term) {
			id, term = candidate, p.view.Term
		}
	}
	return id
}

func (s *simulation) reply(node int, effect raft.Effect) {
	command := effect.Command
	result, committed := s.checks.outputs[command.ID]
	if !committed || result.index > s.peers[node].view.Applied {
		s.fail("reply-before-apply", node, "command %d has no locally applied committed entry", command.ID)
		return
	}
	if result.command != command || result.output != effect.Output {
		s.fail("reply-result", node, "command %d returned %+v, expected %+v", command.ID, effect.Output, result.output)
		return
	}
	request, exists := s.requests[command.ID]
	if !exists || request.command != command {
		s.fail("unsolicited-reply", node, "command %d has no matching invocation", command.ID)
		return
	}
	s.record("reply", node, fmt.Sprintf("command=%d output=%s", command.ID, marshal(effect.Output)))
	operation := &s.result.History[request.index]
	if operation.Output == nil {
		output := effect.Output
		operation.Output = &output
		operation.Return = int64(s.result.Events)
		s.result.Completed++
	}
}
