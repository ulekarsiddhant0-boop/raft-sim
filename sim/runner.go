package sim

import (
	"container/heap"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"

	"raftsim/linear"
	"raftsim/raft"
)

type eventKind string

const (
	actionEvent  eventKind = "action"
	timerEvent   eventKind = "timer"
	messageEvent eventKind = "message"
	inputEvent   eventKind = "input"
	writeEvent   eventKind = "write"
	retryEvent   eventKind = "retry"
)

type scheduled struct {
	at         int64
	seq        uint64
	kind       eventKind
	node       int
	epoch      uint64
	generation uint64
	action     Action
	input      raft.Event
	request    uint64
}

type queue []scheduled

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int)  { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(item any) { *q = append(*q, item.(scheduled)) }
func (q *queue) Pop() any {
	last := len(*q) - 1
	item := (*q)[last]
	(*q)[last] = scheduled{}
	*q = (*q)[:last]
	return item
}

type stagedWrite struct {
	state raft.Persistent
	input raft.Event
}

type peer struct {
	id        int
	core      *raft.Node
	disk      simulatedDisk
	epoch     uint64
	election  uint64
	heartbeat uint64
	waiting   *stagedWrite
	inbox     []scheduled
	view      raft.View
	seen      bool
	votes     map[int]bool
}

type link struct {
	blocked bool
	sent    uint64
	faults  []Action
	packets []raft.Message
}

type request struct {
	command     raft.Command
	index       int
	target      int
	retryQueued bool
	retrySince  int64
	attempts    uint64
}

type simulation struct {
	config       Config
	result       Result
	primaries    []int
	peers        []peer
	links        [][]link
	pending      queue
	now          int64
	sequence     uint64
	digest       hash.Hash
	requests     map[uint64]*request
	capture      map[uint64]bool
	checks       invariants
	healthySince int64
	unhealthy    bool
}

// Run replays exactly the supplied external actions. An empty schedule runs
// just the Raft protocol and timers. Generate can produce a seeded schedule.
func Run(config Config, actions []Action) Result {
	config = config.defaults()
	s := simulation{config: config, digest: sha256.New(), requests: make(map[uint64]*request), capture: make(map[uint64]bool)}
	// Trace controls retained output only and must not change the replay digest.
	digestConfig := config
	digestConfig.Trace = false
	s.record("config", 0, marshal(digestConfig))
	if err := config.validate(); err != nil {
		s.fail("configuration", 0, "%v", err)
		return s.finish()
	}
	for _, action := range normalized(actions) {
		if err := action.validate(config); err != nil {
			s.fail("schedule", action.Node, "%v", err)
			return s.finish()
		}
		if action.Kind == Replay {
			s.capture[channelID(action.Node, action.Peer)] = true
		}
		s.push(scheduled{at: action.At, kind: actionEvent, action: action, node: action.Node})
	}
	s.peers = make([]peer, config.Nodes+1)
	s.links = make([][]link, config.Nodes+1)
	for id := 1; id <= config.Nodes; id++ {
		s.primaries = append(s.primaries, id)
		s.peers[id].id = id
		s.links[id] = make([]link, config.Nodes+1)
	}
	s.checks = newInvariants()
	for _, id := range s.primaries {
		s.restart(&s.peers[id])
	}
	for s.pending.Len() != 0 && s.result.Failure == nil {
		item := heap.Pop(&s.pending).(scheduled)
		if item.at > config.Duration {
			break
		}
		s.now = item.at
		if s.result.Events >= config.MaxEvents {
			s.fail("event-limit", 0, "run exceeded %d events", config.MaxEvents)
			break
		}
		s.result.Events++
		s.process(item)
	}
	if s.result.Failure == nil {
		s.now = config.Duration
		s.checkEndProgress()
	}
	return s.finish()
}

func marshal(value any) string {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err) // Trace values use fixed JSON-safe Go types.
	}
	return string(data)
}

func (s *simulation) record(kind string, node int, detail string) {
	event := TraceEvent{At: s.now, Step: s.result.Events, Kind: kind, Node: node, Detail: detail}
	fmt.Fprintf(s.digest, "%d %d %s %d %q\n", event.At, event.Step, event.Kind, event.Node, event.Detail)
	if s.config.Trace {
		s.result.Trace = append(s.result.Trace, event)
	}
}

func (s *simulation) fail(kind string, node int, format string, values ...any) {
	if s.result.Failure == nil {
		s.result.Failure = &Failure{Kind: kind, At: s.now, Step: s.result.Events, Node: node, Detail: fmt.Sprintf(format, values...)}
		s.record("failure", node, marshal(s.result.Failure))
	}
}

func (s *simulation) finish() Result {
	if s.result.History == nil {
		s.result.History = []linear.Operation{}
	}
	report, err := linear.Check(s.result.History)
	s.result.Linear = report
	if err != nil {
		s.fail("history", 0, "%v", err)
	} else if !report.Linearizable {
		s.fail("linearizability", 0, "no legal ordering for key %q", report.FailedKey)
	}
	s.result.Duration = s.now
	s.record("finish", 0, marshal(s.result.History))
	s.result.Digest = hex.EncodeToString(s.digest.Sum(nil))
	return s.result
}

func (s *simulation) push(item scheduled) {
	s.sequence++
	item.seq = s.sequence
	heap.Push(&s.pending, item)
}

func (s *simulation) process(item scheduled) {
	switch item.kind {
	case actionEvent:
		s.record(string(item.action.Kind), item.node, marshal(item.action))
		s.action(item.action)
	case retryEvent:
		s.record(string(item.kind), 0, fmt.Sprint(item.request))
		s.retry(item.request)
	case messageEvent:
		message := item.input.Message
		s.record(string(message.Kind), message.To, messageSummary(message))
		if !s.links[message.From][message.To].blocked {
			s.deliver(&s.peers[message.To], item)
		} else {
			s.record("drop-partition", message.To, fmt.Sprint(message.From))
		}
	case timerEvent, inputEvent:
		s.record(string(item.input.Kind), item.node, fmt.Sprintf("command=%d generation=%d", item.input.Command.ID, item.generation))
		s.deliver(&s.peers[item.node], item)
	case writeEvent:
		s.record(string(item.kind), item.node, fmt.Sprint(item.epoch))
		s.completeWrite(&s.peers[item.node], item.epoch)
	}
}

func messageSummary(message raft.Message) string {
	return fmt.Sprintf("from=%d term=%d vote=%t success=%t prev=%d/%d last=%d/%d commit=%d index=%d entries=%d snapshot=%d/%d",
		message.From, message.Term, message.VoteGranted, message.Success, message.PrevIndex, message.PrevTerm,
		message.LastIndex, message.LastTerm, message.LeaderCommit, message.Index, len(message.Entries),
		message.Snapshot.Index, message.Snapshot.Term)
}

func (s *simulation) action(action Action) {
	switch action.Kind {
	case Crash:
		s.crash(&s.peers[action.Node])
	case Restart:
		s.restart(&s.peers[action.Node])
	case Partition, Heal:
		for _, other := range s.primaries {
			if other == action.Node || (action.Peer != 0 && other != action.Peer) {
				continue
			}
			s.links[action.Node][other].blocked = action.Kind == Partition
			if !action.Directed {
				s.links[other][action.Node].blocked = action.Kind == Partition
			}
		}
		s.trackHealth()
	case HealAll:
		for _, from := range s.primaries {
			for _, to := range s.primaries {
				s.links[from][to].blocked = false
			}
		}
		s.trackHealth()
	case ClearFaults:
		for _, from := range s.primaries {
			s.peers[from].disk.fault = ""
			for _, to := range s.primaries {
				s.links[from][to].faults = nil
			}
		}
		s.trackHealth()
	case DropNext, DuplicateNext, DelayNext:
		link := &s.links[action.Node][action.Peer]
		link.faults = append(link.faults, action)
		s.trackHealth()
	case TornWrite, LoseSync, LoseAckedSync:
		s.peers[action.Node].disk.fault = action.Kind
		s.trackHealth()
	case Compact:
		for _, id := range s.primaries {
			if action.Node == 0 || id == action.Node {
				s.local(id, raft.Event{Kind: raft.Compact})
			}
		}
	case Propose:
		s.propose(action)
	case Inject:
		s.enqueueMessage(action.Message, s.now)
	case Replay:
		packets := s.links[action.Node][action.Peer].packets
		for index := len(packets) - 1; index >= 0; index-- {
			message := packets[index]
			if (action.Message.Kind == "" || action.Message.Kind == message.Kind) &&
				(action.Message.Term == 0 || action.Message.Term == message.Term) {
				s.enqueueMessage(message, s.now)
				return
			}
		}
		s.record("replay-miss", action.Node, fmt.Sprint(action.Peer))
	case RequireLeader:
		if action.Node == 0 && s.leader() == 0 {
			s.fail("leadership-progress", 0, "no available leader")
		} else if action.Node != 0 && (s.peers[action.Node].core == nil || s.peers[action.Node].view.Role != raft.Leader) {
			s.fail("leadership-progress", action.Node, "expected this node to be leader")
		}
	case RequireComplete:
		request, ok := s.requests[action.Command.ID]
		if !ok {
			s.fail("schedule", 0, "command %d was never invoked", action.Command.ID)
		} else if s.result.History[request.index].Output == nil {
			s.fail("client-progress", action.Node, "command %d has no completed response", action.Command.ID)
		}
	}
}

func (s *simulation) trackHealth() {
	for _, from := range s.primaries {
		p := &s.peers[from]
		if p.core == nil || p.disk.fault != "" || p.disk.cache != nil {
			s.unhealthy = true
			return
		}
		for _, to := range s.primaries {
			link := &s.links[from][to]
			if link.blocked || len(link.faults) != 0 {
				s.unhealthy = true
				return
			}
		}
	}
	if s.unhealthy {
		s.healthySince = s.now
		s.unhealthy = false
	}
}

func (s *simulation) checkEndProgress() {
	if !s.config.CheckLiveness || s.unhealthy {
		return
	}
	var maxOffset int64
	for _, offset := range s.config.ElectionOffsets {
		maxOffset = max(maxOffset, offset)
	}
	// Allow for a campaign, its vote round trip, and persistence of the
	// candidate's term, a follower's vote, and the new leader's no-op.
	electionRound := s.config.ElectionMax + maxOffset + 2*s.config.NetworkMax + 3*s.config.DiskLatency
	if (s.now-s.healthySince)/4 < electionRound {
		return
	}
	if s.leader() == 0 {
		s.fail("leadership-progress", 0, "no available leader after %d healthy milliseconds", s.now-s.healthySince)
		return
	}
	// Only promises explicitly retried continuously and given a stable window
	// carry a progress expectation. One-shot calls may deliberately target a follower.
	for _, operation := range s.result.History {
		request := s.requests[operation.ID]
		stableRetryTime := s.now - max(s.healthySince, request.retrySince)
		if operation.Output == nil && request.retryQueued && request.target == 0 &&
			stableRetryTime >= electionRound && stableRetryTime/8 >= s.config.ClientRetry {
			s.fail("client-progress", 0, "command %d did not complete after %d milliseconds of retries without faults", operation.ID, stableRetryTime)
			return
		}
	}
}

func (s *simulation) crash(p *peer) {
	if p.core == nil {
		return
	}
	p.core = nil
	p.epoch++
	p.waiting = nil
	p.inbox = nil
	p.disk.powerOff()
	s.record("power-off", p.id, "")
	s.trackHealth()
}

func (s *simulation) restart(p *peer) {
	if p.core != nil {
		return
	}
	state, err := p.disk.Load()
	if err != nil {
		s.fail("disk-recovery", p.id, "%v", err)
		return
	}
	p.core, err = raft.New(p.id, s.primaries, state, s.config.Mutation)
	if err != nil {
		s.fail("node-initialization", p.id, "%v", err)
		return
	}
	p.votes = nil
	s.record("power-on", p.id, "")
	s.observe(p, raft.Event{}, nil)
	peerClock{s, p}.ResetElection()
	s.trackHealth()
}

func (s *simulation) local(id int, input raft.Event) {
	s.push(scheduled{at: s.now, kind: inputEvent, node: id, epoch: s.peers[id].epoch, input: input})
}

func (s *simulation) deliver(p *peer, item scheduled) {
	if p.core == nil || (item.kind != messageEvent && item.epoch != p.epoch) {
		s.record("drop-offline", p.id, string(item.input.Kind))
		return
	}
	if item.kind == timerEvent &&
		((item.input.Kind == raft.ElectionTimeout && item.generation != p.election) ||
			(item.input.Kind == raft.HeartbeatTimeout && item.generation != p.heartbeat)) {
		return
	}
	if p.waiting != nil {
		// Preserve the inbox arrival order, including messages whose network
		// latency made their arrival order differ from their send order.
		s.sequence++
		item.seq = s.sequence
		if item.kind == messageEvent {
			item.kind = inputEvent
			item.epoch = p.epoch
		}
		p.inbox = append(p.inbox, item)
		return
	}
	effects := p.core.Step(item.input)
	for _, effect := range effects {
		if effect.Kind != raft.Persist {
			continue
		}
		if len(effects) != 1 {
			s.fail("persist-before-effects", p.id, "node emitted other effects with a pending durable write")
			return
		}
		p.waiting = &stagedWrite{state: effect.State, input: item.input}
		s.push(scheduled{at: s.now + s.config.DiskLatency, kind: writeEvent, node: p.id, epoch: p.epoch})
		return
	}
	s.observe(p, item.input, effects)
	s.effects(p, effects)
}

func (s *simulation) completeWrite(p *peer, epoch uint64) {
	if p.core == nil || p.epoch != epoch || p.waiting == nil {
		return
	}
	job := p.waiting
	p.waiting = nil
	wasFaulted := p.disk.fault != "" || p.disk.cache != nil
	err := p.disk.Save(job.state)
	if errors.Is(err, errTornWrite) || errors.Is(err, errLostSync) {
		s.record("disk-crash", p.id, err.Error())
		s.crash(p)
		return
	}
	if err != nil {
		s.fail("disk-write", p.id, "%v", err)
		return
	}
	if wasFaulted {
		s.trackHealth()
	}
	frame := p.disk.durable
	if p.disk.cache != nil {
		frame = p.disk.cache
		s.record("dishonest-fsync", p.id, "acknowledged volatile bytes")
	}
	s.record("stored", p.id, fmt.Sprintf("%d bytes checksum %x", len(frame), frame[4:8]))
	effects := p.core.Advance()
	s.observe(p, job.input, effects)
	s.effects(p, effects)
	for _, item := range p.inbox {
		item.at = s.now
		heap.Push(&s.pending, item)
	}
	p.inbox = nil
}

func (s *simulation) effects(p *peer, effects []raft.Effect) {
	clock := peerClock{s, p}
	network := virtualNetwork{s}
	for _, effect := range effects {
		if s.result.Failure != nil {
			return
		}
		switch effect.Kind {
		case raft.Send:
			network.Send(effect.Message)
		case raft.ResetElection:
			clock.ResetElection()
		case raft.ResetHeartbeat:
			clock.ResetHeartbeat()
		case raft.Reply:
			s.reply(p.id, effect)
		case raft.Reject:
			s.record("reject", p.id, fmt.Sprintf("command=%d leader=%d", effect.Command.ID, effect.Leader))
		default:
			s.fail("runtime-effect", p.id, "unexpected effect %q", effect.Kind)
		}
	}
}

type peerClock struct {
	s *simulation
	p *peer
}

var _ raft.Clock = peerClock{}

func (clock peerClock) ResetElection() {
	s, p := clock.s, clock.p
	p.election++
	delay := randomDelay(s.config.ElectionMin, s.config.ElectionMax,
		mix(s.config.Seed^mix(uint64(p.id))^mix(p.election*2)))
	if len(s.config.ElectionOffsets) != 0 {
		delay += s.config.ElectionOffsets[p.id-1]
	}
	s.push(scheduled{at: s.now + delay, kind: timerEvent, node: p.id, epoch: p.epoch, generation: p.election,
		input: raft.Event{Kind: raft.ElectionTimeout}})
}

func (clock peerClock) ResetHeartbeat() {
	s, p := clock.s, clock.p
	p.heartbeat++
	s.push(scheduled{at: s.now + s.config.Heartbeat, kind: timerEvent, node: p.id, epoch: p.epoch, generation: p.heartbeat,
		input: raft.Event{Kind: raft.HeartbeatTimeout}})
}

type virtualNetwork struct{ s *simulation }

var _ raft.Network = virtualNetwork{}

func (network virtualNetwork) Send(message raft.Message) {
	s := network.s
	if message.From < 1 || message.From > s.config.Nodes || message.To < 1 || message.To > s.config.Nodes || message.From == message.To {
		s.fail("network-message", message.From, "invalid destination %d", message.To)
		return
	}
	link := &s.links[message.From][message.To]
	channel := channelID(message.From, message.To)
	if s.capture[channel] {
		link.packets = append(link.packets, message)
	}
	if link.blocked {
		s.record("drop-partition", message.To, fmt.Sprint(message.From))
		return
	}
	link.sent++
	delay := randomDelay(s.config.NetworkMin, s.config.NetworkMax,
		mix(s.config.Seed^mix(channel)^mix(link.sent*2+1)))
	for index, fault := range link.faults {
		if fault.Message.Kind != "" && fault.Message.Kind != message.Kind {
			continue
		}
		link.faults = append(link.faults[:index], link.faults[index+1:]...)
		s.trackHealth()
		s.record(string(fault.Kind)+"-applied", message.To, fmt.Sprint(message.From))
		switch fault.Kind {
		case DropNext:
			return
		case DuplicateNext:
			s.enqueueMessage(message, s.now+delay+1)
		case DelayNext:
			delay += fault.Delay
		}
		break
	}
	s.enqueueMessage(message, s.now+delay)
}

func channelID(from, to int) uint64 { return uint64(from)<<32 | uint64(to) }

func (s *simulation) enqueueMessage(message raft.Message, at int64) {
	s.push(scheduled{at: at, kind: messageEvent, node: message.To, input: raft.Event{Kind: raft.Receive, Message: message}})
}

func mix(value uint64) uint64 {
	value += 0x9e3779b97f4a7c15
	value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
	value = (value ^ (value >> 27)) * 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func randomDelay(low, high int64, word uint64) int64 {
	return low + int64(word%uint64(high-low+1))
}
