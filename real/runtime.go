package real

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"sync"
	"time"

	"raftsim/linear"
	"raftsim/raft"
)

var (
	ErrClosed          = errors.New("runtime is closed")
	ErrNotLeader       = errors.New("node is not the leader")
	ErrCommandConflict = errors.New("command ID reused with different input payload")
)

type NotLeaderError struct {
	Leader int
}

func (err *NotLeaderError) Error() string {
	if err.Leader == 0 {
		return ErrNotLeader.Error()
	}
	return fmt.Sprintf("%s (leader %d)", ErrNotLeader, err.Leader)
}

func (err *NotLeaderError) Unwrap() error { return ErrNotLeader }

type Config struct {
	ID           int
	Peers        map[int]string
	WALPath      string
	Disk         raft.Disk
	Listener     net.Listener
	ElectionMin  time.Duration
	ElectionMax  time.Duration
	Heartbeat    time.Duration
	CompactEvery uint64
}

type Status struct {
	ID        int
	Term      uint64
	Role      string
	Leader    int
	Commit    uint64
	Applied   uint64
	BaseIndex uint64
}

type proposal struct {
	ctx     context.Context
	command raft.Command
	reply   chan proposalResult
}

type proposalResult struct {
	output linear.Output
	err    error
}

// Runtime serializes clock, client, and TCP events through a single Raft node.
type Runtime struct {
	node      *raft.Node
	disk      raft.Disk
	clock     *timers
	network   *tcpNetwork
	proposals chan proposal
	statuses  chan chan Status
	stop      chan struct{}
	done      chan struct{}
	stopOnce  sync.Once
	err       error
	compact   uint64
	pending   map[uint64][]proposal
}

func Start(cfg Config) (*Runtime, error) {
	if cfg.ID <= 0 || cfg.Peers[cfg.ID] == "" {
		return nil, errors.New("node ID and its peer address are required")
	}
	ids := make([]int, 0, len(cfg.Peers))
	for id, address := range cfg.Peers {
		if id <= 0 || address == "" {
			return nil, errors.New("peer IDs and addresses must be set")
		}
		ids = append(ids, id)
	}
	sort.Ints(ids)
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 55 * time.Millisecond
	}
	if cfg.ElectionMin == 0 {
		cfg.ElectionMin = 250 * time.Millisecond
	}
	if cfg.ElectionMax == 0 {
		cfg.ElectionMax = 450 * time.Millisecond
	}
	if cfg.Heartbeat <= 0 || cfg.ElectionMin <= cfg.Heartbeat || cfg.ElectionMax <= cfg.ElectionMin {
		return nil, errors.New("need 0 < heartbeat < minimum election timeout < maximum election timeout")
	}
	if cfg.CompactEvery == 0 {
		cfg.CompactEvery = 512
	}
	var wal *FileWAL
	if cfg.Disk == nil {
		var err error
		wal, err = OpenWAL(cfg.WALPath)
		if err != nil {
			return nil, err
		}
		cfg.Disk = wal
	}
	started := false
	defer func() {
		if !started && wal != nil {
			wal.Close()
		}
	}()
	state, err := cfg.Disk.Load()
	if err != nil {
		return nil, err
	}
	node, err := raft.New(cfg.ID, ids, state, "")
	if err != nil {
		return nil, err
	}
	if cfg.Listener == nil {
		cfg.Listener, err = net.Listen("tcp", cfg.Peers[cfg.ID])
		if err != nil {
			return nil, err
		}
	}
	runtime := &Runtime{
		node:      node,
		disk:      cfg.Disk,
		clock:     newTimers(cfg),
		proposals: make(chan proposal, 256),
		statuses:  make(chan chan Status, 32),
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
		pending:   make(map[uint64][]proposal),
		compact:   cfg.CompactEvery,
	}
	runtime.network = newTCPNetwork(cfg, runtime)
	go runtime.run(wal)
	started = true
	return runtime, nil
}

func (runtime *Runtime) Addr() string {
	return runtime.network.listener.Addr().String()
}

func (runtime *Runtime) Done() <-chan struct{} { return runtime.done }

func (runtime *Runtime) Close() error {
	runtime.stopOnce.Do(func() { close(runtime.stop) })
	<-runtime.done
	return runtime.err
}

func (runtime *Runtime) Status(ctx context.Context) (Status, error) {
	reply := make(chan Status, 1)
	select {
	case runtime.statuses <- reply:
	case <-runtime.stop:
		return Status{}, ErrClosed
	case <-ctx.Done():
		return Status{}, ctx.Err()
	}
	select {
	case state := <-reply:
		return state, nil
	case <-runtime.stop:
		return Status{}, ErrClosed
	case <-ctx.Done():
		return Status{}, ctx.Err()
	}
}

func (runtime *Runtime) Propose(ctx context.Context, command raft.Command) (linear.Output, error) {
	if command.ID == 0 {
		return linear.Output{}, errors.New("command ID must be nonzero")
	}
	switch command.Input.Kind {
	case linear.Get, linear.Put, linear.Delete, linear.CAS:
	default:
		return linear.Output{}, fmt.Errorf("unknown operation %q", command.Input.Kind)
	}
	request := proposal{ctx: ctx, command: command, reply: make(chan proposalResult, 1)}
	select {
	case runtime.proposals <- request:
	case <-runtime.stop:
		return linear.Output{}, ErrClosed
	case <-ctx.Done():
		return linear.Output{}, ctx.Err()
	}
	select {
	case result := <-request.reply:
		return result.output, result.err
	case <-runtime.stop:
		return linear.Output{}, ErrClosed
	case <-ctx.Done():
		return linear.Output{}, ctx.Err()
	}
}

func (runtime *Runtime) run(wal *FileWAL) {
	review := time.NewTicker(runtime.clock.heartbeat)
	defer func() {
		runtime.stopOnce.Do(func() { close(runtime.stop) })
		review.Stop()
		runtime.clock.election.Stop()
		runtime.clock.beat.Stop()
		runtime.network.close()
		if wal != nil {
			runtime.err = errors.Join(runtime.err, wal.Close())
		}
		close(runtime.done)
	}()
	runtime.clock.ResetElection()
	for {
		var event raft.Event
		select {
		case <-runtime.stop:
			return
		case <-runtime.clock.election.C:
			runtime.clock.electionArmed = false
			event.Kind = raft.ElectionTimeout
		case <-runtime.clock.beat.C:
			runtime.clock.beatArmed = false
			event.Kind = raft.HeartbeatTimeout
		case message := <-runtime.network.inbox:
			event = raft.Event{Kind: raft.Receive, Message: message}
		case request := <-runtime.proposals:
			if request.ctx.Err() != nil {
				continue
			}
			runtime.pending[request.command.ID] = append(runtime.pending[request.command.ID], request)
			event = raft.Event{Kind: raft.Propose, Command: request.command}
		case reply := <-runtime.statuses:
			reply <- runtime.status()
			continue
		case <-review.C:
			state := runtime.status()
			runtime.reviewPending(state)
			if state.Applied-state.BaseIndex < runtime.compact {
				continue
			}
			event.Kind = raft.Compact
		}
		if err := runtime.apply(runtime.node.Step(event)); err != nil {
			runtime.err = err
			return
		}
	}
}

func (runtime *Runtime) status() Status {
	view := runtime.node.View()
	return Status{
		ID: view.ID, Term: view.Term, Role: string(view.Role), Leader: view.Leader,
		Commit: view.Commit, Applied: view.Applied, BaseIndex: view.BaseIndex,
	}
}

func (runtime *Runtime) reviewPending(state Status) {
	for id, requests := range runtime.pending {
		if state.Role != "leader" {
			runtime.respond(id, proposalResult{err: &NotLeaderError{Leader: state.Leader}})
			continue
		}
		active := requests[:0]
		for _, request := range requests {
			if request.ctx.Err() == nil {
				active = append(active, request)
			}
		}
		clear(requests[len(active):])
		if len(active) == 0 {
			delete(runtime.pending, id)
		} else {
			runtime.pending[id] = active
		}
	}
}

func (runtime *Runtime) respond(id uint64, result proposalResult) {
	for _, request := range runtime.pending[id] {
		request.reply <- result
	}
	delete(runtime.pending, id)
}

func (runtime *Runtime) apply(effects []raft.Effect) error {
	for len(effects) == 1 && effects[0].Kind == raft.Persist {
		if err := runtime.disk.Save(effects[0].State); err != nil {
			return fmt.Errorf("persist Raft state: %w", err)
		}
		effects = runtime.node.Advance()
	}
	for _, effect := range effects {
		switch effect.Kind {
		case raft.Send:
			runtime.network.Send(effect.Message)
		case raft.ResetElection:
			runtime.clock.ResetElection()
		case raft.ResetHeartbeat:
			runtime.clock.ResetHeartbeat()
		case raft.Reply:
			runtime.respond(effect.Command.ID, proposalResult{output: effect.Output})
		case raft.Reject:
			if effect.Conflict {
				runtime.respond(effect.Command.ID, proposalResult{err: ErrCommandConflict})
			} else {
				runtime.respond(effect.Command.ID, proposalResult{err: &NotLeaderError{Leader: effect.Leader}})
			}
		case raft.Persist:
			return errors.New("persistence barrier was combined with another effect")
		}
	}
	return nil
}

type timers struct {
	election      *time.Timer
	beat          *time.Timer
	electionArmed bool
	beatArmed     bool
	random        *rand.Rand
	electionMin   time.Duration
	electionMax   time.Duration
	heartbeat     time.Duration
}

var _ raft.Clock = (*timers)(nil)

func newTimers(cfg Config) *timers {
	election := time.NewTimer(time.Hour)
	election.Stop()
	beat := time.NewTimer(time.Hour)
	beat.Stop()
	return &timers{
		election: election, beat: beat,
		random:      rand.New(rand.NewSource(time.Now().UnixNano() + int64(cfg.ID))),
		electionMin: cfg.ElectionMin, electionMax: cfg.ElectionMax, heartbeat: cfg.Heartbeat,
	}
}

func (timers *timers) ResetElection() {
	spread := timers.electionMax - timers.electionMin
	delay := timers.electionMin + time.Duration(timers.random.Int63n(int64(spread)))
	resetTimer(timers.election, &timers.electionArmed, delay)
}

func (timers *timers) ResetHeartbeat() {
	resetTimer(timers.beat, &timers.beatArmed, timers.heartbeat)
}

func resetTimer(timer *time.Timer, armed *bool, delay time.Duration) {
	if *armed && !timer.Stop() {
		// The serialized event loop clears armed when it consumes the tick.
		<-timer.C
	}
	timer.Reset(delay)
	*armed = true
}
