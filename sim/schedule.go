package sim

import (
	"raftsim/linear"
	"raftsim/raft"
)

// Generate returns a seeded workload with a final recovery window. Its random
// stream is separate from delivery and election timing, so edits to a schedule
// do not alter its remaining external actions.
func Generate(seed uint64, config Config) []Action {
	config = config.defaults()
	if config.validate() != nil {
		return nil
	}
	var actions []Action
	word := seed
	next := func(limit uint64) uint64 {
		word = mix(word)
		return word % limit
	}
	at := func(percent int64) int64 {
		return config.Duration/100*percent + config.Duration%100*percent/100
	}
	kinds := [...]linear.Kind{linear.Put, linear.Get, linear.Get, linear.Delete, linear.CAS, linear.Put}
	keys := [...]string{"alpha", "beta", "gamma", "delta"}
	values := [...]string{"", "one", "two", "three", "four", "five"}
	for id := uint64(1); id <= 40; id++ {
		kind := kinds[next(uint64(len(kinds)))]
		input := linear.Input{Kind: kind, Key: keys[next(uint64(len(keys)))]}
		if kind == linear.Put || kind == linear.CAS {
			input.Value = values[next(uint64(len(values)))]
		}
		if kind == linear.CAS && next(2) != 0 {
			input.ExpectedFound = true
			input.Expected = values[next(uint64(len(values)))]
		}
		actions = append(actions, Action{At: at(7 + int64(id)*2), Kind: Propose, Retry: true,
			Command: raft.Command{ID: id, Input: input}})
	}
	for phase := int64(0); phase < 8; phase++ {
		when := 12 + phase*4 + int64(next(4))
		node := 1 + int(next(uint64(config.Nodes)))
		recoverAt := at(when + 3 + int64(next(4)))
		switch next(9) {
		case 0:
			actions = append(actions, Action{At: at(when), Kind: Crash, Node: node}, Action{At: recoverAt, Kind: Restart, Node: node})
		case 1:
			if config.Nodes > 1 {
				actions = append(actions, Action{At: at(when), Kind: Partition, Node: node}, Action{At: recoverAt, Kind: Heal, Node: node})
			}
		case 2, 3:
			fault := TornWrite
			if next(2) == 0 {
				fault = LoseSync
			}
			actions = append(actions, Action{At: at(when), Kind: fault, Node: node}, Action{At: recoverAt, Kind: Restart, Node: node})
		case 4:
			actions = append(actions, Action{At: at(when), Kind: Compact})
		default:
			if config.Nodes > 1 {
				peer := (node+int(next(uint64(config.Nodes-1))))%config.Nodes + 1
				faults := [...]ActionKind{DropNext, DuplicateNext, DelayNext}
				actions = append(actions, Action{At: at(when), Kind: faults[next(3)], Node: node, Peer: peer, Delay: 54})
			}
		}
	}
	actions = append(actions, Action{At: at(52), Kind: HealAll}, Action{At: at(52), Kind: ClearFaults})
	for node := 1; node <= config.Nodes; node++ {
		actions = append(actions, Action{At: at(52), Kind: Restart, Node: node})
	}
	actions = append(actions, Action{At: at(73), Kind: Compact})
	return actions
}

// Shrink removes groups of external actions while reproducing the same failure
// category. The returned schedule is deletion-minimal for a single action.
// Command IDs and the order of equally timed actions remain stable.
func Shrink(config Config, actions []Action) ([]Action, Result) {
	current := normalized(actions)
	result := Run(config, current)
	if result.Failure == nil {
		return current, result
	}
	kind := result.Failure.Kind
	for groups := 2; len(current) != 0; {
		groups = min(groups, len(current))
		removed := false
		for group := range groups {
			left := group * len(current) / groups
			right := (group + 1) * len(current) / groups
			candidate := make([]Action, 0, len(current)-(right-left))
			candidate = append(candidate, current[:left]...)
			candidate = append(candidate, current[right:]...)
			attempt := Run(config, candidate)
			if attempt.Failure != nil && attempt.Failure.Kind == kind {
				current, result = candidate, attempt
				groups = max(2, groups-1)
				removed = true
				break
			}
		}
		if removed {
			continue
		}
		if groups == len(current) {
			break
		}
		groups = min(len(current), groups*2)
	}
	return current, result
}
