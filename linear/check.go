// Package linear checks histories against the sequential specification of an
// initially empty key-value store.
package linear

import (
	"fmt"
	"sort"
)

// Kind identifies a single-key operation.
type Kind string

const (
	Get    Kind = "get"
	Put    Kind = "put"
	Delete Kind = "delete"
	CAS    Kind = "cas"
)

// Input describes an operation. CAS matches on both presence and value. A
// successful CAS stores Value, and Expected is ignored when ExpectedFound is false.
type Input struct {
	Kind          Kind   `json:"kind"`
	Key           string `json:"key"`
	Value         string `json:"value,omitempty"`
	Expected      string `json:"expected,omitempty"`
	ExpectedFound bool   `json:"expected_found,omitempty"`
}

// Output describes a successful response. Get returns Value and Found, CAS
// returns Swapped, and Put and Delete return the zero value.
type Output struct {
	Value   string `json:"value,omitempty"`
	Found   bool   `json:"found,omitempty"`
	Swapped bool   `json:"swapped,omitempty"`
}

// Operation records an invocation and its response, if observed. A nil Output
// means the operation is pending and Return is ignored. ID must be unique.
// Client is retained for diagnostics. Use strictly increasing timestamps to
// distinguish ordered events, as a return and call at the same time may overlap.
type Operation struct {
	ID     uint64  `json:"id"`
	Client uint64  `json:"client"`
	Call   int64   `json:"call"`
	Return int64   `json:"return"`
	Input  Input   `json:"input"`
	Output *Output `json:"output,omitempty"`
}

// Report contains a legal operation order when the history is linearizable.
// Witness includes all completed operations and may include pending operations.
// Explored counts the expanded search configurations. FailedKey identifies the
// first key for which there was no legal order.
type Report struct {
	Linearizable bool     `json:"linearizable"`
	Witness      []uint64 `json:"witness,omitempty"`
	Explored     uint64   `json:"explored"`
	FailedKey    string   `json:"failed_key"`
}

// Check verifies real-time order and searches for a legal sequential execution.
// It returns an error for a malformed history. Pending operations may be omitted
// or completed with any result allowed by the sequential specification.
func Check(history []Operation) (Report, error) {
	partitions := make(map[string][]Operation)
	ids := make(map[uint64]struct{}, len(history))
	for _, operation := range history {
		if _, duplicate := ids[operation.ID]; duplicate {
			return Report{}, fmt.Errorf("duplicate operation ID %d", operation.ID)
		}
		ids[operation.ID] = struct{}{}
		if operation.Output != nil && operation.Return < operation.Call {
			return Report{}, fmt.Errorf("operation %d returned before its invocation", operation.ID)
		}
		switch operation.Input.Kind {
		case Get, Put, Delete, CAS:
		default:
			return Report{}, fmt.Errorf("operation %d has unknown kind %q", operation.ID, operation.Input.Kind)
		}
		key := operation.Input.Key
		partitions[key] = append(partitions[key], operation)
	}

	// Linearizability is compositional because each operation touches one key.
	keys := make([]string, 0, len(partitions))
	for key := range partitions {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	type linearizationPoint struct {
		time int64
		id   uint64
	}
	points := make([]linearizationPoint, 0, len(history))
	var report Report
	for _, key := range keys {
		search := newKeySearch(partitions[key])
		found := search.visit(cell{}, len(search.byReturn), 0, 0)
		report.Explored += search.explored
		if !found {
			report.FailedKey = key
			return report, nil
		}
		if len(search.witness) == 0 {
			continue
		}
		// Each chosen point is inside its operation's interval and monotonic
		// within the witness. The stable merge preserves both properties.
		point := search.history[search.witness[0]].Call
		for _, index := range search.witness {
			operation := search.history[index]
			if operation.Call > point {
				point = operation.Call
			}
			points = append(points, linearizationPoint{time: point, id: operation.ID})
		}
	}
	sort.SliceStable(points, func(i, j int) bool { return points[i].time < points[j].time })
	report.Linearizable = true
	report.Witness = make([]uint64, 0, len(points))
	for _, point := range points {
		report.Witness = append(report.Witness, point.id)
	}
	return report, nil
}

type cell struct {
	value string
	found bool
}

func step(current cell, input Input) (cell, Output) {
	switch input.Kind {
	case Get:
		return current, Output{Value: current.value, Found: current.found}
	case Put:
		return cell{value: input.Value, found: true}, Output{}
	case Delete:
		return cell{}, Output{}
	case CAS:
		if current.found == input.ExpectedFound && (!current.found || current.value == input.Expected) {
			return cell{value: input.Value, found: true}, Output{Swapped: true}
		}
		return current, Output{}
	default:
		panic("validated operation kind")
	}
}

type configuration struct {
	selected string
	current  cell
}

type keySearch struct {
	history  []Operation
	byReturn []int
	selected []byte
	witness  []int
	failed   map[configuration]struct{}
	explored uint64
}

func newKeySearch(history []Operation) keySearch {
	sort.Slice(history, func(i, j int) bool {
		if history[i].Call != history[j].Call {
			return history[i].Call < history[j].Call
		}
		return history[i].ID < history[j].ID
	})
	search := keySearch{history: history, selected: make([]byte, (len(history)+7)/8)}
	for index, operation := range history {
		if operation.Output != nil {
			search.byReturn = append(search.byReturn, index)
		}
	}
	sort.Slice(search.byReturn, func(i, j int) bool {
		left, right := history[search.byReturn[i]], history[search.byReturn[j]]
		if left.Return != right.Return {
			return left.Return < right.Return
		}
		return left.ID < right.ID
	})
	return search
}

func (s *keySearch) includes(index int) bool {
	return s.selected[index/8]&(1<<uint(index%8)) != 0
}

// visit implements Wing-Gong-Lowe backtracking. Only invocations preceding the
// first outstanding response can be placed next. Failed configurations are
// keyed by both the selected set and sequential state, regardless of path.
func (s *keySearch) visit(current cell, remaining, firstCall, firstReturn int) bool {
	if remaining == 0 {
		return true
	}
	if _, known := s.failed[configuration{selected: string(s.selected), current: current}]; known {
		return false
	}
	for s.includes(firstCall) {
		firstCall++
	}
	for s.includes(s.byReturn[firstReturn]) {
		firstReturn++
	}
	deadline := s.history[s.byReturn[firstReturn]].Return
	s.explored++
	for index := firstCall; index < len(s.history) && s.history[index].Call <= deadline; index++ {
		if s.includes(index) {
			continue
		}
		operation := s.history[index]
		next, expected := step(current, operation.Input)
		if operation.Output != nil && *operation.Output != expected {
			continue
		}
		if operation.Output == nil && next == current {
			continue // A pending operation with no effect can be omitted.
		}

		nextRemaining := remaining
		if operation.Output != nil {
			nextRemaining--
		}
		mask := byte(1 << uint(index%8))
		s.selected[index/8] |= mask
		s.witness = append(s.witness, index)
		if s.visit(next, nextRemaining, firstCall, firstReturn) {
			return true
		}
		s.witness = s.witness[:len(s.witness)-1]
		s.selected[index/8] &^= mask
		if operation.Input.Kind == Get || (operation.Input.Kind == CAS && !expected.Swapped) {
			// A legal read or failed CAS can move earlier without changing
			// state at either position.
			break
		}
	}
	if s.failed == nil {
		s.failed = make(map[configuration]struct{})
	}
	s.failed[configuration{selected: string(s.selected), current: current}] = struct{}{}
	return false
}
