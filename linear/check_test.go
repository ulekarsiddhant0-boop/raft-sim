package linear

import (
	"math/rand"
	"reflect"
	"testing"
)

func TestBacktrackingAndCrossKeyWitness(t *testing.T) {
	history := []Operation{
		{ID: 3, Call: 6, Return: 7, Input: Input{Kind: Get, Key: "x"}, Output: &Output{Value: "red", Found: true}},
		{ID: 1, Call: 0, Return: 5, Input: Input{Kind: Put, Key: "x", Value: "red"}, Output: &Output{}},
		{ID: 2, Call: 1, Return: 4, Input: Input{Kind: Put, Key: "x", Value: "blue"}, Output: &Output{}},
		{ID: 4, Call: 0, Return: 0, Input: Input{Kind: Get, Key: "a"}, Output: &Output{}},
	}
	report, err := Check(history)
	if err != nil || !report.Linearizable || !reflect.DeepEqual(report.Witness, []uint64{4, 2, 1, 3}) {
		t.Fatalf("Check() = %+v, %v", report, err)
	}
	if history[0].ID != 3 {
		t.Fatal("Check modified the caller's history")
	}
}

func TestWriteCanMatterLater(t *testing.T) {
	history := []Operation{
		{ID: 1, Call: 0, Return: 4, Input: Input{Kind: Delete, Key: "x"}, Output: &Output{}},
		{ID: 2, Call: 1, Return: 5, Input: Input{Kind: Put, Key: "x", Value: "a"}, Output: &Output{}},
		{ID: 3, Call: 6, Return: 7, Input: Input{Kind: Get, Key: "x"}, Output: &Output{}},
	}
	report, err := Check(history)
	if err != nil || !report.Linearizable || !reflect.DeepEqual(report.Witness, []uint64{2, 1, 3}) {
		t.Fatalf("Check() = %+v, %v", report, err)
	}
}

func TestPendingAndRealTime(t *testing.T) {
	history := []Operation{
		{ID: 1, Call: 0, Input: Input{Kind: Put, Key: "x", Value: "a"}},
		{ID: 2, Call: 1, Return: 2, Input: Input{Kind: Get, Key: "x"}, Output: &Output{Value: "a", Found: true}},
		{ID: 3, Call: 0, Input: Input{Kind: Get, Key: "x"}},
	}
	report, err := Check(history)
	if err != nil || !report.Linearizable || !reflect.DeepEqual(report.Witness, []uint64{1, 2}) {
		t.Fatalf("Check() = %+v, %v", report, err)
	}

	history[0].Call = 3
	report, err = Check(history)
	if err != nil || report.Linearizable || report.FailedKey != "x" {
		t.Fatalf("Check() = %+v, %v", report, err)
	}

	// Equal timestamps permit either order.
	history[0].Call = 2
	report, err = Check(history)
	if err != nil || !report.Linearizable {
		t.Fatalf("Check() = %+v, %v", report, err)
	}
}

func TestPresenceCASAndDelete(t *testing.T) {
	history := []Operation{
		{ID: 1, Call: 0, Return: 1, Input: Input{Kind: CAS, Key: "x", ExpectedFound: true}, Output: &Output{}},
		{ID: 2, Call: 2, Return: 3, Input: Input{Kind: CAS, Key: "x"}, Output: &Output{Swapped: true}},
		{ID: 3, Call: 4, Return: 5, Input: Input{Kind: Get, Key: "x"}, Output: &Output{Found: true}},
		{ID: 4, Call: 6, Return: 7, Input: Input{Kind: Delete, Key: "x"}, Output: &Output{}},
		{ID: 5, Call: 8, Return: 9, Input: Input{Kind: Get, Key: "x"}, Output: &Output{}},
	}
	report, err := Check(history)
	if err != nil || !report.Linearizable {
		t.Fatalf("Check() = %+v, %v", report, err)
	}

	history[2].Output = &Output{}
	report, err = Check(history)
	if err != nil || report.Linearizable {
		t.Fatalf("Check() = %+v, %v", report, err)
	}
}

func TestLargeAndMalformedHistories(t *testing.T) {
	history := make([]Operation, 130)
	for i := range history {
		history[i] = Operation{ID: uint64(i), Call: int64(i * 2), Return: int64(i*2 + 1),
			Input: Input{Kind: Get, Key: "x"}, Output: &Output{}}
	}
	report, err := Check(history)
	if err != nil || !report.Linearizable || len(report.Witness) != len(history) {
		t.Fatalf("Check() = %+v, %v", report, err)
	}

	history[len(history)-1].Output = &Output{Found: true}
	report, err = Check(history)
	if err != nil || report.Linearizable {
		t.Fatalf("Check() = %+v, %v", report, err)
	}

	for _, malformed := range [][]Operation{
		{history[0], history[0]},
		{{Call: 3, Return: 2, Input: Input{Kind: Get}, Output: &Output{}}},
		{{Input: Input{Kind: "unknown"}}},
	} {
		if _, err := Check(malformed); err == nil {
			t.Errorf("Check(%+v) succeeded", malformed)
		}
	}
}

func TestCheckAgainstExhaustiveEnumeration(t *testing.T) {
	random := rand.New(rand.NewSource(421))
	kinds := []Kind{Get, Put, Delete, CAS}
	values := []string{"", "a", "b"}
	keys := []string{"x", "y"}
	for trial := 0; trial < 500; trial++ {
		history := make([]Operation, 7)
		for i := range history {
			input := Input{
				Kind:          kinds[random.Intn(len(kinds))],
				Key:           keys[random.Intn(len(keys))],
				Value:         values[random.Intn(len(values))],
				Expected:      values[random.Intn(len(values))],
				ExpectedFound: random.Intn(2) == 0,
			}
			call := int64(random.Intn(8))
			history[i] = Operation{ID: uint64(i), Call: call, Return: call + int64(random.Intn(5)), Input: input}
			if random.Intn(4) != 0 {
				output := Output{}
				if input.Kind == Get && random.Intn(2) == 0 {
					output.Found = true
					output.Value = values[random.Intn(len(values))]
				}
				if input.Kind == CAS {
					output.Swapped = random.Intn(2) == 0
				}
				history[i].Output = &output
			}
		}
		want := exhaustiveCheck(history, 0, make(map[string]cell))
		report, err := Check(history)
		if err != nil || report.Linearizable != want {
			t.Fatalf("trial %d: Check() = %+v, %v, want linearizable %t", trial, report, err, want)
		}
		if report.Linearizable {
			verifyWitness(t, history, report.Witness)
		}
	}
}

func exhaustiveCheck(history []Operation, selected uint64, state map[string]cell) bool {
	allCompleted := true
	for i, operation := range history {
		if operation.Output != nil && selected&(1<<uint(i)) == 0 {
			allCompleted = false
			break
		}
	}
	if allCompleted {
		return true
	}
	for i, operation := range history {
		if selected&(1<<uint(i)) != 0 || hasOutstandingPredecessor(history, selected, operation) {
			continue
		}
		previous := state[operation.Input.Key]
		next, output := step(previous, operation.Input)
		if operation.Output != nil && *operation.Output != output {
			continue
		}
		state[operation.Input.Key] = next
		found := exhaustiveCheck(history, selected|(1<<uint(i)), state)
		state[operation.Input.Key] = previous
		if found {
			return true
		}
	}
	return false
}

func hasOutstandingPredecessor(history []Operation, selected uint64, operation Operation) bool {
	for i, predecessor := range history {
		if predecessor.Output != nil && predecessor.Return < operation.Call && selected&(1<<uint(i)) == 0 {
			return true
		}
	}
	return false
}

func verifyWitness(t *testing.T, history []Operation, witness []uint64) {
	t.Helper()
	state := make(map[string]cell)
	var selected uint64
	for _, id := range witness {
		if id >= uint64(len(history)) || selected&(1<<id) != 0 {
			t.Fatalf("invalid witness ID %d", id)
		}
		operation := history[id]
		if hasOutstandingPredecessor(history, selected, operation) {
			t.Fatalf("witness orders operation %d before its predecessor", id)
		}
		next, output := step(state[operation.Input.Key], operation.Input)
		if operation.Output != nil && *operation.Output != output {
			t.Fatalf("witness gives operation %d output %+v, want %+v", id, output, *operation.Output)
		}
		state[operation.Input.Key] = next
		selected |= 1 << id
	}
	for i, operation := range history {
		if operation.Output != nil && selected&(1<<uint(i)) == 0 {
			t.Fatalf("witness omitted completed operation %d", i)
		}
	}
}
