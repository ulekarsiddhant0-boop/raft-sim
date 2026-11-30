package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"raftsim/sim"
)

func TestSimSavesCustomSchedule(t *testing.T) {
	dir := t.TempDir()
	schedule := filepath.Join(dir, "actions.json")
	recordPath := filepath.Join(dir, "run.json")
	const actions = `[
		{"at_ms": 500, "kind": "propose", "retry": true,
		 "command": {"id": 1, "input": {"kind": "put", "key": "greeting", "value": "hello"}}},
		{"at_ms": 1000, "kind": "require-complete", "command": {"id": 1}}
	]`
	if err := os.WriteFile(schedule, []byte(actions), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"sim", "-nodes", "1", "-duration", "1500",
		"-schedule", schedule, "-trace", "-check-liveness", "-out", recordPath}); err != nil {
		t.Fatal(err)
	}
	record, err := readReplay(recordPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(record.Actions) != 2 || !record.Config.Trace || !record.Config.CheckLiveness {
		t.Fatalf("saved replay does not contain the requested schedule and options: %+v", record)
	}
	traced := sim.Run(record.Config, record.Actions)
	record.Config.Trace = false
	plain := sim.Run(record.Config, record.Actions)
	if traced.Failure != nil || traced.Completed != 1 || len(traced.Trace) == 0 {
		t.Fatalf("traced replay: failure=%v completed=%d trace events=%d", traced.Failure, traced.Completed, len(traced.Trace))
	}
	if plain.Digest != record.Digest || traced.Digest != record.Digest || len(plain.Trace) != 0 {
		t.Fatal("trace output changed the saved run's digest")
	}
}
