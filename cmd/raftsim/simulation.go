package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"raftsim/raft"
	"raftsim/sim"
)

type replayFile struct {
	Version int          `json:"version"`
	Config  sim.Config   `json:"config"`
	Actions []sim.Action `json:"actions"`
	Digest  string       `json:"digest"`
	Failure *sim.Failure `json:"failure,omitempty"`
}

func detectReplay(config sim.Config, actions []sim.Action, result sim.Result) replayFile {
	return replayFile{Version: 1, Config: config, Actions: actions, Digest: result.Digest, Failure: result.Failure}
}

func writeReplay(path string, record replayFile) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(record, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0644)
}

func readReplay(path string) (replayFile, error) {
	var record replayFile
	data, err := os.ReadFile(path)
	if err != nil {
		return record, err
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return record, err
	}
	if record.Version != 1 || record.Digest == "" {
		return record, fmt.Errorf("unsupported or incomplete replay file")
	}
	return record, nil
}

func simFlags(flags *flag.FlagSet, config *sim.Config) {
	flags.Uint64Var(&config.Seed, "seed", 1, "first deterministic workload seed")
	flags.IntVar(&config.Nodes, "nodes", 3, "number of Raft members")
	flags.Int64Var(&config.Duration, "duration", 5000, "virtual duration in milliseconds")
	flags.BoolVar(&config.CheckLiveness, "check-liveness", false, "check progress after a stable recovery window")
}

func validateSim(config sim.Config) error {
	if config.Nodes < 1 || config.Nodes > 64 || config.Duration < 1 || config.Duration > 1<<60 {
		return fmt.Errorf("simulation requires 1–64 members and a duration between 1 and 2^60 milliseconds")
	}
	return nil
}

func readSchedule(path string) ([]sim.Action, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var actions []sim.Action
	if err := json.Unmarshal(data, &actions); err != nil {
		return nil, fmt.Errorf("decode schedule %q: %w", path, err)
	}
	return actions, nil
}

func simulate(_ context.Context, args []string) error {
	flags := flag.NewFlagSet("sim", flag.ContinueOnError)
	var config sim.Config
	simFlags(flags, &config)
	mutation := flags.String("mutation", "", "enable a listed Raft mutation")
	schedule := flags.String("schedule", "", "read an action array from this JSON file")
	path := flags.String("out", "", "save the replay JSON here")
	reduced := flags.String("shrink-out", "", "save a reduced replay JSON on failure")
	full := flags.Bool("full", false, "include the complete client history")
	flags.BoolVar(&config.Trace, "trace", false, "include the virtual event trace")
	if err := parse(flags, args); err != nil {
		return err
	}
	if err := validateSim(config); err != nil {
		return err
	}
	config.Mutation = raft.Mutation(*mutation)
	if !knownMutation(config.Mutation) {
		return fmt.Errorf("unknown mutation %q", *mutation)
	}
	var actions []sim.Action
	if *schedule == "" {
		actions = sim.Generate(config.Seed, config)
	} else {
		var err error
		actions, err = readSchedule(*schedule)
		if err != nil {
			return err
		}
	}
	result := sim.Run(config, actions)
	if *path != "" {
		if err := writeReplay(*path, detectReplay(config, actions, result)); err != nil {
			return err
		}
	}
	if result.Failure != nil && *reduced != "" {
		minimal, reducedResult := sim.Shrink(config, actions)
		if err := writeReplay(*reduced, detectReplay(config, minimal, reducedResult)); err != nil {
			return err
		}
	}
	if !*full {
		result.History = nil
	}
	if err := printJSON(os.Stdout, result); err != nil {
		return err
	}
	if result.Failure != nil {
		return fmt.Errorf("simulation failed at seed %d", config.Seed)
	}
	return nil
}

func replay(_ context.Context, args []string) error {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	in := flags.String("in", "", "recorded replay file")
	full := flags.Bool("full", false, "include the complete client history")
	trace := flags.Bool("trace", false, "include the virtual event trace")
	if err := parse(flags, args); err != nil {
		return err
	}
	record, err := readReplay(*in)
	if err != nil {
		return err
	}
	if *trace {
		record.Config.Trace = true
	}
	result := sim.Run(record.Config, record.Actions)
	if result.Digest != record.Digest {
		return fmt.Errorf("replay digest mismatch, expected %s, got %s", record.Digest, result.Digest)
	}
	if !*full {
		result.History = nil
	}
	return printJSON(os.Stdout, result)
}

func shrink(_ context.Context, args []string) error {
	flags := flag.NewFlagSet("shrink", flag.ContinueOnError)
	in := flags.String("in", "", "recorded failing replay file")
	out := flags.String("out", "", "destination for minimized replay JSON")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *out == "" {
		return fmt.Errorf("shrink requires -out")
	}
	record, err := readReplay(*in)
	if err != nil {
		return err
	}
	original := sim.Run(record.Config, record.Actions)
	if original.Digest != record.Digest || original.Failure == nil {
		return fmt.Errorf("replay must reproduce the recorded failure")
	}
	actions, result := sim.Shrink(record.Config, record.Actions)
	if err := writeReplay(*out, detectReplay(record.Config, actions, result)); err != nil {
		return err
	}
	return printJSON(os.Stdout, struct {
		Before int          `json:"original_actions"`
		After  int          `json:"remaining_actions"`
		Digest string       `json:"digest"`
		Failed *sim.Failure `json:"failure"`
	}{len(record.Actions), len(actions), result.Digest, result.Failure})
}

func stress(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("stress", flag.ContinueOnError)
	var config sim.Config
	simFlags(flags, &config)
	count := flags.Int("seeds", 100, "number of consecutive seeds")
	out := flags.String("out", "data/failure.json", "failing replay destination")
	if err := parse(flags, args); err != nil {
		return err
	}
	if err := validateSim(config); err != nil {
		return err
	}
	if *count <= 0 {
		return fmt.Errorf("stress requires a positive seed count")
	}
	started := time.Now()
	var events uint64
	var elapsed int64
	var completed int
	var replayed bool
	for seed := 0; seed < *count; seed++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		actions := sim.Generate(config.Seed, config)
		result := sim.Run(config, actions)
		events += result.Events
		elapsed += result.Duration
		completed += result.Completed
		if result.Failure != nil {
			replayed = sim.Run(config, actions).Digest == result.Digest
			if err := writeReplay(*out, detectReplay(config, actions, result)); err != nil {
				return err
			}
			minimal, reduced := sim.Shrink(config, actions)
			smallPath := *out + ".min.json"
			if err := writeReplay(smallPath, detectReplay(config, minimal, reduced)); err != nil {
				return err
			}
			return fmt.Errorf("seed %d failed, replay=%s minimized=%s digest_match=%t: %v",
				config.Seed, *out, smallPath, replayed, result.Failure)
		}
		config.Seed++
	}
	wall := time.Since(started).Seconds()
	return printJSON(os.Stdout, struct {
		Seeds              int     `json:"seeds"`
		Events             uint64  `json:"events"`
		Completed          int     `json:"completed_operations"`
		WallSeconds        float64 `json:"wall_seconds"`
		ClusterHoursPerSec float64 `json:"cluster_hours_per_wall_second"`
	}{*count, events, completed, wall, float64(elapsed) / 3_600_000 / wall})
}
