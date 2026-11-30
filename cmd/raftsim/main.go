package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	commands := map[string]func(context.Context, []string) error{
		"sim": simulate, "stress": stress, "replay": replay, "shrink": shrink,
		"mutations": mutations, "node": node, "client": client, "bench": benchmark,
	}
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprintln(os.Stdout, `raftsim <command> [flags]

  sim         Run a seed and optionally save its replay and reduced schedule
  stress      Run consecutive seeds and measure simulated cluster-hours per second
  replay      Verify a saved run against its recorded digest
  shrink      Minimize a saved failing schedule
  mutations   Measure which Raft defects the verification suite catches
  node        Run a persistent member on TCP
  client      Send a KV operation or request node status
  bench       Measure a local three-node cluster, optionally comparing it with etcd

Use raftsim <command> -h for flags.`)
		return nil
	}
	command := commands[args[0]]
	if command == nil {
		return fmt.Errorf("unknown command %q, see raftsim help", args[0])
	}
	err := command(ctx, args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func printJSON(w io.Writer, value any) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}
