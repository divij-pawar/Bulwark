// Command bulwark runs every Bulwark service and tool from one binary:
//
//	bulwark gateway | engine | admin | simulator   run a service
//	bulwark demo                                   everything in one process, no dependencies
//	bulwark loadgen                                drive the gateway and report latency
//	bulwark e2e                                    end-to-end checks against a running deployment
//	bulwark replay                                 rebuild state from the log and verify the read model
//	bulwark chaos                                  measure per-partition processing gaps during failures
//	bulwark costsim                                simulate autoscaling cost against static provisioning
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

var commands = map[string]func(ctx context.Context, args []string) error{
	"gateway":   runGateway,
	"engine":    runEngine,
	"admin":     runAdmin,
	"simulator": runSimulator,
	"demo":      runDemo,
	"loadgen":   runLoadgen,
	"e2e":       runE2E,
	"replay":    runReplay,
	"chaos":     runChaos,
	"costsim":   runCostSim,
	"probe":     runProbe,
	"lag":       runLag,
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage: bulwark <command> [flags]

services:  gateway  engine  admin  simulator
tools:     demo  loadgen  e2e  replay  chaos  costsim  lag

Run "bulwark <command> -h" for command flags.`)
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, ok := commands[os.Args[1]]
	if !ok {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := cmd(ctx, os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
