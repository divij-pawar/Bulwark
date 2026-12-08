package main

import (
	"context"
	"flag"
	"strings"

	"github.com/bulwark-rms/bulwark/internal/e2e"
)

func runE2E(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("e2e", flag.ExitOnError)
	peers := fs.String("peers", "localhost:7070", "gateway replicas")
	adminURL := fs.String("admin", "http://localhost:7090", "admin API base URL")
	simURL := fs.String("sim", "http://localhost:7095", "simulator base URL")
	key := fs.String("key", "dev-operator-key", "operator API key")
	out := fs.String("out", "", "write JSON results here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	_, err := e2e.Run(ctx, e2e.Options{Peers: strings.Split(*peers, ","), AdminURL: *adminURL, SimURL: *simURL, OperatorKey: *key, Out: *out})
	return err
}
