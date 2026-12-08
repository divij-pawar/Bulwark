package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/loadgen"
)

func runLoadgen(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("loadgen", flag.ExitOnError)
	peers := fs.String("peers", "localhost:7070", "comma-separated gateway replicas (as configured in gateway.peers)")
	rps := fs.Int("rps", 5000, "target orders/second")
	dur := fs.Duration("duration", 30*time.Second, "steady-state duration")
	warmup := fs.Duration("warmup", 5*time.Second, "warm-up phase at the target rate (excluded from steady results)")
	scenario := fs.String("scenario", "steady", "steady | spike | soak")
	spikeMult := fs.Int("spike-mult", 10, "spike scenario: rate multiplier")
	spikeDur := fs.Duration("spike-duration", 30*time.Second, "spike scenario: spike length")
	accounts := fs.Int("accounts", 10_000, "accounts to spread orders over (fund them first with /v1/seed)")
	prefix := fs.String("prefix", "acct", "account id prefix")
	workers := fs.Int("workers", 256, "concurrent in-flight requests")
	conns := fs.Int("conns", 4, "gRPC connections per replica")
	stream := fs.Bool("stream", false, "send over StreamOrders (persistent bidirectional streams) instead of unary calls")
	bad := fs.Float64("bad-pct", 1, "percent of deliberately invalid orders")
	pricesURL := fs.String("prices-url", "", "simulator /v1/prices URL to follow live prices")
	out := fs.String("out", "", "write JSON results here")
	cfgPath := fs.String("config", "", "config file (for instruments)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	var phases []loadgen.Phase
	if *warmup > 0 {
		phases = append(phases, loadgen.Phase{Name: "warmup", RPS: *rps, Duration: *warmup})
	}
	switch *scenario {
	case "steady", "soak":
		phases = append(phases, loadgen.Phase{Name: *scenario, RPS: *rps, Duration: *dur})
	case "spike":
		phases = append(phases,
			loadgen.Phase{Name: "base", RPS: *rps, Duration: *dur},
			loadgen.Phase{Name: "spike", RPS: *rps * *spikeMult, Duration: *spikeDur},
			loadgen.Phase{Name: "recover", RPS: *rps, Duration: *dur})
	default:
		return fmt.Errorf("unknown scenario %q", *scenario)
	}
	res, err := loadgen.Run(ctx, loadgen.Options{
		Peers: strings.Split(*peers, ","), ConnsPerPeer: *conns, Workers: *workers, Phases: phases,
		Accounts: *accounts, Prefix: *prefix, Symbols: perpSymbols(cfg), RefPrices: refPrices(cfg),
		PricesURL: *pricesURL, BadOrderPct: *bad, Stream: *stream, Seed: uint64(time.Now().UnixNano()), Out: *out,
	})
	if err != nil {
		return err
	}
	fmt.Println()
	fmt.Printf("%-8s %10s %12s %10s %10s %10s %10s %10s %9s\n", "phase", "target/s", "achieved/s", "p50 µs", "p99 µs", "p99.9 µs", "max µs", "errors", "dropped")
	for _, p := range append(res.Phases, res.Total) {
		fmt.Printf("%-8s %10d %12.0f %10.0f %10.0f %10.0f %10.0f %10d %9d\n", p.Name, p.TargetRPS, p.AchievedRPS,
			p.Latency.P50, p.Latency.P99, p.Latency.P999, p.Latency.Max, p.Errors, p.Dropped)
	}
	fmt.Printf("\nserver-side pipeline time: p50 %.0fµs  p99 %.0fµs\n", res.Total.Service.P50, res.Total.Service.P99)
	fmt.Println("rejections:")
	for _, k := range res.SortedRejections() {
		fmt.Printf("  %-40s %d\n", k, res.Rejections[k])
	}
	if *out == "" {
		return nil
	}
	b, _ := json.Marshal(res.Total)
	fmt.Fprintf(os.Stderr, "\nwrote %s\n%s\n", *out, b)
	return nil
}
