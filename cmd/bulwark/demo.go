package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/app"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/loadgen"
	"github.com/bulwark-rms/bulwark/internal/pretrade"
	"github.com/bulwark-rms/bulwark/internal/store/cache"
	"github.com/bulwark-rms/bulwark/internal/store/memstore"
)

// runDemo runs every service in one process on the in-memory bus, store and
// cache: no Docker, Kafka, Postgres or Redis needed.
func runDemo(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	accounts := fs.Int("accounts", 500, "accounts to fund")
	rps := fs.Int("rps", 200, "background order rate (0 disables)")
	cfgPath := fs.String("config", "", "optional YAML config")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	cfg.Engine.Workers = 2
	if cfg.LogLevel == "info" {
		cfg.LogLevel = "warn"
	}
	cfg.Gateway.Peers = nil
	b := bus.NewMem(cfg.Kafka.Partitions, 500_000)
	if err := b.EnsureTopics(ctx, bus.Topics(cfg.Kafka.Partitions)); err != nil {
		return err
	}
	mk := func(name string) (*app.Runtime, error) { return app.NewRuntime(ctx, cfg, name, b) }
	rts := map[string]*app.Runtime{}
	for _, n := range []string{"gateway", "engine", "admin", "simulator"} {
		if rts[n], err = mk(n); err != nil {
			return err
		}
	}
	st := memstore.New(rts["engine"].Reg)
	snaps := cache.NewMem()
	var src pretrade.TokenSource
	if gl := cfg.Gateway.GlobalRateLimit; gl.Enabled {
		src = pretrade.NewMemTokenSource(gl.PerSecond, gl.Burst)
	}
	gw := app.NewGateway(rts["gateway"], src)

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error { return app.RunSimulator(ctx, rts["simulator"]) })
	eg.Go(func() error { return app.RunEngine(ctx, rts["engine"], st, snaps) })
	eg.Go(func() error { return app.RunAdmin(ctx, rts["admin"], st, snaps) })
	eg.Go(func() error { return app.RunGateway(ctx, rts["gateway"], gw) })

	eg.Go(func() error {
		for !rts["gateway"].Ready.IsReady() || !rts["engine"].Ready.IsReady() {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(50 * time.Millisecond):
			}
		}
		for i := range *accounts {
			id := fmt.Sprintf("acct-%d", i)
			d := &pb.Deposit{AccountId: id, Amount: int64(domain.FromInt(100_000)), Reference: "demo"}
			b.Produce(ctx, bus.Keyed(bus.TopicAccountEvents, id, events.Marshal(d, events.Meta{})), nil)
		}
		printDemoBanner(cfg, *accounts, *rps)
		if *rps <= 0 {
			return nil
		}
		time.Sleep(time.Second)
		_, err := loadgen.Run(ctx, loadgen.Options{
			Peers: []string{"localhost" + cfg.Gateway.GRPCAddr}, ConnsPerPeer: 1, Workers: 16,
			Phases:   []loadgen.Phase{{Name: "demo", RPS: *rps, Duration: 365 * 24 * time.Hour}},
			Accounts: *accounts, Prefix: "acct", Symbols: perpSymbols(cfg), RefPrices: refPrices(cfg),
			PricesURL: "http://localhost" + cfg.Simulator.HTTPAddr + "/v1/prices", BadOrderPct: 1,
			Seed: 7, ReportEvery: 10 * time.Second,
		})
		if ctx.Err() != nil {
			return nil
		}
		return err
	})
	return eg.Wait()
}

func printDemoBanner(cfg config.Config, accounts, rps int) {
	fmt.Fprintf(os.Stderr, `
Bulwark demo is running (in-memory bus, store and cache).

  gateway gRPC   localhost%s   (RiskGatewayService)
  admin API      http://localhost%s   (X-API-Key: dev-operator-key)
  simulator      http://localhost%s/v1/prices
  metrics        http://localhost%s/metrics

  %d accounts funded with 100,000 each; background flow %d orders/s.

Try:
  curl -s -H 'X-API-Key: dev-viewer-key' localhost%s/v1/risk/top?n=5 | jq
  curl -s -XPOST localhost%s/v1/shock -d '{"underlying":"BTC","pct":-15}'
  curl -s -H 'X-API-Key: dev-viewer-key' localhost%s/v1/sagas | jq

`, cfg.Gateway.GRPCAddr, cfg.Admin.HTTPAddr, cfg.Simulator.HTTPAddr, cfg.Engine.HTTPAddr,
		accounts, rps, cfg.Admin.HTTPAddr, cfg.Simulator.HTTPAddr, cfg.Admin.HTTPAddr)
}

func perpSymbols(cfg config.Config) []string {
	var out []string
	for _, in := range cfg.Instruments {
		if in.Kind == "perp" || strings.HasSuffix(in.Symbol, "-PERP") {
			out = append(out, in.Symbol)
		}
	}
	return out
}

func refPrices(cfg config.Config) map[string]float64 {
	out := map[string]float64{}
	for _, in := range cfg.Instruments {
		if f, err := domain.Parse(in.RefPrice); err == nil {
			out[in.Symbol] = f.Float()
		}
	}
	return out
}
