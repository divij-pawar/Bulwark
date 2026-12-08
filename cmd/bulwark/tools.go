package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/bulwark-rms/bulwark/internal/app"
	"github.com/bulwark-rms/bulwark/internal/chaos"
	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/costsim"
	"github.com/bulwark-rms/bulwark/internal/replay"
	"github.com/bulwark-rms/bulwark/internal/store/pgstore"
)

func writeJSON(path string, v any) error {
	b, _ := json.MarshalIndent(v, "", "  ")
	if path == "" {
		_, err := os.Stdout.Write(append(b, '\n'))
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

func runReplay(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("replay", flag.ExitOnError)
	cfgPath := fs.String("config", "", "config file")
	reset := fs.Bool("reset", false, "delete the read model so a (stopped) engine rebuilds it from offset 0 on restart")
	out := fs.String("out", "", "write the JSON report here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	rt, err := app.NewRuntime(ctx, cfg, "replay", nil)
	if err != nil {
		return err
	}
	defer rt.Close()
	st, err := pgstore.Open(ctx, cfg.Postgres.DSN, 4, rt.Reg)
	if err != nil {
		return err
	}
	defer st.Close()
	if *reset {
		if err := st.ResetReadModel(ctx, app.EngineGroup); err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, "read model deleted; start the engine to rebuild it from the log")
		return nil
	}
	rep, err := replay.Verify(ctx, replay.Options{Bus: rt.Bus, Store: st, Registry: rt.Reg, Consumer: app.EngineGroup, Log: rt.Log})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "replayed %d records (%d fills, %d poison) across %d partitions in %.2fs: %.0f records/s, %.0f fills/s\n",
		rep.Records, rep.Fills, rep.Poison, rep.Partitions, rep.Seconds, rep.RecordsPerSec, rep.FillsPerSec)
	fmt.Fprintf(os.Stderr, "compared %d accounts: %d mismatches\n", rep.Accounts, len(rep.Mismatches))
	for i, m := range rep.Mismatches {
		if i == 20 {
			fmt.Fprintf(os.Stderr, "  ... and %d more\n", len(rep.Mismatches)-20)
			break
		}
		fmt.Fprintln(os.Stderr, "  "+m)
	}
	if err := writeJSON(*out, rep); err != nil {
		return err
	}
	if len(rep.Mismatches) > 0 {
		return errors.New("read model does not match the log")
	}
	return nil
}

func runChaos(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("chaos", flag.ExitOnError)
	cfgPath := fs.String("config", "", "config file")
	dur := fs.Duration("duration", 90*time.Second, "how long to send probes")
	interval := fs.Duration("interval", 20*time.Millisecond, "probe interval per partition")
	out := fs.String("out", "", "write the JSON report here")
	var actions []chaos.Action
	fs.Func("action", `"<offset>=<shell command>", e.g. "30s=docker kill rms-engine-1" (repeatable)`, func(s string) error {
		at, cmd, ok := strings.Cut(s, "=")
		if !ok {
			return errors.New("want <offset>=<command>")
		}
		d, err := time.ParseDuration(at)
		if err != nil {
			return err
		}
		actions = append(actions, chaos.Action{At: d, Cmd: cmd})
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	rt, err := app.NewRuntime(ctx, cfg, "chaos", nil)
	if err != nil {
		return err
	}
	defer rt.Close()
	rep, err := chaos.Run(ctx, chaos.Options{Bus: rt.Bus, Interval: *interval, Duration: *dur, Actions: actions})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "\nprobes: %d sent, %d processed, %d lost, %d reprocessed after failover\n",
		rep.Sent, rep.Acked, rep.Lost, rep.Reprocessed)
	fmt.Fprintf(os.Stderr, "probe round trip: p50 %.1f ms, p99 %.1f ms, max %.1f ms\n", rep.RTT["p50"], rep.RTT["p99"], rep.RTT["max"])
	for _, a := range rep.Actions {
		fmt.Fprintf(os.Stderr, "after %q: worst partition stalled %.0f ms (%d partitions affected)\n", a.Cmd, a.OutageMs, a.PartitionsHit)
	}
	return writeJSON(*out, rep)
}

func runCostSim(_ context.Context, args []string) error {
	o := costsim.Defaults()
	fs := flag.NewFlagSet("costsim", flag.ExitOnError)
	fs.Float64Var(&o.CapacityPerReplica, "capacity", 0, "measured fills/s one engine replica sustains (required)")
	fs.Float64Var(&o.PeakRate, "peak", 0, "peak fills/s of the simulated day (default 8x capacity)")
	fs.Float64Var(&o.TroughRatio, "trough", o.TroughRatio, "quietest hour as a fraction of peak")
	fs.IntVar(&o.Bursts, "bursts", o.Bursts, "volatility bursts per day")
	fs.Float64Var(&o.TargetUtilization, "target-util", o.TargetUtilization, "autoscaler target utilization")
	fs.Float64Var(&o.StaticHeadroom, "headroom", o.StaticHeadroom, "static provisioning headroom over peak")
	fs.Float64Var(&o.PricePerReplicaHour, "price", o.PricePerReplicaHour, "USD per replica-hour")
	fs.IntVar(&o.ScaleUpDelaySec, "scale-up-delay", o.ScaleUpDelaySec, "seconds until a new replica is ready")
	out := fs.String("out", "", "write the JSON result here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.CapacityPerReplica <= 0 {
		return errors.New("-capacity is required (use the measured engine throughput per replica)")
	}
	if o.PeakRate == 0 {
		o.PeakRate = 8 * o.CapacityPerReplica
	}
	r := costsim.Run(o)
	fmt.Fprintf(os.Stderr, "SIMULATED day, synthetic diurnal profile, peak %.0f fills/s, capacity %.0f fills/s per replica\n", o.PeakRate, o.CapacityPerReplica)
	fmt.Fprintf(os.Stderr, "  static:     %d replicas all day = %.0f replica-hours ($%.2f), avg utilization %.0f%%\n",
		r.StaticReplicas, r.StaticReplicaHours, r.StaticCostUSD, r.StaticUtilization*100)
	fmt.Fprintf(os.Stderr, "  autoscaled: avg %.1f replicas (max %d) = %.0f replica-hours ($%.2f), avg utilization %.0f%%\n",
		r.AutoAvgReplicas, r.AutoMaxReplicas, r.AutoReplicaHours, r.AutoCostUSD, r.AutoUtilization*100)
	fmt.Fprintf(os.Stderr, "  savings %.1f%%, %d scale events, backlog over %.0fs SLO for %.1f min, worst backlog %.1fs\n",
		r.SavingsPct, r.ScaleEvents, o.LagSLOSec, r.SLOMissMinutes, r.MaxBacklogSec)
	return writeJSON(*out, r)
}
