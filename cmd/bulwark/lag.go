package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/config"
)

// runLag watches a consumer group's lag. With -until-zero it measures how
// fast the group drains a backlog, which is the group's real throughput.
func runLag(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("lag", flag.ExitOnError)
	cfgPath := fs.String("config", "", "config file")
	group := fs.String("group", "bulwark-engine", "consumer group")
	topic := fs.String("topic", bus.TopicAccountEvents, "topic")
	untilZero := fs.Bool("until-zero", false, "exit once lag reaches zero and report the drain rate")
	durable := fs.Bool("durable", false, "measure against the engine's Postgres checkpoints (state actually committed) instead of Kafka group offsets")
	timeout := fs.Duration("timeout", 15*time.Minute, "give up after this long")
	out := fs.String("out", "", "write the JSON report here")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	k, err := bus.NewKafka(bus.KafkaOptions{Brokers: cfg.Kafka.Brokers, ClientID: "bulwark-lag"})
	if err != nil {
		return err
	}
	defer k.Close()
	measure := func(ctx context.Context) (int64, error) {
		lag, _, err := k.GroupLag(ctx, *group, *topic)
		return lag, err
	}
	if *durable {
		pool, err := pgxpool.New(ctx, cfg.Postgres.DSN)
		if err != nil {
			return err
		}
		defer pool.Close()
		// Kafka group offsets are informational and can trail the real
		// checkpoint after a takeover; the durable lag is log end minus
		// what the engine has committed to Postgres.
		measure = func(ctx context.Context) (int64, error) {
			ends, err := k.EndOffsets(ctx, *topic)
			if err != nil {
				return 0, err
			}
			ck := map[int32]int64{}
			rows, err := pool.Query(ctx, `SELECT partition, "offset" FROM checkpoints WHERE consumer = $1`, *group)
			if err != nil {
				return 0, err
			}
			for rows.Next() {
				var p int32
				var off int64
				if err := rows.Scan(&p, &off); err != nil {
					rows.Close()
					return 0, err
				}
				ck[p] = off
			}
			rows.Close()
			var lag int64
			for p, end := range ends {
				next := int64(0)
				if off, ok := ck[p]; ok {
					next = off + 1
				}
				lag += max(0, end-next)
			}
			return lag, rows.Err()
		}
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	type sample struct {
		T   float64 `json:"t_s"`
		Lag int64   `json:"lag"`
	}
	var samples []sample
	start := time.Now()
	var first, peak int64 = -1, 0
	var peakAt time.Time
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		lag, err := measure(ctx)
		if err != nil {
			return err
		}
		now := time.Now()
		if first < 0 {
			first = lag
		}
		if lag > peak {
			peak, peakAt = lag, now
		}
		samples = append(samples, sample{T: now.Sub(start).Seconds(), Lag: lag})
		fmt.Fprintf(os.Stderr, "[%6.1fs] lag %d\n", now.Sub(start).Seconds(), lag)
		if *untilZero && lag == 0 && peak > 0 {
			secs := now.Sub(peakAt).Seconds()
			rate := float64(peak) / secs
			fmt.Fprintf(os.Stderr, "drained %d records in %.1fs: %.0f records/s\n", peak, secs, rate)
			return writeJSON(*out, map[string]any{
				"group": *group, "topic": *topic, "durable": *durable, "backlog": peak, "seconds": secs,
				"records_per_sec": rate, "samples": samples,
			})
		}
		select {
		case <-ctx.Done():
			return writeJSON(*out, map[string]any{"group": *group, "timeout": true, "samples": samples})
		case <-t.C:
		}
	}
}
