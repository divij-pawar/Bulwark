// Package app wires configuration, infrastructure and domain packages into
// runnable services. Each Run* function blocks until its context is done.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/observability"
)

// Runtime is the shared plumbing handed to every service.
type Runtime struct {
	Cfg    config.Config
	Log    *slog.Logger
	Bus    bus.Bus
	Reg    *domain.Registry
	Limits domain.Limits
	Ready  *observability.Readiness
	// Embedded is true in single-process demo mode.
	Embedded bool
	closers  []func(context.Context) error
}

// NewRuntime builds a runtime. If b is nil a Kafka bus is created from cfg.
func NewRuntime(ctx context.Context, cfg config.Config, service string, b bus.Bus) (*Runtime, error) {
	log := observability.NewLogger(cfg.LogLevel, service, cfg.Instance)
	reg, err := cfg.Registry()
	if err != nil {
		return nil, err
	}
	limits, err := cfg.DefaultLimits()
	if err != nil {
		return nil, err
	}
	rt := &Runtime{Cfg: cfg, Log: log, Reg: reg, Limits: limits, Ready: &observability.Readiness{}, Bus: b, Embedded: b != nil}
	if b == nil {
		kb, err := bus.NewKafka(bus.KafkaOptions{
			Brokers: cfg.Kafka.Brokers, ClientID: "bulwark-" + service + "-" + cfg.Instance,
			ReplicationFactor: cfg.Kafka.ReplicationFactor, Linger: cfg.Kafka.Linger,
		})
		if err != nil {
			return nil, fmt.Errorf("kafka: %w", err)
		}
		rt.Bus = kb
		rt.closers = append(rt.closers, func(ctx context.Context) error {
			err := kb.Flush(ctx)
			kb.Close()
			return err
		})
		if err := ensureTopics(ctx, rt); err != nil {
			return nil, err
		}
		shutdown, err := observability.InitTracing(ctx, cfg.Tracing.Endpoint, cfg.Tracing.SampleRatio, service, cfg.Instance)
		if err != nil {
			return nil, fmt.Errorf("tracing: %w", err)
		}
		rt.closers = append(rt.closers, shutdown)
	}
	return rt, nil
}

// ensureTopics retries while brokers start up (common under docker compose).
// It returns only once every topic is readable: right after creation, a broker
// can still answer UNKNOWN_TOPIC_OR_PARTITION until leadership propagates.
func ensureTopics(ctx context.Context, rt *Runtime) error {
	specs := bus.Topics(rt.Cfg.Kafka.Partitions)
	var err error
	for attempt := range 30 {
		if err = rt.Bus.EnsureTopics(ctx, specs); err == nil {
			if err = topicsReadable(ctx, rt.Bus, specs); err == nil {
				return nil
			}
		}
		rt.Log.Warn("waiting for kafka", "attempt", attempt+1, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return fmt.Errorf("ensure topics: %w", err)
}

func topicsReadable(ctx context.Context, b bus.Bus, specs []bus.TopicSpec) error {
	for _, s := range specs {
		ends, err := b.EndOffsets(ctx, s.Name)
		if err != nil {
			return fmt.Errorf("topic %s: %w", s.Name, err)
		}
		if int32(len(ends)) < s.Partitions {
			return fmt.Errorf("topic %s: %d of %d partitions visible", s.Name, len(ends), s.Partitions)
		}
	}
	return nil
}

// Close runs registered closers in reverse order.
func (rt *Runtime) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := len(rt.closers) - 1; i >= 0; i-- {
		if err := rt.closers[i](ctx); err != nil && !errors.Is(err, context.Canceled) {
			rt.Log.Warn("shutdown", "err", err)
		}
	}
}

// OnClose registers a shutdown hook.
func (rt *Runtime) OnClose(fn func(context.Context) error) { rt.closers = append(rt.closers, fn) }

func domainFixed(v int64) domain.Fixed { return domain.Fixed(v) }
