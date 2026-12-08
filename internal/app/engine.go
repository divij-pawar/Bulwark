package app

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/observability"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// EngineGroup is the consumer group (and checkpoint namespace) of the engine.
const EngineGroup = "bulwark-engine"

// RunEngine runs the post-trade engine workers.
func RunEngine(ctx context.Context, rt *Runtime, st store.Store, sink posttrade.SnapshotSink) error {
	ec := rt.Cfg.Engine
	marks := market.NewMarks(rt.Reg.Len())
	for _, in := range rt.Reg.All() {
		marks.Set(in.ID, in.RefPrice) // until live ticks arrive
	}
	control := posttrade.NewControlView(rt.Limits)
	varModel := posttrade.NewVaRModel(rt.Reg, 0.8, 0.999)
	eng := posttrade.New(posttrade.Options{
		Registry: rt.Reg, Bus: rt.Bus, Store: st, Sink: sink, Control: control,
		Marks: marks, VaR: varModel, Log: rt.Log, Consumer: EngineGroup,
		CommitInterval: ec.CommitInterval, SnapshotInterval: ec.SnapshotInterval,
		SagaStepTimeout: ec.Saga.StepTimeout, SagaMaxAttempts: ec.Saga.MaxAttempts,
		TargetMaintRatio: ec.Saga.TargetMaintRatio,
	})

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error { return observability.Serve(ctx, rt.Log, ec.HTTPAddr, observability.NewMux(rt.Ready)) })

	ctrlCatch, err := bus.NewCatchUp(ctx, rt.Bus, bus.TopicControl)
	if err != nil {
		return err
	}
	eg.Go(func() error {
		return rt.Bus.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicControl}, Start: bus.Earliest},
			func(_ context.Context, recs []bus.Record) error {
				for i := range recs {
					if env, err := events.Decode(recs[i].Value); err == nil {
						control.Apply(env)
					}
					ctrlCatch.Observe(&recs[i])
				}
				return nil
			})
	})
	eg.Go(func() error {
		var env pb.Envelope
		return rt.Bus.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicTicks}, Start: bus.Latest},
			func(_ context.Context, recs []bus.Record) error {
				for i := range recs {
					if events.DecodeInto(recs[i].Value, &env) != nil {
						continue
					}
					if t := env.GetTick(); t != nil {
						if in := rt.Reg.Lookup(t.Symbol); in != nil {
							marks.Set(in.ID, domainFixed(t.Price))
						}
					}
				}
				return nil
			})
	})
	eg.Go(func() error {
		t := time.NewTicker(ec.VaRInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case now := <-t.C:
				varModel.Sample(marks, now)
			}
		}
	})

	eg.Go(func() error {
		select {
		case <-ctx.Done():
			return nil
		case <-ctrlCatch.Done():
		}
		mg, mctx := errgroup.WithContext(ctx)
		for i := range max(1, ec.Workers) {
			member := fmt.Sprintf("%s-%d", rt.Cfg.Instance, i)
			mg.Go(func() error {
				return rt.Bus.JoinGroup(mctx, bus.GroupOptions{
					Group: EngineGroup, Topic: bus.TopicAccountEvents, Member: member,
					PollInterval: 50 * time.Millisecond, MaxBatch: 20_000,
				}, eng.NewWorker(member))
			})
		}
		rt.Ready.Set(true)
		rt.Log.Info("engine workers started", "workers", max(1, ec.Workers))
		return mg.Wait()
	})
	return eg.Wait()
}
