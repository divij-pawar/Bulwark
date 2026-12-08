package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/observability"
	"github.com/bulwark-rms/bulwark/internal/pretrade"
)

// NewGateway builds a gateway from runtime configuration.
func NewGateway(rt *Runtime, limiterSrc pretrade.TokenSource) *pretrade.Gateway {
	gc := rt.Cfg.Gateway
	var lim *pretrade.LeasedLimiter
	if gc.GlobalRateLimit.Enabled && limiterSrc != nil {
		lim = pretrade.NewLeasedLimiter(limiterSrc, 64, 100*time.Millisecond, false)
	}
	peers := gc.Peers
	if len(peers) == 0 {
		peers = []string{gc.Self}
	}
	return pretrade.New(pretrade.Options{
		Registry: rt.Reg, Marks: market.NewMarks(rt.Reg.Len()), Bus: rt.Bus,
		Ownership:     pretrade.NewOwnership(gc.Self, peers),
		DefaultLimits: rt.Limits, Shards: gc.Shards, ReservationTTL: gc.ReservationTTL,
		DedupeWindow: gc.DedupeWindow, GlobalLimiter: lim, Log: rt.Log,
	})
}

// RunGateway bootstraps gateway state from the log, then serves gRPC.
func RunGateway(ctx context.Context, rt *Runtime, g *pretrade.Gateway) error {
	gc := rt.Cfg.Gateway
	g.Start(ctx)
	eg, ctx := errgroup.WithContext(ctx)
	mux := observability.NewMux(rt.Ready)
	mux.HandleFunc("GET /debug/accounts/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, ok := g.View(r.PathValue("id"))
		if !ok {
			http.Error(w, "account not tracked by this replica", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	})
	eg.Go(func() error { return observability.Serve(ctx, rt.Log, gc.HTTPAddr, mux) })

	start := time.Now()
	acctCatch, err := bus.NewCatchUp(ctx, rt.Bus, bus.TopicAccountEvents)
	if err != nil {
		return err
	}
	ctrlCatch, err := bus.NewCatchUp(ctx, rt.Bus, bus.TopicControl)
	if err != nil {
		return err
	}
	var replayed int64
	eg.Go(func() error {
		var env pb.Envelope
		return rt.Bus.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicAccountEvents}, Start: bus.Earliest},
			func(_ context.Context, recs []bus.Record) error {
				for i := range recs {
					if err := events.DecodeInto(recs[i].Value, &env); err == nil {
						g.ApplyAccountEvent(&recs[i], &env)
					}
					acctCatch.Observe(&recs[i])
				}
				replayed += int64(len(recs))
				return nil
			})
	})
	eg.Go(func() error {
		return rt.Bus.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicControl}, Start: bus.Earliest},
			func(_ context.Context, recs []bus.Record) error {
				for i := range recs {
					if env, err := events.Decode(recs[i].Value); err == nil {
						g.ApplyControl(env)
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
					if err := events.DecodeInto(recs[i].Value, &env); err == nil {
						g.ApplyTick(&env)
					}
				}
				return nil
			})
	})
	eg.Go(func() error {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case now := <-t.C:
				if n := g.ExpireReservations(now); n > 0 {
					rt.Log.Warn("released expired reservations", "count", n)
				}
			}
		}
	})

	eg.Go(func() error {
		for _, ch := range []<-chan struct{}{acctCatch.Done(), ctrlCatch.Done()} {
			select {
			case <-ctx.Done():
				return nil
			case <-ch:
			}
		}
		rt.Log.Info("state rebuilt from log", "records", replayed, "took", time.Since(start).Round(time.Millisecond))

		lis, err := net.Listen("tcp", gc.GRPCAddr)
		if err != nil {
			return fmt.Errorf("listen %s: %w", gc.GRPCAddr, err)
		}
		srv := grpc.NewServer(
			grpc.StatsHandler(otelgrpc.NewServerHandler()),
			grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second}),
			grpc.NumStreamWorkers(uint32(runtime.NumCPU())),
		)
		pb.RegisterRiskGatewayServiceServer(srv, pretrade.NewServer(g))
		go func() {
			<-ctx.Done()
			srv.GracefulStop()
			g.Stop()
		}()
		rt.Ready.Set(true)
		rt.Log.Info("grpc listening", "addr", gc.GRPCAddr)
		return srv.Serve(lis)
	})
	return eg.Wait()
}
