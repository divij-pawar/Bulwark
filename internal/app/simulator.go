package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"golang.org/x/sync/errgroup"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/observability"
	"github.com/bulwark-rms/bulwark/internal/sim"
)

var (
	simOrders = promauto.NewCounter(prometheus.CounterOpts{
		Name: "bulwark_sim_orders_total", Help: "Accepted orders received by the venue simulator.",
	})
	simEvents = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_sim_events_total", Help: "Venue events emitted.",
	}, []string{"type"})
	simResting = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_sim_resting_orders", Help: "Resting limit orders per matcher.",
	}, []string{"member"})
)

// RunSimulator runs the price process and the matching engine.
func RunSimulator(ctx context.Context, rt *Runtime) error {
	sc := rt.Cfg.Simulator
	marks := market.NewMarks(rt.Reg.Len())
	prices := sim.NewPrices(rt.Reg, marks, sc.Seed)
	eg, ctx := errgroup.WithContext(ctx)

	publishTicks := func() {
		seq := prices.Seq()
		for _, in := range rt.Reg.All() {
			payload := events.Marshal(&pb.Tick{Symbol: in.Symbol, Price: int64(marks.Get(in.ID)), Seq: seq}, events.Meta{})
			rt.Bus.Produce(ctx, bus.Keyed(bus.TopicTicks, in.Symbol, payload), nil)
		}
	}

	mux := observability.NewMux(rt.Ready)
	mux.HandleFunc("POST /v1/shock", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Underlying string  `json:"underlying"`
			Pct        float64 `json:"pct"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !prices.Shock(req.Underlying, req.Pct) {
			http.Error(w, "unknown underlying", http.StatusNotFound)
			return
		}
		publishTicks()
		rt.Log.Warn("price shock", "underlying", req.Underlying, "pct", req.Pct)
		_ = json.NewEncoder(w).Encode(prices.Levels())
	})
	mux.HandleFunc("GET /v1/prices", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(prices.Levels())
	})
	eg.Go(func() error { return observability.Serve(ctx, rt.Log, sc.HTTPAddr, mux) })

	eg.Go(func() error {
		t := time.NewTicker(sc.TickInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-t.C:
				prices.Step(sc.TickInterval)
				publishTicks()
			}
		}
	})

	for i := range max(1, sc.Workers) {
		member := fmt.Sprintf("%s-%d", rt.Cfg.Instance, i)
		h := &simMember{rt: rt, member: member}
		h.m = sim.NewMatcher(rt.Reg, marks, sc.OrderTTL, sc.FeeBps, sc.SlippageBps, sc.Seed+uint64(i)+1,
			func(key string, env *pb.Envelope) {
				simEvents.WithLabelValues(env.Type).Inc()
				rt.Bus.Produce(ctx, bus.Keyed(bus.TopicAccountEvents, key, events.Encode(env)), nil)
			})
		eg.Go(func() error {
			return rt.Bus.JoinGroup(ctx, bus.GroupOptions{
				Group: "bulwark-simulator", Topic: bus.TopicOrders, Member: member,
				PollInterval: 50 * time.Millisecond,
			}, h)
		})
	}
	rt.Ready.Set(true)
	return eg.Wait()
}

type simMember struct {
	rt     *Runtime
	member string
	m      *sim.Matcher
	env    pb.Envelope
}

func (s *simMember) Assigned(context.Context, string, []int32) (map[int32]int64, error) {
	return nil, nil // resume from committed offsets
}

func (s *simMember) Revoked(_ context.Context, _ string, ps []int32) {
	if n := s.m.DropAll(); n > 0 {
		s.rt.Log.Info("dropped resting orders on rebalance", "count", n, "partitions", ps)
	}
}

func (s *simMember) Handle(_ context.Context, recs []bus.Record) error {
	for i := range recs {
		if err := events.DecodeInto(recs[i].Value, &s.env); err != nil {
			s.rt.Log.Warn("undecodable order", "err", err, "offset", recs[i].Offset)
			continue
		}
		simOrders.Inc()
		// The matcher retains the order, so hand it a private copy.
		s.m.OnOrder(events.Clone(&s.env))
	}
	return nil
}

func (s *simMember) Tick(context.Context) {
	s.m.Sweep()
	simResting.WithLabelValues(s.member).Set(float64(s.m.Resting()))
}
