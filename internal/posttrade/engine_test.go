package posttrade

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/store"
	"github.com/bulwark-rms/bulwark/internal/store/memstore"
)

var fx = domain.MustParse

type env struct {
	t      *testing.T
	reg    *domain.Registry
	bus    *bus.Mem
	store  *memstore.Store
	marks  *market.Marks
	ctl    *ControlView
	cancel []context.CancelFunc
	wg     sync.WaitGroup
}

func newEnv(t *testing.T) *env {
	reg, err := domain.NewRegistry([]domain.Instrument{
		{Symbol: "BTC-PERP", Underlying: "BTC", Kind: domain.Perp, InitialMarginRate: fx("0.1"), MaintMarginRate: fx("0.05"), LotSize: fx("0.001"), AnnualVol: 0.6},
		{Symbol: "ETH-PERP", Underlying: "ETH", Kind: domain.Perp, InitialMarginRate: fx("0.1"), MaintMarginRate: fx("0.05"), LotSize: fx("0.01"), AnnualVol: 0.7},
	})
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, reg: reg, bus: bus.NewMem(4, 0), store: memstore.New(reg), marks: market.NewMarks(2),
		ctl: NewControlView(domain.Limits{})}
	e.marks.Set(0, fx("50000"))
	e.marks.Set(1, fx("3000"))
	t.Cleanup(e.stop)
	return e
}

func (e *env) engine() *Engine {
	return New(Options{
		Registry: e.reg, Bus: e.bus, Store: e.store, Control: e.ctl, Marks: e.marks,
		VaR: NewVaRModel(e.reg, 0.8, 0.999), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		CommitInterval: 10 * time.Millisecond, SnapshotInterval: time.Second, MTMInterval: 10 * time.Millisecond,
		SagaStepTimeout: 300 * time.Millisecond, SagaMaxAttempts: 3, TargetMaintRatio: 0.5,
	})
}

func (e *env) runWorker(eng *Engine, member string) context.CancelFunc {
	ctx, cancel := context.WithCancel(context.Background())
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		_ = e.bus.JoinGroup(ctx, bus.GroupOptions{Group: "engine", Topic: bus.TopicAccountEvents, Member: member, PollInterval: 5 * time.Millisecond}, eng.NewWorker(member))
	}()
	e.cancel = append(e.cancel, cancel)
	return cancel
}

// venue fills every accepted order at the mark, like a liquid exchange.
func (e *env) venue(fill bool) {
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = append(e.cancel, cancel)
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		n := 0
		_ = e.bus.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicOrders}, Start: bus.Earliest}, func(ctx context.Context, recs []bus.Record) error {
			for _, r := range recs {
				env, err := events.Decode(r.Value)
				if err != nil || !fill {
					continue
				}
				o := env.GetOrderAccepted().GetOrder()
				inst := e.reg.Lookup(o.Symbol)
				n++
				e.produce(&pb.Fill{FillId: fmt.Sprintf("vf-%d", n), OrderId: o.OrderId, AccountId: o.AccountId, Symbol: o.Symbol,
					Side: o.Side, Qty: o.Qty, Price: int64(e.marks.Get(inst.ID)), ExecTsNs: time.Now().UnixNano()})
				e.produce(&pb.OrderClosed{OrderId: o.OrderId, AccountId: o.AccountId, Symbol: o.Symbol, Side: o.Side, FilledQty: o.Qty})
			}
			return nil
		})
	}()
}

func (e *env) stop() {
	for _, c := range e.cancel {
		c()
	}
	e.wg.Wait()
}

func (e *env) produce(payload any) {
	var key string
	var env *pb.Envelope
	switch p := payload.(type) {
	case *pb.Fill:
		key, env = p.AccountId, events.New(p, events.Meta{})
	case *pb.Deposit:
		key, env = p.AccountId, events.New(p, events.Meta{})
	case *pb.OrderClosed:
		key, env = p.AccountId, events.New(p, events.Meta{})
	}
	if err := e.bus.ProduceSync(context.Background(), bus.Keyed(bus.TopicAccountEvents, key, events.Encode(env))); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) fill(id, acct, sym string, side pb.Side, qty, px string) {
	e.produce(&pb.Fill{FillId: id, OrderId: "o-" + id, AccountId: acct, Symbol: sym, Side: side,
		Qty: int64(fx(qty)), Price: int64(fx(px)), Fee: int64(fx("1")), ExecTsNs: time.Now().UnixNano()})
}

func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !fn() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *env) account(id string) store.AccountRow {
	a, _ := e.store.Account(context.Background(), id)
	return a
}

func pos(a store.AccountRow, sym string) domain.Fixed {
	for _, p := range a.Positions {
		if p.Symbol == sym {
			return p.Qty
		}
	}
	return 0
}

func TestEnginePersistsPositions(t *testing.T) {
	e := newEnv(t)
	e.runWorker(e.engine(), "w1")
	e.produce(&pb.Deposit{AccountId: "a", Amount: int64(fx("100000"))})
	e.fill("f1", "a", "BTC-PERP", pb.Side_SIDE_BUY, "1", "50000")
	e.fill("f2", "a", "BTC-PERP", pb.Side_SIDE_SELL, "0.4", "51000")
	eventually(t, "position persisted", func() bool { return pos(e.account("a"), "BTC-PERP") == fx("0.6") })
	a := e.account("a")
	// 100000 + realized 0.4*1000 - fees 2
	if a.Balance != fx("100398") {
		t.Fatalf("balance %s", a.Balance)
	}
	fills, _ := e.store.Fills(context.Background(), "a", 10)
	if len(fills) != 2 {
		t.Fatalf("persisted %d fills", len(fills))
	}
}

// A worker that stops mid-stream and a new worker that resumes from the
// committed checkpoint must never double-apply or skip a fill.
func TestEngineResumeIsExactlyOnce(t *testing.T) {
	e := newEnv(t)
	eng := e.engine()
	stop := e.runWorker(eng, "w1")
	e.produce(&pb.Deposit{AccountId: "a", Amount: int64(fx("10000000"))})
	for i := range 500 {
		e.fill(fmt.Sprintf("f%d", i), "a", "ETH-PERP", pb.Side_SIDE_BUY, "0.01", "3000")
		if i == 250 {
			stop()
			e.runWorker(eng, "w2")
		}
	}
	eventually(t, "all fills applied once", func() bool { return pos(e.account("a"), "ETH-PERP") == fx("5") })
	time.Sleep(50 * time.Millisecond)
	if p := pos(e.account("a"), "ETH-PERP"); p != fx("5") {
		t.Fatalf("position drifted to %s", p)
	}
}

func TestDeadLetterPoisonRecord(t *testing.T) {
	e := newEnv(t)
	e.runWorker(e.engine(), "w1")
	e.fill("bad", "a", "NOT-LISTED", pb.Side_SIDE_BUY, "1", "1")
	_ = e.bus.ProduceSync(context.Background(), bus.Keyed(bus.TopicAccountEvents, "a", []byte("garbage")))
	e.fill("good", "a", "BTC-PERP", pb.Side_SIDE_BUY, "1", "50000")
	eventually(t, "good record applied after poison", func() bool { return pos(e.account("a"), "BTC-PERP") == fx("1") })
	dlq, _ := e.store.DLQ(context.Background(), 10)
	if len(dlq) != 2 {
		t.Fatalf("dlq has %d entries, want 2", len(dlq))
	}
}

func controlModes(t *testing.T, b *bus.Mem) []pb.AccountMode {
	var modes []pb.AccountMode
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = b.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{bus.TopicControl}, Start: bus.Earliest}, func(_ context.Context, recs []bus.Record) error {
		for _, r := range recs {
			if env, err := events.Decode(r.Value); err == nil {
				if am := env.GetControl().GetAccountMode(); am != nil {
					modes = append(modes, am.Mode)
				}
			}
		}
		return nil
	})
	return modes
}

func TestAutoDeleverageSagaResolves(t *testing.T) {
	e := newEnv(t)
	e.venue(true)
	e.runWorker(e.engine(), "w1")
	// 10k equity, 2 BTC long = 100k notional: 10x leverage, maintenance 5k.
	e.produce(&pb.Deposit{AccountId: "lev", Amount: int64(fx("10000"))})
	e.fill("f1", "lev", "BTC-PERP", pb.Side_SIDE_BUY, "2", "50000")
	eventually(t, "position", func() bool { return pos(e.account("lev"), "BTC-PERP") == fx("2") })
	// At 47000: equity = 9999 - 6000 = 3999 < maintenance 4700, a margin call.
	e.marks.Set(0, fx("47000"))
	eventually(t, "saga resolved", func() bool {
		sagas, _ := e.store.Sagas(context.Background(), "lev", 1)
		return len(sagas) == 1 && sagas[0].State == "resolved"
	})
	a := e.account("lev")
	if p := pos(a, "BTC-PERP"); p <= 0 || p >= fx("2") {
		t.Fatalf("expected a partial deleverage, position is %s", p)
	}
	modes := controlModes(t, e.bus)
	if len(modes) < 2 || modes[0] != pb.AccountMode_ACCOUNT_MODE_REDUCE_ONLY || modes[len(modes)-1] != pb.AccountMode_ACCOUNT_MODE_ACTIVE {
		t.Fatalf("mode transitions %v", modes)
	}
	breaches, _ := e.store.Breaches(context.Background(), "lev", false, 10)
	if len(breaches) == 0 || breaches[0].Type != "margin_call" {
		t.Fatalf("expected a margin_call breach, got %+v", breaches)
	}
}

func TestAutoDeleverageSagaEscalatesOnTimeout(t *testing.T) {
	e := newEnv(t)
	e.venue(false) // the venue never fills
	e.runWorker(e.engine(), "w1")
	e.produce(&pb.Deposit{AccountId: "lev", Amount: int64(fx("10000"))})
	e.fill("f1", "lev", "BTC-PERP", pb.Side_SIDE_BUY, "2", "50000")
	eventually(t, "position", func() bool { return pos(e.account("lev"), "BTC-PERP") == fx("2") })
	e.marks.Set(0, fx("47000"))
	eventually(t, "saga escalated", func() bool {
		sagas, _ := e.store.Sagas(context.Background(), "lev", 1)
		return len(sagas) == 1 && sagas[0].State == "escalated"
	})
	modes := controlModes(t, e.bus)
	if modes[len(modes)-1] != pb.AccountMode_ACCOUNT_MODE_KILLED {
		t.Fatalf("expected kill switch, modes %v", modes)
	}
}

func TestVaRPrior(t *testing.T) {
	reg, _ := domain.NewRegistry([]domain.Instrument{
		{Symbol: "A", Underlying: "A", Kind: domain.Perp, InitialMarginRate: fx("0.1"), MaintMarginRate: fx("0.05"), AnnualVol: 0.73},
		{Symbol: "A-SPOT", Underlying: "A", Kind: domain.Spot, InitialMarginRate: fx("1"), MaintMarginRate: fx("1"), AnnualVol: 0.73},
	})
	m := NewVaRModel(reg, 0.8, 0.999)
	// 73% annual vol ~ 3.82% daily; 1M long => 99% VaR ~ 2.326 * 38.2k
	_, v99 := m.VaR([]float64{1_000_000, 0})
	if v99 < 88_000 || v99 > 90_000 {
		t.Fatalf("v99 = %.0f", v99)
	}
	// Perfectly hedged across perp and spot of one underlying: ~zero VaR.
	if _, h := m.VaR([]float64{1_000_000, -1_000_000}); h > 1 {
		t.Fatalf("hedged v99 = %.2f", h)
	}
}
