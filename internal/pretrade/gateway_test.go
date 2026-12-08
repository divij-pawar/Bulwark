package pretrade

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
)

var fx = domain.MustParse

func testRegistry(t testing.TB) *domain.Registry {
	reg, err := domain.NewRegistry([]domain.Instrument{
		{Symbol: "BTC-PERP", Kind: domain.Perp, InitialMarginRate: fx("0.05"), MaintMarginRate: fx("0.025")},
		{Symbol: "ETH-PERP", Kind: domain.Perp, InitialMarginRate: fx("0.05"), MaintMarginRate: fx("0.025")},
		{Symbol: "BTC-USD", Kind: domain.Spot, InitialMarginRate: fx("1"), MaintMarginRate: fx("1")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func testLimits() domain.Limits {
	return domain.Limits{
		MaxOrderQty: fx("100"), MaxOrderNotional: fx("1000000"),
		MaxPositionNotional: fx("2000000"), MaxGrossNotional: fx("3000000"), MaxNetNotional: fx("2500000"),
		OrdersPerSecond: 1000, OrderBurst: 1000, PriceBandBps: 500,
	}
}

type harness struct {
	g      *Gateway
	bus    *bus.Mem
	offset int64
}

func newHarness(t testing.TB) *harness {
	reg := testRegistry(t)
	marks := market.NewMarks(reg.Len())
	marks.Set(0, fx("50000"))
	marks.Set(1, fx("3000"))
	marks.Set(2, fx("50000"))
	b := bus.NewMem(4, 0)
	g := New(Options{
		Registry: reg, Marks: marks, Bus: b, Ownership: NewOwnership("self", nil),
		DefaultLimits: testLimits(), ReservationTTL: time.Minute, DedupeWindow: 64,
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	ctx, cancel := context.WithCancel(context.Background())
	g.Start(ctx)
	t.Cleanup(cancel)
	return &harness{g: g, bus: b}
}

func (h *harness) apply(payload any) {
	var env *pb.Envelope
	switch p := payload.(type) {
	case *pb.Deposit:
		env = events.New(p, events.Meta{})
	case *pb.Fill:
		env = events.New(p, events.Meta{})
	case *pb.OrderClosed:
		env = events.New(p, events.Meta{})
	case *pb.ControlEvent:
		h.g.ApplyControl(events.New(p, events.Meta{}))
		return
	}
	h.offset++
	h.g.ApplyAccountEvent(&bus.Record{Partition: 0, Offset: h.offset}, env)
}

func (h *harness) deposit(acct, amount string) {
	h.apply(&pb.Deposit{AccountId: acct, Amount: int64(fx(amount))})
}

var seq atomic.Int64

func order(acct, sym string, side pb.Side, qty, price string) *pb.Order {
	o := &pb.Order{
		ClientOrderId: fmt.Sprintf("c%d", seq.Add(1)), AccountId: acct, Symbol: sym,
		Side: side, Type: pb.OrderType_ORDER_TYPE_MARKET, Qty: int64(fx(qty)),
	}
	if price != "" {
		o.Type, o.Price = pb.OrderType_ORDER_TYPE_LIMIT, int64(fx(price))
	}
	return o
}

const (
	buy  = pb.Side_SIDE_BUY
	sell = pb.Side_SIDE_SELL
)

func expect(t *testing.T, d *pb.Decision, want pb.RejectReason) {
	t.Helper()
	if want == 0 && !d.Accepted {
		t.Fatalf("expected accept, got %s (%s)", d.Reason, d.Detail)
	}
	if want != 0 && (d.Accepted || d.Reason != want) {
		t.Fatalf("expected %s, got accepted=%v %s (%s)", want, d.Accepted, d.Reason, d.Detail)
	}
}

func TestRejectReasons(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		setup func(h *harness)
		o     *pb.Order
		want  pb.RejectReason
	}{
		{"accept", nil, order("a", "BTC-PERP", buy, "1", ""), 0},
		{"invalid qty", nil, order("a", "BTC-PERP", buy, "0", ""), pb.RejectReason_REJECT_REASON_INVALID_ORDER},
		{"unknown instrument", nil, order("a", "NOPE", buy, "1", ""), pb.RejectReason_REJECT_REASON_UNKNOWN_INSTRUMENT},
		{"global kill", func(h *harness) {
			h.apply(&pb.ControlEvent{Kind: &pb.ControlEvent_KillSwitch{KillSwitch: &pb.KillSwitch{Scope: pb.KillScope_KILL_SCOPE_GLOBAL, Enabled: true}}})
		}, order("a", "BTC-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_GLOBAL_KILL_SWITCH},
		{"symbol kill", func(h *harness) {
			h.apply(&pb.ControlEvent{Kind: &pb.ControlEvent_KillSwitch{KillSwitch: &pb.KillSwitch{Scope: pb.KillScope_KILL_SCOPE_SYMBOL, Symbol: "BTC-PERP", Enabled: true}}})
		}, order("a", "BTC-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_SYMBOL_KILL_SWITCH},
		{"account killed", func(h *harness) {
			h.apply(&pb.ControlEvent{Kind: &pb.ControlEvent_AccountMode{AccountMode: &pb.AccountModeChange{AccountId: "a", Mode: pb.AccountMode_ACCOUNT_MODE_KILLED}}})
		}, order("a", "BTC-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_ACCOUNT_KILLED},
		{"price band", nil, order("a", "BTC-PERP", buy, "1", "60000"), pb.RejectReason_REJECT_REASON_PRICE_BAND},
		{"max qty", nil, order("a", "BTC-PERP", buy, "101", ""), pb.RejectReason_REJECT_REASON_MAX_ORDER_QTY},
		{"max notional", nil, order("a", "BTC-PERP", buy, "21", ""), pb.RejectReason_REJECT_REASON_MAX_ORDER_NOTIONAL},
		{"spot short", nil, order("a", "BTC-USD", sell, "1", ""), pb.RejectReason_REJECT_REASON_SPOT_SHORT},
		{"insufficient margin", func(h *harness) {
			h.g.marks.Set(0, fx("50000"))
		}, order("poor", "BTC-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_INSUFFICIENT_MARGIN},
		{"reduce-only flag on opening order", nil, func() *pb.Order {
			o := order("a", "BTC-PERP", buy, "1", "")
			o.ReduceOnly = true
			return o
		}(), pb.RejectReason_REJECT_REASON_REDUCE_ONLY},
		{"no mark", func(h *harness) { h.g.marks.Set(1, 0) }, order("a", "ETH-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_NO_MARK_PRICE},
		{"not owner", func(h *harness) {
			h.g.own = NewOwnership("self", []string{"self", "other-1", "other-2", "other-3"})
		}, order("acct-owned-elsewhere-7", "BTC-PERP", buy, "1", ""), pb.RejectReason_REJECT_REASON_NOT_OWNER},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.deposit("a", "1000000")
			if c.setup != nil {
				c.setup(h)
			}
			if c.want == pb.RejectReason_REJECT_REASON_NOT_OWNER && h.g.own.Owns(c.o.AccountId) {
				t.Skip("account hashed to self; pick another id")
			}
			expect(t, h.g.Check(ctx, c.o), c.want)
		})
	}
}

func TestPositionAndExposureLimits(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "10000000")
	l := testLimits()
	l.MaxOrderQty = fx("1000")
	h.g.defaults.Store(&l)
	// 2M position limit at 50k = 40 BTC; max order notional 1M = 20 BTC.
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", buy, "20", "")), 0)
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", buy, "20", "")), 0)
	// The reservation of the two resting orders counts toward the limit.
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", buy, "1", "")), pb.RejectReason_REJECT_REASON_POSITION_LIMIT)
	// ETH adds gross: 2M BTC + 1M ETH = 3M is at the limit, a bit more breaches.
	expect(t, h.g.Check(ctx, order("a", "ETH-PERP", sell, "333", "")), 0)
	expect(t, h.g.Check(ctx, order("a", "ETH-PERP", sell, "2", "")), pb.RejectReason_REJECT_REASON_GROSS_EXPOSURE)
}

func TestNetExposure(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "10000000")
	h.g.defaults.Store(&domain.Limits{MaxNetNotional: fx("1500000"), MaxOrderNotional: fx("5000000")})
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", buy, "20", "")), 0) // 1M long
	expect(t, h.g.Check(ctx, order("a", "ETH-PERP", buy, "200", "")), pb.RejectReason_REJECT_REASON_NET_EXPOSURE)
	// Hedging the other way is fine: net long BTC offset by short ETH.
	expect(t, h.g.Check(ctx, order("a", "ETH-PERP", sell, "200", "")), 0)
}

func TestReservationLifecycle(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "1000000")
	d := h.g.Check(ctx, order("a", "BTC-PERP", buy, "2", ""))
	expect(t, d, 0)
	h.apply(&pb.Fill{FillId: "f1", OrderId: d.OrderId, AccountId: "a", Symbol: "BTC-PERP", Side: buy, Qty: int64(fx("1.5")), Price: int64(fx("50000"))})
	v, _ := h.g.View("a")
	if v.Positions["BTC-PERP"] != fx("1.5") || v.OpenBuy["BTC-PERP"] != fx("0.5") {
		t.Fatalf("after partial fill: pos %s, reserved %s", v.Positions["BTC-PERP"], v.OpenBuy["BTC-PERP"])
	}
	h.apply(&pb.OrderClosed{OrderId: d.OrderId, AccountId: "a", Symbol: "BTC-PERP", Side: buy, FilledQty: int64(fx("1.5")), LeavesQty: int64(fx("0.5"))})
	v, _ = h.g.View("a")
	if v.OpenBuy["BTC-PERP"] != 0 || v.Open != 0 {
		t.Fatalf("after close: reserved %s, open %d", v.OpenBuy["BTC-PERP"], v.Open)
	}
}

func TestReservationTTL(t *testing.T) {
	h := newHarness(t)
	h.deposit("a", "1000000")
	expect(t, h.g.Check(context.Background(), order("a", "BTC-PERP", buy, "1", "")), 0)
	if n := h.g.ExpireReservations(time.Now()); n != 0 {
		t.Fatalf("expired %d too early", n)
	}
	if n := h.g.ExpireReservations(time.Now().Add(2 * time.Minute)); n != 1 {
		t.Fatalf("expired %d, want 1", n)
	}
	if v, _ := h.g.View("a"); v.OpenBuy["BTC-PERP"] != 0 {
		t.Fatal("reservation not released")
	}
}

func TestReduceOnlyMode(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "1000000")
	h.apply(&pb.Fill{FillId: "f", AccountId: "a", Symbol: "BTC-PERP", Side: buy, Qty: int64(fx("2")), Price: int64(fx("50000"))})
	h.apply(&pb.ControlEvent{Kind: &pb.ControlEvent_AccountMode{AccountMode: &pb.AccountModeChange{AccountId: "a", Mode: pb.AccountMode_ACCOUNT_MODE_REDUCE_ONLY}}})
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", buy, "0.1", "")), pb.RejectReason_REJECT_REASON_REDUCE_ONLY)
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", sell, "3", "")), pb.RejectReason_REJECT_REASON_REDUCE_ONLY) // would flip
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", sell, "1", "")), 0)
	// The first reducing order is reserved, so 1.5 more would over-reduce.
	expect(t, h.g.Check(ctx, order("a", "BTC-PERP", sell, "1.5", "")), pb.RejectReason_REJECT_REASON_REDUCE_ONLY)
}

func TestRateLimit(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "100000000")
	h.g.defaults.Store(&domain.Limits{OrdersPerSecond: 10, OrderBurst: 5})
	accepted := 0
	for range 20 {
		if h.g.Check(ctx, order("a", "BTC-PERP", buy, "0.001", "")).Accepted {
			accepted++
		}
	}
	if accepted != 5 {
		t.Fatalf("accepted %d of a 20-order burst, want burst size 5", accepted)
	}
}

func TestDuplicateClientOrderID(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.deposit("a", "1000000")
	o := order("a", "BTC-PERP", buy, "1", "")
	first := h.g.Check(ctx, o)
	o2 := order("a", "BTC-PERP", buy, "1", "")
	o2.ClientOrderId = o.ClientOrderId
	second := h.g.Check(ctx, o2)
	if !second.Duplicate || second.OrderId != first.OrderId {
		t.Fatalf("retry not deduplicated: %+v", second)
	}
	if v, _ := h.g.View("a"); v.OpenBuy["BTC-PERP"] != fx("1") {
		t.Fatalf("duplicate double-reserved: %s", v.OpenBuy["BTC-PERP"])
	}
}

func TestOwnershipStableAndBalanced(t *testing.T) {
	peers := []string{"g-0", "g-1", "g-2", "g-3"}
	o := NewOwnership("g-0", peers)
	counts := map[string]int{}
	for i := range 40_000 {
		counts[o.Owner(fmt.Sprintf("acct-%d", i))]++
	}
	for _, p := range peers {
		if counts[p] < 9_000 || counts[p] > 11_000 {
			t.Fatalf("unbalanced: %v", counts)
		}
	}
	// Removing a replica only moves the accounts it owned.
	o3 := NewOwnership("g-0", peers[:3])
	for i := range 10_000 {
		a := fmt.Sprintf("acct-%d", i)
		if before := o.Owner(a); before != "g-3" && o3.Owner(a) != before {
			t.Fatalf("%s moved from %s to %s", a, before, o3.Owner(a))
		}
	}
}

func TestLeasedLimiterAccuracy(t *testing.T) {
	src := NewMemTokenSource(1000, 100)
	l := NewLeasedLimiter(src, 10, 50*time.Millisecond, false)
	ctx := context.Background()
	allowed := 0
	start := time.Now()
	for time.Since(start) < 500*time.Millisecond {
		if l.Allow(ctx) {
			allowed++
		}
	}
	// Theoretical: burst 100 + 1000/s * 0.5s = 600, plus at most one lease.
	if allowed < 550 || allowed > 620 {
		t.Fatalf("allowed %d, expected ~600", allowed)
	}
}

// nopBus discards produced records; Kafka produces asynchronously into a
// client-side buffer, so the hot path never waits on the broker either.
type nopBus struct{ bus.Bus }

func (nopBus) Produce(_ context.Context, _ bus.Message, done func(error)) {
	if done != nil {
		done(nil)
	}
}

// BenchmarkCheckOrder measures the full pre-trade decision: validation,
// ownership, kill switches, the nine-stage pipeline, reservation and
// encoding the OrderAccepted event. Each accepted order is then closed so
// state stays at a realistic steady size.
func BenchmarkCheckOrder(b *testing.B) {
	h := newHarness(b)
	h.g.pub.bus = nopBus{}
	const accounts = 10_000
	for i := range accounts {
		h.deposit(fmt.Sprintf("acct-%d", i), "100000000")
	}
	h.g.defaults.Store(&domain.Limits{
		MaxOrderQty: fx("100"), MaxOrderNotional: fx("1000000"), MaxPositionNotional: fx("1000000000"),
		MaxGrossNotional: fx("1000000000"), MaxNetNotional: fx("1000000000"), PriceBandBps: 500,
	})
	h.g.ttl = time.Hour
	ctx := context.Background()
	var worker atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(p *testing.PB) {
		// Each goroutine trades its own slice of accounts with its own
		// order objects (the gateway stamps IDs onto the request).
		w := int(worker.Add(1))
		orders := make([]*pb.Order, 512)
		for i := range orders {
			side := buy
			if i%2 == 1 {
				side = sell
			}
			orders[i] = order(fmt.Sprintf("acct-%d", (w*997+i*7)%accounts), "BTC-PERP", side, "0.01", "50000")
			orders[i].ClientOrderId = ""
		}
		i := 0
		for p.Next() {
			t := orders[i%len(orders)]
			// A fresh object per call, as gRPC unmarshalling would produce.
			o := &pb.Order{AccountId: t.AccountId, Symbol: t.Symbol, Side: t.Side, Type: t.Type, Qty: t.Qty, Price: t.Price}
			if d := h.g.Check(ctx, o); d.Accepted {
				h.g.closeOrder(o.AccountId, d.OrderId)
			}
			i++
		}
	})
}

func TestDedupeRingEvictsOldest(t *testing.T) {
	d := dedupeRing{size: 3}
	for i := range 5 {
		d.put(fmt.Sprint(i), &pb.Decision{OrderId: fmt.Sprint(i)})
	}
	if d.get("0") != nil || d.get("1") != nil {
		t.Fatal("oldest keys should be evicted")
	}
	for _, k := range []string{"2", "3", "4"} {
		if d.get(k) == nil {
			t.Fatalf("key %s missing", k)
		}
	}
	if len(d.seen) != 3 {
		t.Fatalf("map holds %d entries, want 3", len(d.seen))
	}
}
