package sim

import (
	"testing"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/market"
)

func setup(t *testing.T) (*Matcher, *market.Marks, *[]*pb.Envelope) {
	reg, err := domain.NewRegistry([]domain.Instrument{{
		Symbol: "BTC-PERP", Kind: domain.Perp, InitialMarginRate: domain.MustParse("0.05"),
		MaintMarginRate: domain.MustParse("0.025"), TickSize: domain.MustParse("0.1"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	marks := market.NewMarks(1)
	marks.Set(0, domain.MustParse("50000"))
	var out []*pb.Envelope
	m := NewMatcher(reg, marks, time.Second, 5, 2, 1, func(_ string, e *pb.Envelope) { out = append(out, e) })
	return m, marks, &out
}

func accepted(id string, side pb.Side, qty, price string) *pb.Envelope {
	o := &pb.Order{OrderId: id, AccountId: "a", Symbol: "BTC-PERP", Side: side, Type: pb.OrderType_ORDER_TYPE_MARKET, Qty: int64(domain.MustParse(qty))}
	if price != "" {
		o.Type, o.Price = pb.OrderType_ORDER_TYPE_LIMIT, int64(domain.MustParse(price))
	}
	return events.New(&pb.OrderAccepted{Order: o}, events.Meta{})
}

func filled(out []*pb.Envelope) (qty domain.Fixed, closed *pb.OrderClosed) {
	for _, e := range out {
		if f := e.GetFill(); f != nil {
			qty += domain.Fixed(f.Qty)
		}
		if c := e.GetOrderClosed(); c != nil {
			closed = c
		}
	}
	return
}

func TestMarketOrderFillsCompletelyThenCloses(t *testing.T) {
	m, _, out := setup(t)
	m.OnOrder(accepted("o1", pb.Side_SIDE_BUY, "1.23456789", ""))
	qty, closed := filled(*out)
	if qty != domain.MustParse("1.23456789") || closed == nil || closed.Reason != pb.CloseReason_CLOSE_REASON_FILLED || closed.LeavesQty != 0 {
		t.Fatalf("qty %s closed %+v", qty, closed)
	}
	if _, ok := (*out)[len(*out)-1].Payload.(*pb.Envelope_OrderClosed); !ok {
		t.Fatal("close must be the last event for the order")
	}
	for _, e := range *out {
		if f := e.GetFill(); f != nil && (f.Price < int64(domain.MustParse("50000")) || f.Price > int64(domain.MustParse("50010"))) {
			t.Fatalf("buy slippage out of range: %s", domain.Fixed(f.Price))
		}
	}
}

func TestLimitOrderRestsUntilCrossed(t *testing.T) {
	m, marks, out := setup(t)
	m.OnOrder(accepted("o1", pb.Side_SIDE_BUY, "1", "49000"))
	if len(*out) != 0 || m.Resting() != 1 {
		t.Fatal("non-marketable limit should rest")
	}
	marks.Set(0, domain.MustParse("48900"))
	m.Sweep()
	qty, closed := filled(*out)
	if qty != domain.MustParse("1") || closed == nil {
		t.Fatalf("expected fill after cross, got %s", qty)
	}
	for _, e := range *out {
		if f := e.GetFill(); f != nil && f.Price > int64(domain.MustParse("49000")) {
			t.Fatal("filled through the limit price")
		}
	}
}

func TestRestingOrderExpires(t *testing.T) {
	m, _, out := setup(t)
	now := time.Now().UnixNano()
	m.nowNanos = func() int64 { return now }
	m.OnOrder(accepted("o1", pb.Side_SIDE_SELL, "2", "60000"))
	now += int64(2 * time.Second)
	m.Sweep()
	_, closed := filled(*out)
	if closed == nil || closed.Reason != pb.CloseReason_CLOSE_REASON_EXPIRED || closed.LeavesQty != int64(domain.MustParse("2")) {
		t.Fatalf("expected expiry with full leaves, got %+v", closed)
	}
}
