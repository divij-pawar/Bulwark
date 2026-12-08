package sim

import (
	"math/rand/v2"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ids"
	"github.com/bulwark-rms/bulwark/internal/market"
)

// Emit receives venue events in the order they must be written. key is the
// account ID, so every event for an account lands on one partition.
type Emit func(key string, payload *pb.Envelope)

// Matcher is a deliberately simple venue: marketable orders fill
// immediately (in one to three partial fills, with slippage), resting limit
// orders fill when the mark crosses them, and anything unfilled expires
// after a TTL. It is not safe for concurrent use; each consumer-group
// member owns one Matcher for the accounts on its partitions.
type Matcher struct {
	reg      *domain.Registry
	marks    *market.Marks
	rng      *rand.Rand
	fillIDs  *ids.Gen
	ttl      time.Duration
	feeBps   int32
	slipBps  int32
	resting  map[string]*resting
	seen     map[string]bool // recent order IDs: liquidation orders are at-least-once
	seenRing []string
	seenPos  int
	emit     Emit
	nowNanos func() int64
}

type resting struct {
	o       *pb.Order
	inst    *domain.Instrument
	filled  domain.Fixed
	expires int64
	corr    string
	cause   string
}

// NewMatcher creates a matcher.
func NewMatcher(reg *domain.Registry, marks *market.Marks, ttl time.Duration, feeBps, slipBps int32, seed uint64, emit Emit) *Matcher {
	return &Matcher{
		reg: reg, marks: marks, rng: rand.New(rand.NewPCG(seed, seed+1)),
		fillIDs: ids.New("fil"), ttl: ttl, feeBps: feeBps, slipBps: slipBps,
		resting: map[string]*resting{}, emit: emit,
		seen: map[string]bool{}, seenRing: make([]string, 200_000),
		nowNanos: func() int64 { return time.Now().UnixNano() },
	}
}

// Resting returns the number of resting orders.
func (m *Matcher) Resting() int { return len(m.resting) }

// OnOrder handles an accepted order.
func (m *Matcher) OnOrder(env *pb.Envelope) {
	o := env.GetOrderAccepted().GetOrder()
	if o == nil {
		return
	}
	inst := m.reg.Lookup(o.Symbol)
	if inst == nil {
		return
	}
	if m.seen[o.OrderId] {
		return // redelivered; already executed
	}
	if old := m.seenRing[m.seenPos]; old != "" {
		delete(m.seen, old)
	}
	m.seenRing[m.seenPos] = o.OrderId
	m.seen[o.OrderId] = true
	m.seenPos = (m.seenPos + 1) % len(m.seenRing)
	r := &resting{o: o, inst: inst, expires: m.nowNanos() + int64(m.ttl), corr: env.CorrelationId, cause: env.EventId}
	if r.corr == "" {
		r.corr = o.OrderId
	}
	if !m.tryFill(r) {
		m.resting[o.OrderId] = r
	}
}

// Sweep fills resting orders the market has crossed and expires stale ones.
func (m *Matcher) Sweep() {
	now := m.nowNanos()
	for id, r := range m.resting {
		if m.tryFill(r) {
			delete(m.resting, id)
			continue
		}
		if r.expires < now {
			m.close(r, pb.CloseReason_CLOSE_REASON_EXPIRED)
			delete(m.resting, id)
		}
	}
}

// tryFill fills r completely if it is marketable and reports whether it did.
func (m *Matcher) tryFill(r *resting) bool {
	mark := m.marks.Get(r.inst.ID)
	if mark == 0 {
		return false
	}
	side := events.SideFromPB(r.o.Side)
	limit := domain.Fixed(r.o.Price)
	if r.o.Type == pb.OrderType_ORDER_TYPE_LIMIT {
		if (side == domain.Buy && limit < mark) || (side == domain.Sell && limit > mark) {
			return false
		}
	}
	remaining := domain.Fixed(r.o.Qty) - r.filled
	parts := 1 + m.rng.IntN(3)
	for i := range parts {
		qty := remaining / domain.Fixed(parts-i)
		if i == parts-1 {
			qty = remaining
		}
		if qty <= 0 {
			continue
		}
		// Slippage moves the price against the taker, capped by the limit.
		slip := domain.MulBps(mark, int32(m.rng.Int32N(m.slipBps+1)))
		px := mark + slip*domain.Fixed(side)
		if r.o.Type == pb.OrderType_ORDER_TYPE_LIMIT {
			if side == domain.Buy {
				px = min(px, limit)
			} else {
				px = max(px, limit)
			}
		}
		fee := domain.MulBps(domain.Mul(qty, px), m.feeBps)
		m.emit(r.o.AccountId, events.New(&pb.Fill{
			FillId: m.fillIDs.Next(), OrderId: r.o.OrderId, AccountId: r.o.AccountId,
			Symbol: r.o.Symbol, Side: r.o.Side, Qty: int64(qty), Price: int64(px), Fee: int64(fee),
			Liquidation: r.o.Source == pb.OrderSource_ORDER_SOURCE_LIQUIDATION,
			ExecTsNs:    m.nowNanos(),
		}, events.Meta{CorrelationID: r.corr, CausationID: r.cause}))
		r.filled += qty
		remaining -= qty
	}
	m.close(r, pb.CloseReason_CLOSE_REASON_FILLED)
	return true
}

func (m *Matcher) close(r *resting, reason pb.CloseReason) {
	m.emit(r.o.AccountId, events.New(&pb.OrderClosed{
		OrderId: r.o.OrderId, AccountId: r.o.AccountId, Symbol: r.o.Symbol, Side: r.o.Side,
		FilledQty: int64(r.filled), LeavesQty: r.o.Qty - int64(r.filled), Reason: reason,
	}, events.Meta{CorrelationID: r.corr, CausationID: r.cause}))
}

// DropPartitionOrders forgets resting orders of accounts on revoked
// partitions; the new owner will not know them, and the gateway's
// reservation TTL releases their exposure.
func (m *Matcher) DropAll() int {
	n := len(m.resting)
	clear(m.resting)
	return n
}
