// Package pretrade implements the synchronous pre-trade risk gateway.
//
// Every check runs against in-memory state: account balances and positions
// (event-sourced from account.events), open-order reservations, limits and
// kill switches (from the compacted risk.control topic) and mark prices
// (from marketdata.ticks). The hot path takes one shard mutex and never
// touches the network; accepted orders are published asynchronously.
package pretrade

import (
	"context"
	"hash/maphash"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ids"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/observability"
)

// Options configures a Gateway.
type Options struct {
	Registry       *domain.Registry
	Marks          *market.Marks
	Bus            bus.Bus
	Ownership      *Ownership
	DefaultLimits  domain.Limits
	Shards         int
	ReservationTTL time.Duration
	DedupeWindow   int
	GlobalLimiter  *LeasedLimiter // optional
	Pipeline       []Check        // defaults to DefaultPipeline()
	Log            *slog.Logger
}

type shard struct {
	mu       sync.Mutex
	accounts map[string]*acctState
	_        [40]byte // keep hot mutexes on separate cache lines
}

// Gateway is safe for concurrent use.
type Gateway struct {
	reg      *domain.Registry
	marks    *market.Marks
	bus      bus.Bus
	own      *Ownership
	shards   []shard
	seed     maphash.Seed
	pipeline []Check
	ttl      time.Duration
	dedupeN  int
	limiter  *LeasedLimiter
	log      *slog.Logger
	tracer   trace.Tracer

	defaults   atomic.Pointer[domain.Limits]
	globalKill atomic.Bool
	symbolKill []atomic.Bool
	orderIDs   *ids.Gen
	accounts   atomic.Int64
	pub        *publisher
}

// New creates a gateway.
func New(o Options) *Gateway {
	if o.Shards <= 0 {
		o.Shards = 256
	}
	if o.Pipeline == nil {
		o.Pipeline = DefaultPipeline()
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	g := &Gateway{
		reg: o.Registry, marks: o.Marks, bus: o.Bus, own: o.Ownership,
		shards: make([]shard, o.Shards), seed: maphash.MakeSeed(),
		pipeline: o.Pipeline, ttl: o.ReservationTTL, dedupeN: o.DedupeWindow,
		limiter: o.GlobalLimiter, log: o.Log, tracer: otel.Tracer("bulwark/pretrade"),
		symbolKill: make([]atomic.Bool, o.Registry.Len()),
		orderIDs:   ids.New("ord"),
	}
	for i := range g.shards {
		g.shards[i].accounts = make(map[string]*acctState)
	}
	g.pub = newPublisher(o.Bus, 8, 65536, g.onPublished)
	l := o.DefaultLimits
	g.defaults.Store(&l)
	return g
}

func (g *Gateway) shardIndex(account string) int {
	return int(maphash.String(g.seed, account) % uint64(len(g.shards)))
}

func (g *Gateway) shardFor(account string) *shard { return &g.shards[g.shardIndex(account)] }

// Start launches the background publisher. Stop must be called after no
// more Check calls can arrive.
func (g *Gateway) Start(ctx context.Context) { g.pub.run(ctx) }

// Stop flushes queued accepted orders to the bus.
func (g *Gateway) Stop() { g.pub.close() }

// stateLocked returns the account's state, creating it on first use.
func (g *Gateway) stateLocked(sh *shard, account string) *acctState {
	st := sh.accounts[account]
	if st == nil {
		st = newAcctState(account, g.reg.Len(), g.dedupeN)
		sh.accounts[account] = st
		accountsGauge.Set(float64(g.accounts.Add(1)))
	}
	return st
}

func reject(o *pb.Order, reason pb.RejectReason, detail string) *pb.Decision {
	return &pb.Decision{OrderId: o.OrderId, ClientOrderId: o.ClientOrderId, Reason: reason, Detail: detail}
}

// Check runs the pre-trade pipeline for one order. On acceptance the order's
// exposure is reserved and an OrderAccepted event is published.
func (g *Gateway) Check(ctx context.Context, o *pb.Order) *pb.Decision {
	start := time.Now()
	d := g.check(ctx, o, start)
	el := time.Since(start)
	d.LatencyNs = el.Nanoseconds()
	checkDuration.Observe(el.Seconds())
	if d.Accepted {
		acceptedCounter.Inc()
	} else if c := rejectCounters[d.Reason]; c != nil {
		c.Inc()
	}
	return d
}

func (g *Gateway) check(ctx context.Context, o *pb.Order, start time.Time) *pb.Decision {
	if o == nil {
		return &pb.Decision{Reason: pb.RejectReason_REJECT_REASON_INVALID_ORDER, Detail: "missing order"}
	}
	if o.OrderId == "" {
		o.OrderId = g.orderIDs.Next()
	}
	side := events.SideFromPB(o.Side)
	switch {
	case o.AccountId == "", o.Symbol == "", side == 0, o.Qty <= 0:
		return reject(o, pb.RejectReason_REJECT_REASON_INVALID_ORDER, "account, symbol, side and positive qty are required")
	case o.Type == pb.OrderType_ORDER_TYPE_LIMIT && o.Price <= 0:
		return reject(o, pb.RejectReason_REJECT_REASON_INVALID_ORDER, "limit orders need a positive price")
	case o.Type == pb.OrderType_ORDER_TYPE_UNSPECIFIED:
		return reject(o, pb.RejectReason_REJECT_REASON_INVALID_ORDER, "order type is required")
	}
	if !g.own.Owns(o.AccountId) {
		d := reject(o, pb.RejectReason_REJECT_REASON_NOT_OWNER, "account is owned by another replica")
		d.OwnerHint = g.own.Owner(o.AccountId)
		return d
	}
	if g.globalKill.Load() {
		return reject(o, pb.RejectReason_REJECT_REASON_GLOBAL_KILL_SWITCH, "")
	}
	inst := g.reg.Lookup(o.Symbol)
	if inst == nil {
		return reject(o, pb.RejectReason_REJECT_REASON_UNKNOWN_INSTRUMENT, o.Symbol)
	}
	if g.symbolKill[inst.ID].Load() {
		return reject(o, pb.RejectReason_REJECT_REASON_SYMBOL_KILL_SWITCH, o.Symbol)
	}
	mark := g.marks.Get(inst.ID)
	if mark == 0 {
		return reject(o, pb.RejectReason_REJECT_REASON_NO_MARK_PRICE, o.Symbol)
	}
	if g.limiter != nil && !g.limiter.Allow(ctx) {
		return reject(o, pb.RejectReason_REJECT_REASON_GLOBAL_RATE_LIMITED, "")
	}

	qty := domain.Fixed(o.Qty)
	price := mark
	if o.Type == pb.OrderType_ORDER_TYPE_LIMIT {
		price = domain.Fixed(o.Price)
	}

	si := g.shardIndex(o.AccountId)
	sh := &g.shards[si]
	sh.mu.Lock()
	st := g.stateLocked(sh, o.AccountId)
	if st.dedupeOn && o.ClientOrderId != "" {
		if prev := st.dedupe.get(o.ClientOrderId); prev != nil {
			sh.mu.Unlock()
			d := proto.Clone(prev).(*pb.Decision)
			d.Duplicate = true
			return d
		}
	}
	limits := st.limits
	if limits == nil {
		limits = g.defaults.Load()
	}
	pos := st.acct.Positions[inst.ID].Qty
	// An order is reducing if it trades against the position and cannot
	// flip it, even if every other reducing order also fills.
	var reduce bool
	if pos > 0 && side == domain.Sell {
		reduce = qty <= pos-st.res[inst.ID].sell
	} else if pos < 0 && side == domain.Buy {
		reduce = qty <= -pos-st.res[inst.ID].buy
	}
	if o.ReduceOnly && !reduce {
		sh.mu.Unlock()
		return reject(o, pb.RejectReason_REJECT_REASON_REDUCE_ONLY, "reduce-only order would increase or flip the position")
	}
	c := checkCtx{
		g: g, st: st, limits: limits, inst: inst, side: side, qty: qty,
		price: price, mark: mark, reduce: reduce, now: start.UnixNano(),
		notional: domain.Mul(qty, price),
	}
	for i := range g.pipeline {
		if r := g.pipeline[i].Fn(&c); r != 0 {
			d := reject(o, r, c.detail)
			if st.dedupeOn && o.ClientOrderId != "" {
				st.dedupe.put(o.ClientOrderId, d)
			}
			sh.mu.Unlock()
			return d
		}
	}

	// Accept: reserve exposure before releasing the lock so concurrent
	// orders for the same account see it.
	r := &st.res[inst.ID]
	if side == domain.Buy {
		r.buy += qty
	} else {
		r.sell += qty
	}
	st.open[o.OrderId] = &openOrder{
		instrument: inst.ID, side: side, remaining: qty,
		expiresAt: c.now + int64(g.ttl),
	}
	d := &pb.Decision{OrderId: o.OrderId, ClientOrderId: o.ClientOrderId, Accepted: true}
	if st.dedupeOn && o.ClientOrderId != "" {
		st.dedupe.put(o.ClientOrderId, d)
	}
	sh.mu.Unlock()

	if o.CreatedAtNs == 0 {
		o.CreatedAtNs = c.now
	}
	o.Source = pb.OrderSource_ORDER_SOURCE_CLIENT
	var tp string
	if trace.SpanContextFromContext(ctx).IsSampled() {
		tp = observability.TraceParent(ctx)
	}
	g.pub.enqueue(si, pubItem{order: o, traceParent: tp})
	return d
}

func (g *Gateway) onPublished(err error) {
	if err != nil {
		publishFailures.Inc()
		g.log.Error("publish accepted order", "err", err)
	}
}

// --- state maintenance -------------------------------------------------------

// ApplyAccountEvent applies one account.events record. Events for accounts
// owned by other replicas are ignored.
func (g *Gateway) ApplyAccountEvent(rec *bus.Record, env *pb.Envelope) {
	var account string
	switch p := env.Payload.(type) {
	case *pb.Envelope_Fill:
		account = p.Fill.AccountId
	case *pb.Envelope_Deposit:
		account = p.Deposit.AccountId
	case *pb.Envelope_OrderClosed:
		account = p.OrderClosed.AccountId
	default:
		return
	}
	if !g.own.Owns(account) {
		return
	}
	sh := g.shardFor(account)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	st := g.stateLocked(sh, account)
	if st.acct.Seen(rec.Partition, rec.Offset) {
		return
	}
	st.acct.Advance(rec.Partition, rec.Offset)
	switch p := env.Payload.(type) {
	case *pb.Envelope_Fill:
		f := p.Fill
		inst := g.reg.Lookup(f.Symbol)
		if inst == nil {
			return
		}
		qty := domain.Fixed(f.Qty)
		st.acct.ApplyFill(&ledger.Fill{
			InstrumentID: inst.ID, Side: events.SideFromPB(f.Side),
			Qty: qty, Price: domain.Fixed(f.Price), Fee: domain.Fixed(f.Fee),
		})
		if oo := st.open[f.OrderId]; oo != nil {
			st.release(oo, qty)
		}
		eventsApplied.WithLabelValues("fill").Inc()
	case *pb.Envelope_Deposit:
		st.acct.ApplyDeposit(domain.Fixed(p.Deposit.Amount))
		eventsApplied.WithLabelValues("deposit").Inc()
	case *pb.Envelope_OrderClosed:
		if oo := st.open[p.OrderClosed.OrderId]; oo != nil {
			st.release(oo, oo.remaining)
			delete(st.open, p.OrderClosed.OrderId)
		}
		eventsApplied.WithLabelValues("order_closed").Inc()
	}
}

// closeOrder releases an open order's remaining reservation.
func (g *Gateway) closeOrder(account, orderID string) {
	sh := g.shardFor(account)
	sh.mu.Lock()
	if st := sh.accounts[account]; st != nil {
		if oo := st.open[orderID]; oo != nil {
			st.release(oo, oo.remaining)
			delete(st.open, orderID)
		}
	}
	sh.mu.Unlock()
}

// ApplyControl applies a risk.control event.
func (g *Gateway) ApplyControl(env *pb.Envelope) {
	c := env.GetControl()
	if c == nil {
		return
	}
	var kind string
	switch k := c.Kind.(type) {
	case *pb.ControlEvent_KillSwitch:
		kind = "kill_switch"
		ks := k.KillSwitch
		if ks.Scope == pb.KillScope_KILL_SCOPE_GLOBAL {
			g.globalKill.Store(ks.Enabled)
		} else if inst := g.reg.Lookup(ks.Symbol); inst != nil {
			g.symbolKill[inst.ID].Store(ks.Enabled)
		}
	case *pb.ControlEvent_AccountMode:
		kind = "account_mode"
		am := k.AccountMode
		if !g.own.Owns(am.AccountId) {
			return
		}
		sh := g.shardFor(am.AccountId)
		sh.mu.Lock()
		g.stateLocked(sh, am.AccountId).acct.Mode = events.ModeFromPB(am.Mode)
		sh.mu.Unlock()
	case *pb.ControlEvent_Limits:
		kind = "limits"
		l := events.LimitsFromPB(k.Limits)
		if k.Limits.AccountId == "" {
			g.defaults.Store(&l)
			break
		}
		if !g.own.Owns(k.Limits.AccountId) {
			return
		}
		sh := g.shardFor(k.Limits.AccountId)
		sh.mu.Lock()
		g.stateLocked(sh, k.Limits.AccountId).limits = &l
		sh.mu.Unlock()
	default:
		return
	}
	if env.ProducedAtNs > 0 {
		controlLag.WithLabelValues(kind).Observe(time.Since(time.Unix(0, env.ProducedAtNs)).Seconds())
	}
}

// ApplyTick updates a mark price.
func (g *Gateway) ApplyTick(env *pb.Envelope) {
	t := env.GetTick()
	if t == nil {
		return
	}
	if inst := g.reg.Lookup(t.Symbol); inst != nil {
		g.marks.Set(inst.ID, domain.Fixed(t.Price))
	}
}

// ExpireReservations releases reservations of orders whose close event never
// arrived within the TTL. Run periodically.
func (g *Gateway) ExpireReservations(now time.Time) int {
	n := 0
	ts := now.UnixNano()
	for i := range g.shards {
		sh := &g.shards[i]
		sh.mu.Lock()
		for _, st := range sh.accounts {
			for id, oo := range st.open {
				if oo.expiresAt < ts {
					st.release(oo, oo.remaining)
					delete(st.open, id)
					n++
				}
			}
		}
		sh.mu.Unlock()
	}
	reservationsExpired.Add(float64(n))
	return n
}

// AccountView is a read-only snapshot for debugging and tests.
type AccountView struct {
	Balance   domain.Fixed            `json:"balance"`
	Mode      domain.AccountMode      `json:"-"`
	ModeName  string                  `json:"mode"`
	Positions map[string]domain.Fixed `json:"positions"`
	OpenBuy   map[string]domain.Fixed `json:"reserved_buy"`
	OpenSell  map[string]domain.Fixed `json:"reserved_sell"`
	Open      int                     `json:"open_orders"`
}

// View returns the gateway's view of an account.
func (g *Gateway) View(account string) (AccountView, bool) {
	sh := g.shardFor(account)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	st := sh.accounts[account]
	if st == nil {
		return AccountView{}, false
	}
	v := AccountView{
		Balance: st.acct.Balance, Mode: st.acct.Mode, ModeName: st.acct.Mode.String(), Open: len(st.open),
		Positions: map[string]domain.Fixed{}, OpenBuy: map[string]domain.Fixed{}, OpenSell: map[string]domain.Fixed{},
	}
	for id, p := range st.acct.Positions {
		sym := g.reg.ByID(id).Symbol
		if p.Qty != 0 {
			v.Positions[sym] = p.Qty
		}
		if r := st.res[id]; r.buy != 0 || r.sell != 0 {
			v.OpenBuy[sym], v.OpenSell[sym] = r.buy, r.sell
		}
	}
	return v, true
}

// span starts a span only when the incoming context is sampled, keeping
// tracing overhead off the common path.
func (g *Gateway) span(ctx context.Context, name string, o *pb.Order) (context.Context, trace.Span) {
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return ctx, trace.SpanFromContext(ctx)
	}
	return g.tracer.Start(ctx, name, trace.WithAttributes(
		attribute.String("account", o.GetAccountId()), attribute.String("symbol", o.GetSymbol())))
}
