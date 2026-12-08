package posttrade

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ids"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// Worker owns the accounts on the partitions assigned to one group member.
// All methods run on the member's goroutine (see bus.GroupHandler).
type Worker struct {
	e       *Engine
	o       *Options
	member  string
	book    *ledger.Book
	parts   map[int32]map[string]bool
	ckpt    map[int32]int64 // last applied offset per owned partition
	dirty   map[string]bool
	posMask map[string]uint64 // instruments changed per dirty account

	// Pending writes for the next commit.
	fills    []store.FillRow
	breaches []store.BreachRow
	sagaRows map[string]store.SagaRow
	outbox   []store.OutboxRow

	snapDirty map[string]bool
	open      map[string]map[string]*store.BreachRow // account -> breach key -> row
	sagas     map[string]*saga                       // account -> active saga
	ids       *ids.Gen
	expo      []float64
	env       pb.Envelope
	partOf    map[string]int32

	lastCommit, lastMTM, lastSnap, lastFullSnap time.Time

	// Outbox delivery acknowledgements arrive on producer goroutines.
	ackMu     sync.Mutex
	delivered []int64
	failed    []store.OutboxRow

	// inflight is closed when the commit running in the background finishes.
	// At most one commit runs at a time, so checkpoints land in order while
	// the worker keeps applying the next records.
	inflight chan struct{}
}

type saga struct {
	row  store.SagaRow
	open map[string]bool
}

func newWorker(e *Engine, member string) *Worker {
	return &Worker{
		e: e, o: &e.o, member: member, book: ledger.NewBook(e.o.Registry),
		parts: map[int32]map[string]bool{}, ckpt: map[int32]int64{}, dirty: map[string]bool{}, snapDirty: map[string]bool{}, posMask: map[string]uint64{},
		sagaRows: map[string]store.SagaRow{}, open: map[string]map[string]*store.BreachRow{},
		sagas: map[string]*saga{}, ids: ids.New("brc"), expo: make([]float64, e.o.Registry.Len()),
		partOf: map[string]int32{},
	}
}

// --- group lifecycle ----------------------------------------------------------

// Assigned loads each partition's committed state and returns the offset
// after the checkpoint, so consumption resumes exactly where the last
// commit left off.
func (w *Worker) Assigned(ctx context.Context, _ string, ps []int32) (map[int32]int64, error) {
	out := map[int32]int64{}
	for _, p := range ps {
		start := time.Now()
		st, err := w.o.Store.LoadPartition(ctx, w.o.Consumer, p, w.o.Registry)
		if err != nil {
			return nil, fmt.Errorf("load partition %d: %w", p, err)
		}
		accts := map[string]bool{}
		for _, a := range st.Accounts {
			w.book.Put(a)
			accts[a.ID] = true
			w.partOf[a.ID] = p
		}
		w.parts[p] = accts
		for i := range st.Breaches {
			b := st.Breaches[i]
			w.openMap(b.AccountID)[breachKey(b.Type, b.Symbol)] = &b
		}
		for _, row := range st.Sagas {
			sg := &saga{row: row, open: map[string]bool{}}
			for _, id := range row.OpenOrders {
				sg.open[id] = true
			}
			w.sagas[row.AccountID] = sg
		}
		// Rows committed by the previous owner but never acknowledged:
		// publish again (consumers dedupe by deterministic IDs).
		w.publish(ctx, st.Outbox)
		if st.Offset >= 0 {
			out[p] = st.Offset + 1
			w.ckpt[p] = st.Offset
		}
		recoverySeconds.Observe(time.Since(start).Seconds())
		w.o.Log.Info("partition assigned", "member", w.member, "partition", p,
			"accounts", len(st.Accounts), "resume_offset", st.Offset+1, "active_sagas", len(st.Sagas),
			"took", time.Since(start).Round(time.Microsecond))
	}
	rebalances.WithLabelValues("assigned").Add(float64(len(ps)))
	w.gauges()
	return out, nil
}

// Revoked flushes everything for the partitions, then forgets them.
func (w *Worker) Revoked(ctx context.Context, _ string, ps []int32) {
	if err := w.commit(ctx); err != nil {
		w.o.Log.Error("commit on revoke", "err", err)
	}
	w.waitCommit()
	for _, p := range ps {
		for id := range w.parts[p] {
			w.book.Delete(id)
			delete(w.sagas, id)
			delete(w.open, id)
			delete(w.partOf, id)
			delete(w.dirty, id)
		}
		delete(w.parts, p)
		delete(w.ckpt, p)
	}
	rebalances.WithLabelValues("revoked").Add(float64(len(ps)))
	w.o.Log.Info("partitions revoked", "member", w.member, "partitions", ps)
	w.gauges()
}

func (w *Worker) gauges() {
	accountsOwned.WithLabelValues(w.member).Set(float64(w.book.Len()))
	partitionsOwned.WithLabelValues(w.member).Set(float64(len(w.parts)))
}

// --- event application --------------------------------------------------------

// Handle applies a batch of account.events records.
func (w *Worker) Handle(ctx context.Context, recs []bus.Record) error {
	now := time.Now()
	for i := range recs {
		rec := &recs[i]
		// apply touches only memory, so every error is permanent for this
		// record: dead-letter it and keep the partition moving.
		if err := w.apply(ctx, rec, now); err != nil {
			w.deadLetter(ctx, rec, err)
		}
		w.ckpt[rec.Partition] = rec.Offset
	}
	return nil
}

func (w *Worker) track(a *ledger.Account, p int32) {
	if _, ok := w.partOf[a.ID]; ok {
		return
	}
	w.partOf[a.ID] = p
	if w.parts[p] == nil {
		w.parts[p] = map[string]bool{}
	}
	w.parts[p][a.ID] = true
}

func (w *Worker) apply(ctx context.Context, rec *bus.Record, now time.Time) error {
	env := &w.env
	if err := events.DecodeInto(rec.Value, env); err != nil {
		return fmt.Errorf("%w: %w", ErrPoison, err)
	}
	if pr := env.GetProbe(); pr != nil {
		pr.Instance = w.member
		pr.Partition = rec.Partition
		w.o.Bus.Produce(ctx, bus.Keyed(bus.TopicProbes, pr.ProbeId, events.Marshal(pr, events.Meta{})), nil)
		eventsTotal.WithLabelValues("probe").Inc()
		return nil
	}
	res, err := ApplyLedgerEvent(w.book, rec, env)
	if err != nil {
		return err
	}
	a := res.Account
	w.track(a, rec.Partition)
	if !res.Changed {
		return nil
	}
	w.dirty[a.ID] = true
	if _, ok := w.posMask[a.ID]; !ok {
		w.posMask[a.ID] = 0 // balance/offset only until a fill says otherwise
	}
	eventsTotal.WithLabelValues(env.Type).Inc()
	switch p := env.Payload.(type) {
	case *pb.Envelope_Fill:
		f := p.Fill
		w.snapDirty[a.ID] = true
		w.posMask[a.ID] |= 1 << uint(res.Fill.InstrumentID)
		w.fills = append(w.fills, store.FillRow{
			FillID: f.FillId, OrderID: f.OrderId, AccountID: f.AccountId, Symbol: f.Symbol,
			Side: res.Fill.Side, Qty: res.Fill.Qty, Price: res.Fill.Price, Fee: res.Fill.Fee,
			Liquidation: f.Liquidation, ExecTS: time.Unix(0, f.ExecTsNs), Partition: rec.Partition, Offset: rec.Offset,
		})
		if f.ExecTsNs > 0 {
			fillToBook.Observe(now.Sub(time.Unix(0, f.ExecTsNs)).Seconds())
		}
	case *pb.Envelope_Deposit:
		w.snapDirty[a.ID] = true
	case *pb.Envelope_OrderClosed:
		c := p.OrderClosed
		if sg := w.sagas[c.AccountId]; sg != nil && sg.open[c.OrderId] {
			delete(sg.open, c.OrderId)
			sg.row.OpenOrders = openList(sg.open)
			w.sagaRows[sg.row.SagaID] = sg.row
			if len(sg.open) == 0 {
				w.advanceSaga(a, sg, now)
			}
		}
	}
	return nil
}

func (w *Worker) deadLetter(ctx context.Context, rec *bus.Record, cause error) {
	dlqTotal.Inc()
	w.o.Log.Warn("dead-lettering record", "partition", rec.Partition, "offset", rec.Offset, "err", cause)
	e := store.DLQEntry{
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
		Key: string(rec.Key), Value: rec.Value, Error: cause.Error(),
	}
	if err := w.o.Store.AddDLQ(ctx, e); err != nil {
		w.o.Log.Error("store dlq entry", "err", err)
	}
	key := fmt.Sprintf("%s/%d/%d", rec.Topic, rec.Partition, rec.Offset)
	w.o.Bus.Produce(ctx, bus.Keyed(bus.TopicDLQ, key, rec.Value), nil)
}

// --- periodic work -------------------------------------------------------------

// Tick runs mark-to-market, saga timeouts, snapshots and commits.
func (w *Worker) Tick(ctx context.Context) {
	now := time.Now()
	w.retryFailed(ctx)
	if now.Sub(w.lastMTM) >= w.o.MTMInterval {
		w.markToMarket(now)
		w.lastMTM = now
	}
	if now.Sub(w.lastCommit) >= w.o.CommitInterval || len(w.fills) >= 50_000 {
		if err := w.commit(ctx); err != nil {
			w.o.Log.Error("commit", "err", err)
		}
		w.lastCommit = now
	}
	if now.Sub(w.lastSnap) >= w.o.SnapshotInterval {
		// Changed accounts every interval; every positioned account (whose
		// valuation moves with the market) every tenth interval.
		full := now.Sub(w.lastFullSnap) >= 10*w.o.SnapshotInterval
		w.snapshots(ctx, now, full)
		w.lastSnap = now
		if full {
			w.lastFullSnap = now
		}
	}
}

// waitCommit blocks until the background commit (if any) has finished.
func (w *Worker) waitCommit() {
	if w.inflight != nil {
		<-w.inflight
		w.inflight = nil
	}
}

// commit snapshots everything pending into a batch and writes it in the
// background. It first waits for the previous commit so checkpoints are
// written in order; the worker only blocks if Postgres is slower than the
// commit interval.
func (w *Worker) commit(ctx context.Context) error {
	if len(w.dirty) == 0 && len(w.fills) == 0 && len(w.breaches) == 0 && len(w.sagaRows) == 0 && len(w.outbox) == 0 {
		return nil
	}
	b := &store.EngineBatch{
		Consumer: w.o.Consumer, Checkpoints: make(map[int32]int64, len(w.ckpt)),
		Fills: w.fills, Breaches: w.breaches, Outbox: w.outbox, ChangedPositions: w.posMask,
	}
	for p, off := range w.ckpt {
		b.Checkpoints[p] = off
	}
	for id := range w.dirty {
		if a := w.book.Lookup(id); a != nil {
			b.Accounts = append(b.Accounts, a.Clone())
		}
	}
	for _, r := range w.sagaRows {
		b.Sagas = append(b.Sagas, r)
	}
	w.ackMu.Lock()
	delivered := w.delivered
	w.delivered = nil
	w.ackMu.Unlock()

	// The batch now owns these buffers; start fresh ones.
	w.fills, w.breaches, w.outbox = nil, nil, nil
	clear(w.dirty)
	w.posMask = map[string]uint64{}
	clear(w.sagaRows)

	w.waitCommit()
	done := make(chan struct{})
	w.inflight = done
	go func() {
		defer close(done)
		w.writeBatch(ctx, b, delivered)
	}()
	return nil
}

// writeBatch commits b, retrying until it succeeds. It must never skip a
// batch: later batches carry cumulative account state and checkpoints, so
// committing them without this one would persist state whose fills and
// side effects were never written. It therefore ignores cancellation
// (graceful shutdown waits for it); if the process dies instead, the next
// owner resumes from the last committed checkpoint, which is consistent.
func (w *Worker) writeBatch(ctx context.Context, b *store.EngineBatch, delivered []int64) {
	ctx = context.WithoutCancel(ctx)
	backoff := 50 * time.Millisecond
	for {
		start := time.Now()
		actx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := w.o.Store.CommitEngine(actx, b)
		cancel()
		if err == nil {
			commitDuration.Observe(time.Since(start).Seconds())
			break
		}
		w.o.Log.Error("commit failed; retrying", "err", err, "fills", len(b.Fills), "backoff", backoff)
		time.Sleep(backoff)
		backoff = min(2*backoff, 5*time.Second)
	}
	commitFills.Observe(float64(len(b.Fills)))
	now := time.Now()
	for i := range b.Fills {
		fillToPersist.Observe(now.Sub(b.Fills[i].ExecTS).Seconds())
	}
	if len(delivered) > 0 {
		if err := w.o.Store.DeleteOutbox(ctx, delivered); err != nil {
			// Harmless: rows are republished on the next assignment and
			// consumers dedupe by deterministic IDs.
			w.o.Log.Warn("delete delivered outbox rows", "err", err)
		}
	}
	// Side effects leave only after the state that caused them is durable.
	w.publish(ctx, b.Outbox)
}

func (w *Worker) publish(ctx context.Context, rows []store.OutboxRow) {
	for _, r := range rows {
		w.o.Bus.Produce(ctx, bus.Keyed(r.Topic, r.Key, r.Payload), func(err error) {
			w.ackMu.Lock()
			defer w.ackMu.Unlock()
			if err != nil {
				w.failed = append(w.failed, r)
				return
			}
			w.delivered = append(w.delivered, r.ID)
		})
	}
}

func (w *Worker) retryFailed(ctx context.Context) {
	w.ackMu.Lock()
	failed := w.failed
	w.failed = nil
	w.ackMu.Unlock()
	if len(failed) > 0 {
		w.publish(ctx, failed)
	}
}

func (w *Worker) emit(account string, topic, key string, payload []byte) {
	w.outbox = append(w.outbox, store.OutboxRow{
		Partition: w.partOf[account], Topic: topic, Key: key, Payload: payload, CreatedAt: time.Now(),
	})
}

// --- risk evaluation -----------------------------------------------------------

func breachKey(typ, symbol string) string { return typ + "/" + symbol }

func (w *Worker) openMap(account string) map[string]*store.BreachRow {
	m := w.open[account]
	if m == nil {
		m = map[string]*store.BreachRow{}
		w.open[account] = m
	}
	return m
}

var breachTypes = map[string]pb.BreachType{
	"margin_call":    pb.BreachType_BREACH_TYPE_MARGIN_CALL,
	"gross_exposure": pb.BreachType_BREACH_TYPE_GROSS_EXPOSURE,
	"net_exposure":   pb.BreachType_BREACH_TYPE_NET_EXPOSURE,
	"position_limit": pb.BreachType_BREACH_TYPE_POSITION_LIMIT,
	"var_limit":      pb.BreachType_BREACH_TYPE_VAR_LIMIT,
}

// setBreach is edge-triggered: it emits once when a breach opens and once
// when it clears, never on every evaluation.
func (w *Worker) setBreach(a *ledger.Account, typ, symbol string, critical, breached bool, value, limit domain.Fixed, now time.Time) {
	m := w.openMap(a.ID)
	key := breachKey(typ, symbol)
	cur := m[key]
	switch {
	case breached && cur == nil:
		sev := "warning"
		if critical {
			sev = "critical"
		}
		row := &store.BreachRow{
			BreachID: w.ids.Next(), AccountID: a.ID, Type: typ, Severity: sev, Symbol: symbol,
			Value: value, Limit: limit, OpenedAt: now,
		}
		m[key] = row
		w.breaches = append(w.breaches, *row)
		w.emitBreach(row, false)
		breachesTotal.WithLabelValues(typ, sev).Inc()
	case !breached && cur != nil:
		t := now
		cur.ClearedAt = &t
		w.breaches = append(w.breaches, *cur)
		w.emitBreach(cur, true)
		delete(m, key)
	}
}

func (w *Worker) emitBreach(b *store.BreachRow, cleared bool) {
	sev := pb.Severity_SEVERITY_WARNING
	if b.Severity == "critical" {
		sev = pb.Severity_SEVERITY_CRITICAL
	}
	payload := events.Marshal(&pb.Breach{
		BreachId: b.BreachID, AccountId: b.AccountID, Type: breachTypes[b.Type], Severity: sev,
		Value: int64(b.Value), Limit: int64(b.Limit), Symbol: b.Symbol, Cleared: cleared,
	}, events.Meta{CorrelationID: b.BreachID})
	w.emit(b.AccountID, bus.TopicBreaches, b.AccountID, payload)
}

type totals struct {
	gross, net, equity, upnl domain.Fixed
	var99                    float64
	open                     map[string]int
}

// markToMarket values every owned account, opening and clearing breaches
// and starting sagas.
func (w *Worker) markToMarket(now time.Time) {
	start := time.Now()
	t := totals{open: map[string]int{}}
	w.book.Each(func(a *ledger.Account) {
		w.evaluate(a, now, &t)
	})
	for typ := range breachTypes {
		riskOpenBreaches.WithLabelValues(w.member, typ).Set(float64(t.open[typ]))
	}
	riskGross.WithLabelValues(w.member).Set(t.gross.Float())
	riskNet.WithLabelValues(w.member).Set(t.net.Float())
	riskEquity.WithLabelValues(w.member).Set(t.equity.Float())
	riskUPnL.WithLabelValues(w.member).Set(t.upnl.Float())
	riskVaR99.WithLabelValues(w.member).Set(t.var99)
	for _, sg := range w.sagas {
		if sg.row.Active() && len(sg.open) > 0 && now.After(sg.row.Deadline) {
			if a := w.book.Lookup(sg.row.AccountID); a != nil {
				w.escalate(a, sg, "liquidation orders did not close before the deadline", now)
			}
		}
	}
	evalDuration.Observe(time.Since(start).Seconds())
}

func (w *Worker) value(a *ledger.Account) (ledger.Valuation, float64, float64) {
	v := a.Value(w.o.Registry, w.o.Marks.Get)
	for id := range w.expo {
		p := &a.Positions[id]
		if p.Qty == 0 {
			w.expo[id] = 0
			continue
		}
		m := w.o.Marks.Get(id)
		if m == 0 {
			m = p.AvgPrice
		}
		w.expo[id] = domain.Mul(p.Qty, m).Float()
	}
	v95, v99 := w.o.VaR.VaR(w.expo)
	return v, v95, v99
}

func (w *Worker) evaluate(a *ledger.Account, now time.Time, t *totals) {
	v, _, var99 := w.value(a)
	t.gross += v.Gross
	t.net += v.Net
	t.equity += v.Equity
	t.upnl += v.UnrealizedPnL
	t.var99 += var99

	l := w.o.Control.Limits(a.ID)
	marginCall := v.MaintMargin > 0 && v.Equity < v.MaintMargin
	w.setBreach(a, "margin_call", "", true, marginCall, v.MaintMargin, v.Equity, now)
	w.setBreach(a, "gross_exposure", "", false, l.MaxGrossNotional > 0 && v.Gross > l.MaxGrossNotional, v.Gross, l.MaxGrossNotional, now)
	w.setBreach(a, "net_exposure", "", false, l.MaxNetNotional > 0 && v.Net.Abs() > l.MaxNetNotional, v.Net.Abs(), l.MaxNetNotional, now)
	varF := domain.FromFloat(var99)
	w.setBreach(a, "var_limit", "", false, l.MaxVaR99 > 0 && varF > l.MaxVaR99, varF, l.MaxVaR99, now)
	if l.MaxPositionNotional > 0 {
		for id := range a.Positions {
			p := &a.Positions[id]
			cur := w.open[a.ID][breachKey("position_limit", w.o.Registry.ByID(id).Symbol)]
			if p.Qty == 0 && cur == nil {
				continue
			}
			n := domain.Mul(p.Qty, w.o.Marks.Get(id)).Abs()
			w.setBreach(a, "position_limit", w.o.Registry.ByID(id).Symbol, false, n > l.MaxPositionNotional, n, l.MaxPositionNotional, now)
		}
	}
	for _, b := range w.open[a.ID] {
		t.open[b.Type]++
	}
	if marginCall && w.sagas[a.ID] == nil && w.o.Control.Mode(a.ID) != domain.ModeKilled {
		w.startSaga(a, v, now)
	}
}

// --- auto-deleverage saga -------------------------------------------------------

func openList(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (w *Worker) setMode(a *ledger.Account, mode domain.AccountMode, reason string) {
	w.o.Control.SetMode(a.ID, mode)
	ce := &pb.ControlEvent{
		Actor: "engine/" + w.member, Reason: reason,
		Kind: &pb.ControlEvent_AccountMode{AccountMode: &pb.AccountModeChange{AccountId: a.ID, Mode: events.ModeToPB(mode)}},
	}
	w.emit(a.ID, bus.TopicControl, events.ControlKey(ce), events.Marshal(ce, events.Meta{CorrelationID: w.sagas[a.ID].rowID()}))
}

func (s *saga) rowID() string {
	if s == nil {
		return ""
	}
	return s.row.SagaID
}

func (w *Worker) sagaEvent(sg *saga, state pb.SagaState) {
	sagasTotal.WithLabelValues(sg.row.State).Inc()
	payload := events.Marshal(&pb.SagaEvent{
		SagaId: sg.row.SagaID, AccountId: sg.row.AccountID, State: state,
		Attempt: int32(sg.row.Attempt), OrderIds: sg.row.OpenOrders, Detail: sg.row.Detail,
	}, events.Meta{CorrelationID: sg.row.SagaID})
	w.emit(sg.row.AccountID, bus.TopicSagas, sg.row.AccountID, payload)
	w.sagaRows[sg.row.SagaID] = sg.row
}

// startSaga moves the account to reduce-only and sends liquidation orders.
// IDs derive from the account's log offset, so a replay after a crash
// regenerates the same saga and the same orders rather than new ones.
func (w *Worker) startSaga(a *ledger.Account, v ledger.Valuation, now time.Time) {
	sg := &saga{
		row: store.SagaRow{
			SagaID: fmt.Sprintf("sga-%s-%d-%d", a.ID, a.Partition, a.Offset), AccountID: a.ID,
			Partition: w.partOf[a.ID], State: "started", StartedAt: now, UpdatedAt: now,
			Detail: fmt.Sprintf("equity %s below maintenance margin %s", v.Equity, v.MaintMargin),
		},
		open: map[string]bool{},
	}
	w.sagas[a.ID] = sg
	w.o.Log.Warn("margin call: starting auto-deleverage", "account", a.ID, "saga", sg.row.SagaID,
		"equity", v.Equity.String(), "maint_margin", v.MaintMargin.String())
	w.setMode(a, domain.ModeReduceOnly, "margin call")
	w.sagaEvent(sg, pb.SagaState_SAGA_STATE_STARTED)
	w.sendLiquidation(a, sg, v, now)
}

// sendLiquidation sizes reduce-only market orders so that maintenance
// margin falls to TargetMaintRatio of equity, closing at least a quarter of
// each position per attempt and everything if equity is gone.
func (w *Worker) sendLiquidation(a *ledger.Account, sg *saga, v ledger.Valuation, now time.Time) {
	sg.row.Attempt++
	frac := 1.0
	if v.Equity > 0 && v.MaintMargin > 0 {
		frac = 1 - w.o.TargetMaintRatio*v.Equity.Float()/v.MaintMargin.Float()
	}
	frac = math.Min(1, math.Max(0.25, frac))
	for id := range a.Positions {
		p := &a.Positions[id]
		if p.Qty == 0 {
			continue
		}
		inst := w.o.Registry.ByID(id)
		qty := domain.FromFloat(p.Qty.Abs().Float() * frac)
		if inst.LotSize > 0 {
			qty = (qty + inst.LotSize - 1) / inst.LotSize * inst.LotSize // round up to a lot
		}
		qty = min(qty, p.Qty.Abs())
		if qty <= 0 {
			continue
		}
		side := pb.Side_SIDE_SELL
		if p.Qty < 0 {
			side = pb.Side_SIDE_BUY
		}
		orderID := fmt.Sprintf("liq-%s-%d-%s", sg.row.SagaID, sg.row.Attempt, inst.Symbol)
		o := &pb.Order{
			OrderId: orderID, ClientOrderId: orderID, AccountId: a.ID, Symbol: inst.Symbol,
			Side: side, Type: pb.OrderType_ORDER_TYPE_MARKET, Qty: int64(qty), ReduceOnly: true,
			Source: pb.OrderSource_ORDER_SOURCE_LIQUIDATION, CreatedAtNs: now.UnixNano(),
		}
		w.emit(a.ID, bus.TopicOrders, a.ID, events.Marshal(&pb.OrderAccepted{Order: o},
			events.Meta{CorrelationID: sg.row.SagaID}))
		sg.open[orderID] = true
	}
	sg.row.OpenOrders = openList(sg.open)
	sg.row.State = "orders_sent"
	sg.row.Deadline = now.Add(w.o.SagaStepTimeout)
	sg.row.UpdatedAt = now
	sg.row.Detail = fmt.Sprintf("attempt %d: reducing positions by %.0f%%", sg.row.Attempt, frac*100)
	w.sagaEvent(sg, pb.SagaState_SAGA_STATE_ORDERS_SENT)
	if len(sg.open) == 0 {
		w.advanceSaga(a, sg, now)
	}
}

// advanceSaga runs once every liquidation order of an attempt has closed.
func (w *Worker) advanceSaga(a *ledger.Account, sg *saga, now time.Time) {
	v, _, _ := w.value(a)
	healthy := v.MaintMargin == 0 || v.MaintMargin.Float() <= w.o.TargetMaintRatio*v.Equity.Float()*1.0001
	switch {
	case healthy:
		sg.row.State = "resolved"
		sg.row.UpdatedAt = now
		sg.row.Detail = fmt.Sprintf("restored after %d attempt(s): equity %s, maintenance %s", sg.row.Attempt, v.Equity, v.MaintMargin)
		w.o.Log.Info("auto-deleverage resolved", "account", a.ID, "saga", sg.row.SagaID, "attempts", sg.row.Attempt)
		if w.o.Control.Mode(a.ID) == domain.ModeReduceOnly {
			w.setMode(a, domain.ModeActive, "margin restored")
		}
		w.sagaEvent(sg, pb.SagaState_SAGA_STATE_RESOLVED)
		delete(w.sagas, a.ID)
	case sg.row.Attempt < w.o.SagaMaxAttempts && v.Equity > 0:
		w.sendLiquidation(a, sg, v, now)
	default:
		w.escalate(a, sg, fmt.Sprintf("still below target after %d attempt(s): equity %s, maintenance %s", sg.row.Attempt, v.Equity, v.MaintMargin), now)
	}
}

// escalate is the compensating action: the account is killed and a human
// takes over.
func (w *Worker) escalate(a *ledger.Account, sg *saga, why string, now time.Time) {
	sg.row.State = "escalated"
	sg.row.UpdatedAt = now
	sg.row.Detail = why
	w.o.Log.Error("auto-deleverage escalated to kill switch", "account", a.ID, "saga", sg.row.SagaID, "why", why)
	w.setMode(a, domain.ModeKilled, "auto-deleverage escalated: "+why)
	w.sagaEvent(sg, pb.SagaState_SAGA_STATE_ESCALATED)
	delete(w.sagas, a.ID)
}

// --- snapshots ------------------------------------------------------------------

func (w *Worker) snapshots(ctx context.Context, now time.Time, full bool) {
	var snaps []*pb.AccountSnapshot
	w.book.Each(func(a *ledger.Account) {
		if !w.snapDirty[a.ID] && (!full || !hasPositions(a)) {
			return
		}
		v, v95, v99 := w.value(a)
		s := &pb.AccountSnapshot{
			AccountId: a.ID, Balance: int64(a.Balance), Equity: int64(v.Equity),
			UnrealizedPnl: int64(v.UnrealizedPnL), RealizedPnl: int64(v.RealizedPnL),
			GrossNotional: int64(v.Gross), NetNotional: int64(v.Net),
			InitialMargin: int64(v.InitialMargin), MaintMargin: int64(v.MaintMargin),
			Var_95: int64(domain.FromFloat(v95)), Var_99: int64(domain.FromFloat(v99)),
			Mode: events.ModeToPB(w.o.Control.Mode(a.ID)), Partition: a.Partition, Offset: a.Offset,
			AsOfNs: now.UnixNano(),
		}
		for id := range a.Positions {
			p := &a.Positions[id]
			if p.Qty == 0 && p.Realized == 0 {
				continue
			}
			m := w.o.Marks.Get(id)
			s.Positions = append(s.Positions, &pb.PositionSnapshot{
				Symbol: w.o.Registry.ByID(id).Symbol, Qty: int64(p.Qty), AvgPrice: int64(p.AvgPrice),
				MarkPrice: int64(m), UnrealizedPnl: int64(p.Unrealized(m)), RealizedPnl: int64(p.Realized),
				Notional: int64(domain.Mul(p.Qty, m)),
			})
		}
		snaps = append(snaps, s)
		w.o.Bus.Produce(ctx, bus.Keyed(bus.TopicSnapshots, a.ID, events.Marshal(s, events.Meta{})), nil)
	})
	clear(w.snapDirty)
	if w.o.Sink != nil && len(snaps) > 0 {
		if err := w.o.Sink.PutSnapshots(ctx, snaps); err != nil {
			w.o.Log.Warn("snapshot sink", "err", err)
		}
	}
}

func hasPositions(a *ledger.Account) bool {
	for i := range a.Positions {
		if a.Positions[i].Qty != 0 {
			return true
		}
	}
	return false
}
