// Package admin is the operator REST API: limits, kill switches, account
// modes and deposits (all written through the transactional outbox and
// audited), plus read endpoints over the read model and snapshot cache.
package admin

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
	"github.com/bulwark-rms/bulwark/internal/store"
	"github.com/bulwark-rms/bulwark/internal/store/cache"
	"github.com/bulwark-rms/bulwark/internal/whatif"
)

//go:embed ui/index.html
var uiPage []byte

// Role gates write access.
type Role int

const (
	Viewer Role = iota + 1
	Operator
)

// Key is an API key.
type Key struct {
	Secret string
	Name   string
	Role   Role
}

// Options configures the API.
type Options struct {
	Store    store.Store
	Cache    cache.Snapshots
	Bus      bus.Bus
	Registry *domain.Registry
	// VaR prices hypothetical portfolios for POST /v1/whatif; nil disables it.
	VaR   *posttrade.VaRModel
	Keys  []Key
	Log   *slog.Logger
	Debug bool
}

// API serves the admin endpoints.
type API struct {
	o    Options
	wake chan struct{}
}

// New creates the API.
func New(o Options) *API { return &API{o: o, wake: make(chan struct{}, 1)} }

// Wake returns a channel signalled after every committed change, so the
// relay in this process publishes immediately instead of on its next poll.
func (a *API) Wake() <-chan struct{} { return a.wake }

func (a *API) apply(ctx context.Context, c store.AdminChange) error {
	if err := a.o.Store.ApplyAdminChange(ctx, c); err != nil {
		return err
	}
	select {
	case a.wake <- struct{}{}:
	default:
	}
	return nil
}

type ctxKey struct{}

func (a *API) auth(need Role, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		secret := r.Header.Get("X-API-Key")
		if secret == "" {
			secret = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		for _, k := range a.o.Keys {
			if subtle.ConstantTimeCompare([]byte(k.Secret), []byte(secret)) == 1 {
				if k.Role < need {
					writeErr(w, http.StatusForbidden, "this key cannot modify risk settings")
					return
				}
				h(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, k.Name)))
				return
			}
		}
		writeErr(w, http.StatusUnauthorized, "missing or unknown API key")
	}
}

func actor(r *http.Request) string {
	if s, ok := r.Context().Value(ctxKey{}).(string); ok {
		return s
	}
	return "unknown"
}

// Routes registers every endpoint on mux.
func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/accounts/{id}", a.auth(Viewer, a.getAccount))
	mux.HandleFunc("GET /v1/accounts/{id}/fills", a.auth(Viewer, a.getFills))
	mux.HandleFunc("POST /v1/accounts/{id}/deposits", a.auth(Operator, a.postDeposit))
	mux.HandleFunc("PUT /v1/accounts/{id}/mode", a.auth(Operator, a.putMode))
	mux.HandleFunc("GET /v1/risk/top", a.auth(Viewer, a.getTopRisk))
	mux.HandleFunc("GET /v1/breaches", a.auth(Viewer, a.getBreaches))
	mux.HandleFunc("GET /v1/sagas", a.auth(Viewer, a.getSagas))
	mux.HandleFunc("GET /v1/limits", a.auth(Viewer, a.getControl))
	mux.HandleFunc("PUT /v1/limits/{account}", a.auth(Operator, a.putLimits))
	mux.HandleFunc("PUT /v1/kill-switch", a.auth(Operator, a.putKill))
	mux.HandleFunc("GET /v1/audit", a.auth(Viewer, a.getAudit))
	mux.HandleFunc("GET /v1/dlq", a.auth(Viewer, a.getDLQ))
	mux.HandleFunc("POST /v1/dlq/{id}/redrive", a.auth(Operator, a.postRedrive))
	mux.HandleFunc("POST /v1/seed", a.auth(Operator, a.postSeed))
	mux.HandleFunc("GET /v1/instruments", a.auth(Viewer, a.getInstruments))
	if a.o.VaR != nil {
		mux.HandleFunc("POST /v1/whatif", a.auth(Viewer, a.postWhatIf))
	}
	// The page holds no data; every call it makes carries the user's key.
	mux.HandleFunc("GET /ui", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(uiPage)
	})
	if a.o.Debug {
		mux.HandleFunc("POST /v1/debug/poison", a.auth(Operator, a.postPoison))
	}
}

// postPoison writes an unprocessable record to account.events so the
// dead-letter path can be exercised end to end.
func (a *API) postPoison(w http.ResponseWriter, r *http.Request) {
	key := "poison-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	fill := &pb.Fill{FillId: key, AccountId: key, Symbol: "DELISTED-PERP", Side: pb.Side_SIDE_BUY, Qty: 1, Price: 1}
	if err := a.o.Bus.ProduceSync(r.Context(), bus.Keyed(bus.TopicAccountEvents, key, events.Marshal(fill, events.Meta{}))); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"key": key})
}

// --- helpers --------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// orEmpty makes empty lists encode as [] rather than null.
func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func intParam(r *http.Request, name string, def, maxV int) int {
	if v, err := strconv.Atoi(r.URL.Query().Get(name)); err == nil && v > 0 {
		return min(v, maxV)
	}
	return def
}

var pj = protojson.MarshalOptions{EmitUnpopulated: false, UseProtoNames: true}

func protoJSON(m proto.Message) json.RawMessage {
	b, _ := pj.Marshal(m)
	return b
}

// control writes a control event via the outbox: the control_state row, the
// audit entry and the event commit atomically, and the relay publishes it.
func (a *API) control(r *http.Request, action, target string, ce *pb.ControlEvent) error {
	ce.Actor = actor(r)
	payload := events.Marshal(ce, events.Meta{CorrelationID: action + "/" + target})
	key := events.ControlKey(ce)
	return a.apply(r.Context(), store.AdminChange{
		ControlKey: key, ControlValue: protoJSON(ce),
		Audit:  store.AuditEntry{Actor: ce.Actor, Action: action, Target: target, Details: protoJSON(ce)},
		Outbox: store.OutboxRow{Topic: bus.TopicControl, Key: key, Payload: payload},
	})
}

// --- account endpoints ------------------------------------------------------------

type snapshotView struct {
	Equity        domain.Fixed `json:"equity"`
	UnrealizedPnL domain.Fixed `json:"unrealized_pnl"`
	RealizedPnL   domain.Fixed `json:"realized_pnl"`
	Gross         domain.Fixed `json:"gross_notional"`
	Net           domain.Fixed `json:"net_notional"`
	InitialMargin domain.Fixed `json:"initial_margin"`
	MaintMargin   domain.Fixed `json:"maint_margin"`
	Utilization   float64      `json:"maint_margin_utilization"`
	VaR95         domain.Fixed `json:"var_95_1d"`
	VaR99         domain.Fixed `json:"var_99_1d"`
	Mode          string       `json:"mode"`
	AsOf          time.Time    `json:"as_of"`
	Positions     []posView    `json:"positions"`
}

type posView struct {
	Symbol        string       `json:"symbol"`
	Qty           domain.Fixed `json:"qty"`
	AvgPrice      domain.Fixed `json:"avg_price"`
	MarkPrice     domain.Fixed `json:"mark_price"`
	Notional      domain.Fixed `json:"notional"`
	UnrealizedPnL domain.Fixed `json:"unrealized_pnl"`
}

func view(s *pb.AccountSnapshot) snapshotView {
	v := snapshotView{
		Equity: domain.Fixed(s.Equity), UnrealizedPnL: domain.Fixed(s.UnrealizedPnl), RealizedPnL: domain.Fixed(s.RealizedPnl),
		Gross: domain.Fixed(s.GrossNotional), Net: domain.Fixed(s.NetNotional),
		InitialMargin: domain.Fixed(s.InitialMargin), MaintMargin: domain.Fixed(s.MaintMargin),
		VaR95: domain.Fixed(s.Var_95), VaR99: domain.Fixed(s.Var_99),
		Mode: events.ModeFromPB(s.Mode).String(), AsOf: time.Unix(0, s.AsOfNs).UTC(),
	}
	if s.Equity > 0 {
		v.Utilization = float64(s.MaintMargin) / float64(s.Equity)
	} else if s.MaintMargin > 0 {
		v.Utilization = 999
	}
	for _, p := range s.Positions {
		v.Positions = append(v.Positions, posView{
			Symbol: p.Symbol, Qty: domain.Fixed(p.Qty), AvgPrice: domain.Fixed(p.AvgPrice),
			MarkPrice: domain.Fixed(p.MarkPrice), Notional: domain.Fixed(p.Notional), UnrealizedPnL: domain.Fixed(p.UnrealizedPnl),
		})
	}
	return v
}

func (a *API) getAccount(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	acct, err := a.o.Store.Account(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "unknown account")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	out := map[string]any{"account": acct}
	if s, err := a.o.Cache.Snapshot(r.Context(), id); err == nil {
		out["risk"] = view(s)
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *API) getFills(w http.ResponseWriter, r *http.Request) {
	fills, err := a.o.Store.Fills(r.Context(), r.PathValue("id"), intParam(r, "limit", 50, 1000))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"fills": orEmpty(fills)})
}

func (a *API) postDeposit(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Amount    domain.Fixed `json:"amount"`
		Reference string       `json:"reference"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Amount == 0 {
		writeErr(w, http.StatusBadRequest, `body must be {"amount": "<decimal>", "reference": "..."}`)
		return
	}
	d := &pb.Deposit{AccountId: id, Amount: int64(req.Amount), Reference: req.Reference}
	err := a.apply(r.Context(), store.AdminChange{
		Audit:  store.AuditEntry{Actor: actor(r), Action: "deposit", Target: id, Details: protoJSON(d)},
		Outbox: store.OutboxRow{Topic: bus.TopicAccountEvents, Key: id, Payload: events.Marshal(d, events.Meta{CorrelationID: req.Reference})},
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"account_id": id, "amount": req.Amount})
}

var modes = map[string]pb.AccountMode{
	"active":      pb.AccountMode_ACCOUNT_MODE_ACTIVE,
	"reduce_only": pb.AccountMode_ACCOUNT_MODE_REDUCE_ONLY,
	"killed":      pb.AccountMode_ACCOUNT_MODE_KILLED,
}

func (a *API) putMode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var req struct {
		Mode   string `json:"mode"`
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	m, ok := modes[req.Mode]
	if !ok {
		writeErr(w, http.StatusBadRequest, "mode must be active, reduce_only or killed")
		return
	}
	ce := &pb.ControlEvent{Reason: req.Reason, Kind: &pb.ControlEvent_AccountMode{AccountMode: &pb.AccountModeChange{AccountId: id, Mode: m}}}
	if err := a.control(r, "set_mode", id, ce); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"account_id": id, "mode": req.Mode})
}

// --- risk endpoints ----------------------------------------------------------------

func (a *API) getTopRisk(w http.ResponseWriter, r *http.Request) {
	snaps, err := a.o.Cache.TopRisk(r.Context(), intParam(r, "n", 20, 500))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	type row struct {
		AccountID string `json:"account_id"`
		snapshotView
	}
	out := make([]row, 0, len(snaps))
	for _, s := range snaps {
		out = append(out, row{AccountID: s.AccountId, snapshotView: view(s)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"accounts": out})
}

func (a *API) getBreaches(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	b, err := a.o.Store.Breaches(r.Context(), q.Get("account"), q.Get("open") == "true", intParam(r, "limit", 100, 1000))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"breaches": orEmpty(b)})
}

func (a *API) getSagas(w http.ResponseWriter, r *http.Request) {
	s, err := a.o.Store.Sagas(r.Context(), r.URL.Query().Get("account"), intParam(r, "limit", 50, 500))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sagas": orEmpty(s)})
}

// --- control endpoints ---------------------------------------------------------------

func (a *API) getControl(w http.ResponseWriter, r *http.Request) {
	st, err := a.o.Store.ControlState(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (a *API) putLimits(w http.ResponseWriter, r *http.Request) {
	account := r.PathValue("account")
	if account == "default" {
		account = ""
	}
	var l domain.Limits
	if err := json.NewDecoder(r.Body).Decode(&l); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid limits: "+err.Error())
		return
	}
	if l.OrdersPerSecond < 0 || l.OrderBurst < 0 || l.PriceBandBps < 0 {
		writeErr(w, http.StatusBadRequest, "limits must not be negative")
		return
	}
	ce := &pb.ControlEvent{Kind: &pb.ControlEvent_Limits{Limits: events.LimitsToPB(account, l)}}
	if err := a.control(r, "set_limits", r.PathValue("account"), ce); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, l)
}

func (a *API) putKill(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Scope   string `json:"scope"`
		Symbol  string `json:"symbol"`
		Enabled bool   `json:"enabled"`
		Reason  string `json:"reason"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	ks := &pb.KillSwitch{Enabled: req.Enabled}
	switch req.Scope {
	case "global":
		ks.Scope = pb.KillScope_KILL_SCOPE_GLOBAL
	case "symbol":
		if a.o.Registry.Lookup(req.Symbol) == nil {
			writeErr(w, http.StatusBadRequest, "unknown symbol")
			return
		}
		ks.Scope, ks.Symbol = pb.KillScope_KILL_SCOPE_SYMBOL, req.Symbol
	default:
		writeErr(w, http.StatusBadRequest, `scope must be "global" or "symbol"`)
		return
	}
	ce := &pb.ControlEvent{Reason: req.Reason, Kind: &pb.ControlEvent_KillSwitch{KillSwitch: ks}}
	target := req.Scope
	if req.Symbol != "" {
		target += "/" + req.Symbol
	}
	if err := a.control(r, "kill_switch", target, ce); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, req)
}

func (a *API) getAudit(w http.ResponseWriter, r *http.Request) {
	e, err := a.o.Store.Audit(r.Context(), intParam(r, "limit", 100, 1000))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": orEmpty(e)})
}

// --- DLQ --------------------------------------------------------------------------------

func (a *API) getDLQ(w http.ResponseWriter, r *http.Request) {
	e, err := a.o.Store.DLQ(r.Context(), intParam(r, "limit", 100, 1000))
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": orEmpty(e)})
}

// postRedrive re-publishes a dead-lettered record to its original topic,
// typically after deploying a fix for whatever made it unprocessable.
func (a *API) postRedrive(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad id")
		return
	}
	e, err := a.o.Store.DLQEntry(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "unknown DLQ entry")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if e.RedrivenAt != nil {
		writeErr(w, http.StatusConflict, "already redriven")
		return
	}
	err = a.apply(r.Context(), store.AdminChange{
		Audit:  store.AuditEntry{Actor: actor(r), Action: "dlq_redrive", Target: strconv.FormatInt(id, 10)},
		Outbox: store.OutboxRow{Topic: e.Topic, Key: e.Key, Payload: e.Value},
	})
	if err == nil {
		err = a.o.Store.MarkRedriven(r.Context(), id)
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"redriven": id})
}

// postSeed funds many accounts at once for demos and load tests. It writes
// directly to the log (one audit entry for the batch) because pushing
// thousands of deposits through the outbox one by one is needlessly slow.
func (a *API) postSeed(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Prefix     string       `json:"prefix"`
		Accounts   int          `json:"accounts"`
		Collateral domain.Fixed `json:"collateral"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Accounts <= 0 || req.Accounts > 1_000_000 || req.Collateral <= 0 {
		writeErr(w, http.StatusBadRequest, `body must be {"prefix": "acct", "accounts": 1000, "collateral": "100000"}`)
		return
	}
	if req.Prefix == "" {
		req.Prefix = "acct"
	}
	details, _ := json.Marshal(req)
	if err := a.apply(r.Context(), store.AdminChange{
		Audit: store.AuditEntry{Actor: actor(r), Action: "seed", Target: req.Prefix, Details: details},
	}); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	for i := range req.Accounts {
		id := fmt.Sprintf("%s-%d", req.Prefix, i)
		d := &pb.Deposit{AccountId: id, Amount: int64(req.Collateral), Reference: "seed"}
		a.o.Bus.Produce(r.Context(), bus.Keyed(bus.TopicAccountEvents, id, events.Marshal(d, events.Meta{})), nil)
	}
	if err := a.o.Bus.Flush(r.Context()); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"seeded": req.Accounts, "prefix": req.Prefix})
}

func (a *API) getInstruments(w http.ResponseWriter, _ *http.Request) {
	type inst struct {
		Symbol        string       `json:"symbol"`
		Underlying    string       `json:"underlying"`
		Kind          string       `json:"kind"`
		InitialMargin domain.Fixed `json:"initial_margin"`
		MaintMargin   domain.Fixed `json:"maint_margin"`
		RefPrice      domain.Fixed `json:"ref_price"`
	}
	var out []inst
	for _, in := range a.o.Registry.All() {
		out = append(out, inst{in.Symbol, in.Underlying, in.Kind.String(), in.InitialMarginRate, in.MaintMarginRate, in.RefPrice})
	}
	writeJSON(w, http.StatusOK, out)
}

// postWhatIf values a hypothetical portfolio with the engine's risk code.
// It reads nothing from and writes nothing to the system.
func (a *API) postWhatIf(w http.ResponseWriter, r *http.Request) {
	var req whatif.Request
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, `body must be {"collateral": "100000", "positions": [{"symbol": "BTC-PERP", "qty": "1"}]}`)
		return
	}
	res, err := whatif.Evaluate(a.o.Registry, a.o.VaR, req)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// --- outbox relay -----------------------------------------------------------------------

// RunRelay publishes admin outbox rows until ctx is done. It wakes on wake
// (changes committed by this process) and polls as a fallback for rows left
// by crashed or other replicas; rows are claimed with SKIP LOCKED so several
// relays can run at once.
func RunRelay(ctx context.Context, st store.Store, b bus.Bus, log *slog.Logger, wake <-chan struct{}) error {
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		case <-wake:
		}
		for {
			rows, err := st.ClaimOutbox(ctx, -1, 500)
			if err != nil {
				log.Warn("claim outbox", "err", err)
				break
			}
			if len(rows) == 0 {
				break
			}
			var sent []int64
			for _, row := range rows {
				if err := b.ProduceSync(ctx, bus.Keyed(row.Topic, row.Key, row.Payload)); err != nil {
					log.Warn("publish outbox row", "id", row.ID, "err", err)
					continue // claim expires; retried later
				}
				sent = append(sent, row.ID)
				relayLag.Observe(time.Since(row.CreatedAt).Seconds())
			}
			if err := st.DeleteOutbox(ctx, sent); err != nil {
				log.Warn("delete outbox rows", "err", err)
			}
			if len(rows) < 500 {
				break
			}
		}
	}
}
