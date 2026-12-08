// Package e2e exercises a running Bulwark deployment through its public
// interfaces (gRPC gateway, admin API, simulator API) and times the
// control-plane paths. It works against docker compose, Kubernetes or
// `bulwark demo` alike.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/client"
	"github.com/bulwark-rms/bulwark/internal/domain"
)

// Options points the suite at a deployment.
type Options struct {
	Peers       []string
	AdminURL    string
	SimURL      string
	OperatorKey string
	Out         string
}

// Result holds measured timings in milliseconds.
type Result struct {
	Passed  int                `json:"passed"`
	Failed  int                `json:"failed"`
	Timings map[string]float64 `json:"timings_ms"`
	Steps   []Step             `json:"steps"`
}

// Step is one check.
type Step struct {
	Name   string  `json:"name"`
	OK     bool    `json:"ok"`
	Detail string  `json:"detail,omitempty"`
	Ms     float64 `json:"ms"`
}

type suite struct {
	o   Options
	c   *client.Client
	res *Result
	tag string
	seq int
}

var fx = domain.MustParse

// Run executes every check and returns an error if any failed.
func Run(ctx context.Context, o Options) (*Result, error) {
	c, err := client.Dial(o.Peers, 1)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	s := &suite{o: o, c: c, res: &Result{Timings: map[string]float64{}},
		tag: fmt.Sprintf("e2e%04d", rand.IntN(10000))}

	s.step(ctx, "services ready", s.ready)
	acct := s.tag + "-main"
	s.step(ctx, "deposit reaches the gateway", func(ctx context.Context) (string, error) { return s.fund(ctx, acct, "100000", "deposit_to_gateway") })
	s.step(ctx, "reject reasons", func(ctx context.Context) (string, error) { return s.rejects(ctx, acct) })
	s.step(ctx, "duplicate client order id", func(ctx context.Context) (string, error) { return s.duplicate(ctx, acct) })
	s.step(ctx, "account limit change is enforced", func(ctx context.Context) (string, error) { return s.limitChange(ctx, acct) })
	s.step(ctx, "symbol kill switch", func(ctx context.Context) (string, error) { return s.killSwitch(ctx, acct) })
	s.step(ctx, "read model matches fills", func(ctx context.Context) (string, error) { return s.readModel(ctx, acct) })
	s.step(ctx, "margin call triggers auto-deleverage", s.marginCall)
	s.step(ctx, "poison record is dead-lettered", s.dlq)
	s.step(ctx, "operator actions are audited", s.audit)

	fmt.Fprintf(os.Stderr, "\n%d passed, %d failed\n", s.res.Passed, s.res.Failed)
	for k, v := range s.res.Timings {
		fmt.Fprintf(os.Stderr, "  %-32s %8.1f ms\n", k, v)
	}
	if o.Out != "" {
		b, _ := json.MarshalIndent(s.res, "", "  ")
		_ = os.WriteFile(o.Out, b, 0o644)
	}
	if s.res.Failed > 0 {
		return s.res, fmt.Errorf("%d check(s) failed", s.res.Failed)
	}
	return s.res, nil
}

func (s *suite) step(ctx context.Context, name string, fn func(context.Context) (string, error)) {
	start := time.Now()
	sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	detail, err := fn(sctx)
	cancel()
	st := Step{Name: name, OK: err == nil, Detail: detail, Ms: float64(time.Since(start).Microseconds()) / 1000}
	if err != nil {
		st.Detail = err.Error()
		s.res.Failed++
		fmt.Fprintf(os.Stderr, "FAIL  %-40s %s\n", name, err)
	} else {
		s.res.Passed++
		fmt.Fprintf(os.Stderr, "ok    %-40s %s\n", name, detail)
	}
	s.res.Steps = append(s.res.Steps, st)
}

// --- helpers -----------------------------------------------------------------------

func (s *suite) admin(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequestWithContext(ctx, method, s.o.AdminURL+path, rd)
	req.Header.Set("X-API-Key", s.o.OperatorKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, bytes.TrimSpace(b))
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

func (s *suite) order(acct, sym string, side pb.Side, qty string, price string) *pb.Order {
	s.seq++
	o := &pb.Order{ClientOrderId: fmt.Sprintf("%s-%d", s.tag, s.seq), AccountId: acct, Symbol: sym, Side: side,
		Type: pb.OrderType_ORDER_TYPE_MARKET, Qty: int64(fx(qty))}
	if price != "" {
		o.Type, o.Price = pb.OrderType_ORDER_TYPE_LIMIT, int64(fx(price))
	}
	return o
}

func (s *suite) check(ctx context.Context, o *pb.Order) (*pb.Decision, error) {
	return s.c.Check(ctx, o)
}

// until polls fn every 2ms until it returns true and reports the elapsed time.
func until(ctx context.Context, fn func() (bool, error)) (time.Duration, error) {
	start := time.Now()
	for {
		ok, err := fn()
		if err != nil {
			return 0, err
		}
		if ok {
			return time.Since(start), nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("timed out after %s", time.Since(start).Round(time.Millisecond))
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func (s *suite) prices(ctx context.Context) (map[string]float64, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, s.o.SimURL+"/v1/prices", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var m map[string]float64
	return m, json.NewDecoder(resp.Body).Decode(&m)
}

func (s *suite) shock(ctx context.Context, underlying string, pct float64) error {
	b, _ := json.Marshal(map[string]any{"underlying": underlying, "pct": pct})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, s.o.SimURL+"/v1/shock", bytes.NewReader(b))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("shock: %s", resp.Status)
	}
	return nil
}

// --- checks ------------------------------------------------------------------------

func (s *suite) ready(ctx context.Context) (string, error) {
	d, err := until(ctx, func() (bool, error) {
		resp, err := http.Get(s.o.AdminURL + "/readyz")
		if err != nil {
			return false, nil
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			return false, nil
		}
		_, err = s.prices(ctx)
		return err == nil, nil
	})
	return fmt.Sprintf("in %s", d.Round(time.Millisecond)), err
}

// fund deposits and waits until the gateway accepts a small order, which
// proves the deposit travelled admin -> outbox -> log -> gateway.
func (s *suite) fund(ctx context.Context, acct, amount, timing string) (string, error) {
	start := time.Now()
	if err := s.admin(ctx, "POST", "/v1/accounts/"+acct+"/deposits", map[string]string{"amount": amount, "reference": s.tag}, nil); err != nil {
		return "", err
	}
	_, err := until(ctx, func() (bool, error) {
		d, err := s.check(ctx, s.order(acct, "ETH-PERP", pb.Side_SIDE_BUY, "0.01", ""))
		if err != nil {
			return false, err
		}
		return d.Accepted, nil
	})
	el := time.Since(start)
	s.res.Timings[timing] = ms(el)
	return fmt.Sprintf("funded %s in %.1f ms", acct, ms(el)), err
}

func (s *suite) rejects(ctx context.Context, acct string) (string, error) {
	px, err := s.prices(ctx)
	if err != nil {
		return "", err
	}
	btc := fmt.Sprintf("%.1f", px["BTC"])
	far := fmt.Sprintf("%.1f", px["BTC"]*1.3)
	cases := []struct {
		name string
		o    *pb.Order
		want pb.RejectReason
	}{
		{"fat finger", s.order(acct, "BTC-PERP", pb.Side_SIDE_BUY, "0.01", far), pb.RejectReason_REJECT_REASON_PRICE_BAND},
		{"oversize qty", s.order(acct, "DOGE-PERP", pb.Side_SIDE_BUY, "2000000", ""), pb.RejectReason_REJECT_REASON_MAX_ORDER_QTY},
		{"oversize notional", s.order(acct, "BTC-PERP", pb.Side_SIDE_BUY, "20", btc), pb.RejectReason_REJECT_REASON_MAX_ORDER_NOTIONAL},
		{"spot short", s.order(acct, "BTC-USD", pb.Side_SIDE_SELL, "0.1", ""), pb.RejectReason_REJECT_REASON_SPOT_SHORT},
		{"unknown instrument", s.order(acct, "NOPE-PERP", pb.Side_SIDE_BUY, "1", ""), pb.RejectReason_REJECT_REASON_UNKNOWN_INSTRUMENT},
		// Spot is fully funded: 2 BTC is more than the 100k balance.
		{"margin", s.order(acct, "BTC-USD", pb.Side_SIDE_BUY, "2", ""), pb.RejectReason_REJECT_REASON_INSUFFICIENT_MARGIN},
		{"reduce-only opening", func() *pb.Order {
			o := s.order(acct, "SOL-PERP", pb.Side_SIDE_BUY, "1", "")
			o.ReduceOnly = true
			return o
		}(), pb.RejectReason_REJECT_REASON_REDUCE_ONLY},
	}
	for _, c := range cases {
		d, err := s.check(ctx, c.o)
		if err != nil {
			return "", err
		}
		if d.Accepted || d.Reason != c.want {
			return "", fmt.Errorf("%s: got accepted=%v %s (%s), want %s", c.name, d.Accepted, d.Reason, d.Detail, c.want)
		}
	}
	return fmt.Sprintf("%d reasons verified", len(cases)), nil
}

func (s *suite) duplicate(ctx context.Context, acct string) (string, error) {
	o := s.order(acct, "ETH-PERP", pb.Side_SIDE_BUY, "0.01", "")
	first, err := s.check(ctx, o)
	if err != nil {
		return "", err
	}
	retry := s.order(acct, "ETH-PERP", pb.Side_SIDE_BUY, "0.01", "")
	retry.ClientOrderId = o.ClientOrderId
	second, err := s.check(ctx, retry)
	if err != nil {
		return "", err
	}
	if !second.Duplicate || second.OrderId != first.OrderId {
		return "", fmt.Errorf("retry was not deduplicated: %+v", second)
	}
	return "retry returned the original decision", nil
}

func defaultLimits() map[string]any {
	return map[string]any{
		"max_order_qty": "1000000", "max_order_notional": "1000000", "max_position_notional": "5000000",
		"max_gross_notional": "20000000", "max_net_notional": "10000000", "max_var_99": "2000000",
		"orders_per_second": 500, "order_burst": 1000, "price_band_bps": 500,
	}
}

func (s *suite) limitChange(ctx context.Context, acct string) (string, error) {
	l := defaultLimits()
	l["max_order_notional"] = "500"
	start := time.Now()
	if err := s.admin(ctx, "PUT", "/v1/limits/"+acct, l, nil); err != nil {
		return "", err
	}
	_, err := until(ctx, func() (bool, error) {
		d, err := s.check(ctx, s.order(acct, "ETH-PERP", pb.Side_SIDE_BUY, "0.5", ""))
		if err != nil {
			return false, err
		}
		return !d.Accepted && d.Reason == pb.RejectReason_REJECT_REASON_MAX_ORDER_NOTIONAL, nil
	})
	if err != nil {
		return "", err
	}
	el := time.Since(start)
	s.res.Timings["limit_change_to_enforced"] = ms(el)
	if err := s.admin(ctx, "PUT", "/v1/limits/"+acct, defaultLimits(), nil); err != nil {
		return "", err
	}
	return fmt.Sprintf("enforced %.1f ms after the API call", ms(el)), nil
}

func (s *suite) killSwitch(ctx context.Context, acct string) (string, error) {
	start := time.Now()
	if err := s.admin(ctx, "PUT", "/v1/kill-switch", map[string]any{"scope": "symbol", "symbol": "SOL-PERP", "enabled": true, "reason": s.tag}, nil); err != nil {
		return "", err
	}
	_, err := until(ctx, func() (bool, error) {
		d, err := s.check(ctx, s.order(acct, "SOL-PERP", pb.Side_SIDE_BUY, "0.1", ""))
		if err != nil {
			return false, err
		}
		return d.Reason == pb.RejectReason_REJECT_REASON_SYMBOL_KILL_SWITCH, nil
	})
	if err != nil {
		return "", err
	}
	on := time.Since(start)
	start = time.Now()
	if err := s.admin(ctx, "PUT", "/v1/kill-switch", map[string]any{"scope": "symbol", "symbol": "SOL-PERP", "enabled": false, "reason": s.tag}, nil); err != nil {
		return "", err
	}
	_, err = until(ctx, func() (bool, error) {
		d, err := s.check(ctx, s.order(acct, "SOL-PERP", pb.Side_SIDE_BUY, "0.1", ""))
		if err != nil {
			return false, err
		}
		return d.Accepted, nil
	})
	off := time.Since(start)
	s.res.Timings["kill_switch_to_enforced"] = ms(on)
	s.res.Timings["kill_switch_release"] = ms(off)
	return fmt.Sprintf("engaged in %.1f ms, released in %.1f ms", ms(on), ms(off)), err
}

type accountResp struct {
	Account struct {
		Positions []struct {
			Symbol string       `json:"symbol"`
			Qty    domain.Fixed `json:"qty"`
		} `json:"positions"`
	} `json:"account"`
}

type fillsResp struct {
	Fills []struct {
		Symbol string       `json:"symbol"`
		Side   int          `json:"side"`
		Qty    domain.Fixed `json:"qty"`
	} `json:"fills"`
}

// readModel compares persisted positions with the sum of persisted fills.
func (s *suite) readModel(ctx context.Context, acct string) (string, error) {
	var detail string
	_, err := until(ctx, func() (bool, error) {
		var a accountResp
		var f fillsResp
		if err := s.admin(ctx, "GET", "/v1/accounts/"+acct, nil, &a); err != nil {
			return false, nil
		}
		if err := s.admin(ctx, "GET", "/v1/accounts/"+acct+"/fills?limit=1000", nil, &f); err != nil {
			return false, err
		}
		sum := map[string]domain.Fixed{}
		for _, fl := range f.Fills {
			sum[fl.Symbol] += fl.Qty * domain.Fixed(fl.Side)
		}
		for _, p := range a.Account.Positions {
			if sum[p.Symbol] != p.Qty {
				return false, nil
			}
			delete(sum, p.Symbol)
		}
		for _, v := range sum {
			if v != 0 {
				return false, nil
			}
		}
		detail = fmt.Sprintf("%d fills reconcile with %d positions", len(f.Fills), len(a.Account.Positions))
		return len(f.Fills) > 0, nil
	})
	return detail, err
}

type sagasResp struct {
	Sagas []struct {
		SagaID  string `json:"saga_id"`
		State   string `json:"state"`
		Attempt int    `json:"attempt"`
		Detail  string `json:"detail"`
	} `json:"sagas"`
}

func (s *suite) marginCall(ctx context.Context) (string, error) {
	acct := s.tag + "-lev"
	if _, err := s.fund(ctx, acct, "10000", "deposit_to_gateway_lev"); err != nil {
		return "", err
	}
	px, err := s.prices(ctx)
	if err != nil {
		return "", err
	}
	// ~15x: 150k of BTC on 10k of equity. Initial margin 5% = 7.5k, fine.
	qty := domain.FromFloat(150_000 / px["BTC"])
	qty = qty / 10_000 * 10_000 // whole lots of 0.0001
	o := s.order(acct, "BTC-PERP", pb.Side_SIDE_BUY, qty.String(), "")
	d, err := s.check(ctx, o)
	if err != nil {
		return "", err
	}
	if !d.Accepted {
		return "", fmt.Errorf("leveraged entry rejected: %s %s", d.Reason, d.Detail)
	}
	if _, err := until(ctx, func() (bool, error) {
		var a accountResp
		if s.admin(ctx, "GET", "/v1/accounts/"+acct, nil, &a) != nil {
			return false, nil
		}
		for _, p := range a.Account.Positions {
			if p.Symbol == "BTC-PERP" && p.Qty >= qty {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		return "", fmt.Errorf("entry never filled: %w", err)
	}

	// -5.5%: equity falls to ~1.7k against ~3.5k maintenance margin.
	start := time.Now()
	if err := s.shock(ctx, "BTC", -5.5); err != nil {
		return "", err
	}
	defer s.shock(context.Background(), "BTC", 5.82) //nolint:errcheck // restore for other users

	var started time.Duration
	var final sagasResp
	_, err = until(ctx, func() (bool, error) {
		var r sagasResp
		if err := s.admin(ctx, "GET", "/v1/sagas?account="+acct, nil, &r); err != nil {
			return false, err
		}
		if len(r.Sagas) == 0 {
			return false, nil
		}
		if started == 0 {
			started = time.Since(start)
		}
		final = r
		return r.Sagas[0].State == "resolved" || r.Sagas[0].State == "escalated", nil
	})
	if err != nil {
		return "", err
	}
	resolved := time.Since(start)
	if final.Sagas[0].State != "resolved" {
		return "", fmt.Errorf("saga %s: %s", final.Sagas[0].State, final.Sagas[0].Detail)
	}
	s.res.Timings["shock_to_saga_started"] = ms(started)
	s.res.Timings["shock_to_saga_resolved"] = ms(resolved)

	// Back to active: the account can trade again.
	if _, err := until(ctx, func() (bool, error) {
		d, err := s.check(ctx, s.order(acct, "ETH-PERP", pb.Side_SIDE_BUY, "0.001", ""))
		return err == nil && d.Accepted, err
	}); err != nil {
		return "", fmt.Errorf("account not reactivated: %w", err)
	}
	return fmt.Sprintf("saga started %.0f ms after the shock, resolved in %.0f ms (%s)",
		ms(started), ms(resolved), final.Sagas[0].Detail), nil
}

type dlqResp struct {
	Entries []struct {
		ID    int64  `json:"id"`
		Error string `json:"error"`
	} `json:"entries"`
}

func (s *suite) dlq(ctx context.Context) (string, error) {
	var before dlqResp
	if err := s.admin(ctx, "GET", "/v1/dlq?limit=1000", nil, &before); err != nil {
		return "", err
	}
	if err := s.admin(ctx, "POST", "/v1/debug/poison", nil, nil); err != nil {
		return "", err
	}
	var after dlqResp
	_, err := until(ctx, func() (bool, error) {
		if err := s.admin(ctx, "GET", "/v1/dlq?limit=1000", nil, &after); err != nil {
			return false, err
		}
		return len(after.Entries) > len(before.Entries), nil
	})
	if err != nil {
		return "", err
	}
	return "captured: " + after.Entries[0].Error, nil
}

func (s *suite) audit(ctx context.Context) (string, error) {
	var r struct {
		Entries []struct {
			Action string `json:"action"`
			Target string `json:"target"`
		} `json:"entries"`
	}
	if err := s.admin(ctx, "GET", "/v1/audit?limit=200", nil, &r); err != nil {
		return "", err
	}
	seen := map[string]bool{}
	for _, e := range r.Entries {
		seen[e.Action] = true
	}
	for _, want := range []string{"deposit", "set_limits", "kill_switch"} {
		if !seen[want] {
			return "", fmt.Errorf("no %q entry in the audit log", want)
		}
	}
	return fmt.Sprintf("%d recent entries", len(r.Entries)), nil
}
