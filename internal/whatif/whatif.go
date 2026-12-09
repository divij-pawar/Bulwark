// Package whatif values a hypothetical portfolio with the engine's own risk
// code: ledger valuation for equity and margin, and the engine's VaR model.
// Nothing here touches the bus or the store, so it can answer "what would the
// risk be if…" for an account that does not exist.
package whatif

import (
	"errors"
	"fmt"
	"math"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
)

// MaxPositions bounds a request; this is a calculator, not a book.
const MaxPositions = 20

// StressShocks are the uniform moves (percent, applied to every underlying)
// reported in Result.Stress.
var StressShocks = []float64{-30, -20, -10, 10, 20}

// Position is one hypothetical holding. Zero AvgPrice means "entered at the
// mark"; zero Mark means the instrument's reference price.
type Position struct {
	Symbol   string       `json:"symbol"`
	Qty      domain.Fixed `json:"qty"` // >0 long, <0 short
	AvgPrice domain.Fixed `json:"avg_price"`
	Mark     domain.Fixed `json:"mark"`
}

// Request is a portfolio plus optional per-underlying price shocks.
type Request struct {
	Collateral domain.Fixed       `json:"collateral"`
	Positions  []Position         `json:"positions"`
	Shocks     map[string]float64 `json:"shocks,omitempty"` // underlying → percent
}

// Metrics is an account marked to market, defined as the engine defines it.
type Metrics struct {
	Equity        domain.Fixed `json:"equity"`
	UnrealizedPnL domain.Fixed `json:"unrealized_pnl"`
	Gross         domain.Fixed `json:"gross_notional"`
	Net           domain.Fixed `json:"net_notional"`
	InitialMargin domain.Fixed `json:"initial_margin"`
	MaintMargin   domain.Fixed `json:"maint_margin"`
	FreeMargin    domain.Fixed `json:"free_margin"`
	Utilization   float64      `json:"maint_margin_utilization"`
	Leverage      float64      `json:"leverage"`
	VaR95         domain.Fixed `json:"var_95_1d"`
	VaR99         domain.Fixed `json:"var_99_1d"`
	MarginCall    bool         `json:"margin_call"`
}

// PositionView is one position after marking.
type PositionView struct {
	Symbol        string       `json:"symbol"`
	Underlying    string       `json:"underlying"`
	Kind          string       `json:"kind"`
	Qty           domain.Fixed `json:"qty"`
	AvgPrice      domain.Fixed `json:"avg_price"`
	Mark          domain.Fixed `json:"mark"`
	Notional      domain.Fixed `json:"notional"`
	UnrealizedPnL domain.Fixed `json:"unrealized_pnl"`
	InitialMargin domain.Fixed `json:"initial_margin"`
	MaintMargin   domain.Fixed `json:"maint_margin"`
}

// StressRow is the portfolio after a uniform move in every underlying.
type StressRow struct {
	ShockPct    float64      `json:"shock_pct"`
	Equity      domain.Fixed `json:"equity"`
	Utilization float64      `json:"maint_margin_utilization"`
	MarginCall  bool         `json:"margin_call"`
}

// MarginCallAt is the smallest uniform move (percent) down and up that puts
// the account below maintenance margin; nil means no such move.
type MarginCallAt struct {
	Down *float64 `json:"down"`
	Up   *float64 `json:"up"`
}

// Result is the full evaluation. Shocked is set only when the request
// carries non-zero shocks; Positions reflect the shocked marks if so.
type Result struct {
	Summary      Metrics        `json:"summary"`
	Shocked      *Metrics       `json:"shocked,omitempty"`
	Positions    []PositionView `json:"positions"`
	Stress       []StressRow    `json:"stress"`
	MarginCallAt MarginCallAt   `json:"margin_call_at"`
}

// ErrInvalid wraps every validation failure, so callers can map it to 400.
var ErrInvalid = errors.New("invalid portfolio")

func invalid(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, a...))
}

// portfolio is a validated request: the account plus base marks by
// instrument ID.
type portfolio struct {
	reg   *domain.Registry
	vm    *posttrade.VaRModel
	acct  *ledger.Account
	marks []domain.Fixed
}

// Evaluate values r. vm should be built once with the engine's parameters
// (posttrade.NewVaRModel(reg, 0.8, 0.999)); it is safe for concurrent use.
func Evaluate(reg *domain.Registry, vm *posttrade.VaRModel, r Request) (Result, error) {
	p, err := build(reg, vm, r)
	if err != nil {
		return Result{}, err
	}
	res := Result{Summary: p.metrics(p.marks)}
	shocked := p.marks
	if hasShock(r.Shocks) {
		shocked = p.shockBy(func(in *domain.Instrument) float64 { return r.Shocks[in.Underlying] })
		m := p.metrics(shocked)
		res.Shocked = &m
	}
	res.Positions = p.positions(shocked)
	for _, s := range StressShocks {
		m := p.metrics(p.shockAll(s))
		res.Stress = append(res.Stress, StressRow{ShockPct: s, Equity: m.Equity, Utilization: m.Utilization, MarginCall: m.MarginCall})
	}
	res.MarginCallAt = p.marginCallAt()
	return res, nil
}

func build(reg *domain.Registry, vm *posttrade.VaRModel, r Request) (*portfolio, error) {
	if r.Collateral < 0 {
		return nil, invalid("collateral must not be negative")
	}
	if len(r.Positions) > MaxPositions {
		return nil, invalid("at most %d positions", MaxPositions)
	}
	for u, s := range r.Shocks {
		if s <= -100 || s > 1000 || math.IsNaN(s) {
			return nil, invalid("shock for %s must be above -100%% and at most 1000%%", u)
		}
	}
	p := &portfolio{reg: reg, vm: vm, acct: ledger.NewAccount("whatif", reg.Len()), marks: make([]domain.Fixed, reg.Len())}
	p.acct.Balance = r.Collateral
	for _, in := range reg.All() {
		p.marks[in.ID] = in.RefPrice
	}
	seen := map[string]bool{}
	for _, pos := range r.Positions {
		in := reg.Lookup(pos.Symbol)
		switch {
		case in == nil:
			return nil, invalid("unknown instrument %q", pos.Symbol)
		case seen[pos.Symbol]:
			return nil, invalid("%s listed more than once", pos.Symbol)
		case pos.Mark < 0 || pos.AvgPrice < 0:
			return nil, invalid("%s: prices must not be negative", pos.Symbol)
		case in.Kind == domain.Spot && pos.Qty < 0:
			return nil, invalid("%s: spot cannot be held short", pos.Symbol)
		}
		seen[pos.Symbol] = true
		if pos.Mark > 0 {
			p.marks[in.ID] = pos.Mark
		}
		if pos.Qty == 0 {
			continue
		}
		avg := pos.AvgPrice
		if avg == 0 {
			avg = p.marks[in.ID]
		}
		p.acct.Positions[in.ID] = ledger.Position{Qty: pos.Qty, AvgPrice: avg}
	}
	return p, nil
}

// metrics mirrors the engine: Worker.value for valuation and VaR, the
// margin-call rule from Worker.evaluate, utilization as the admin API reports it.
func (p *portfolio) metrics(marks []domain.Fixed) Metrics {
	mark := func(id int) domain.Fixed { return marks[id] }
	v := p.acct.Value(p.reg, mark)
	expo := make([]float64, p.reg.Len())
	for id := range p.acct.Positions {
		if q := p.acct.Positions[id].Qty; q != 0 {
			expo[id] = domain.Mul(q, marks[id]).Float()
		}
	}
	v95, v99 := p.vm.VaR(expo)
	m := Metrics{
		Equity: v.Equity, UnrealizedPnL: v.UnrealizedPnL, Gross: v.Gross, Net: v.Net,
		InitialMargin: v.InitialMargin, MaintMargin: v.MaintMargin, FreeMargin: v.Equity - v.InitialMargin,
		VaR95: domain.FromFloat(v95), VaR99: domain.FromFloat(v99),
		MarginCall: v.MaintMargin > 0 && v.Equity < v.MaintMargin,
	}
	switch {
	case v.Equity > 0:
		m.Utilization = v.MaintMargin.Float() / v.Equity.Float()
		m.Leverage = v.Gross.Float() / v.Equity.Float()
	case v.MaintMargin > 0:
		m.Utilization = 999
	}
	return m
}

func (p *portfolio) positions(marks []domain.Fixed) []PositionView {
	out := []PositionView{}
	for id := range p.acct.Positions {
		pos := p.acct.Positions[id]
		if pos.Qty == 0 {
			continue
		}
		in := p.reg.ByID(id)
		notional := domain.Mul(pos.Qty, marks[id])
		out = append(out, PositionView{
			Symbol: in.Symbol, Underlying: in.Underlying, Kind: in.Kind.String(),
			Qty: pos.Qty, AvgPrice: pos.AvgPrice, Mark: marks[id], Notional: notional,
			UnrealizedPnL: pos.Unrealized(marks[id]),
			InitialMargin: domain.Mul(notional.Abs(), in.InitialMarginRate),
			MaintMargin:   domain.Mul(notional.Abs(), in.MaintMarginRate),
		})
	}
	return out
}

func (p *portfolio) shockBy(pct func(*domain.Instrument) float64) []domain.Fixed {
	out := make([]domain.Fixed, len(p.marks))
	for id, m := range p.marks {
		out[id] = domain.FromFloat(m.Float() * (1 + pct(p.reg.ByID(id))/100))
	}
	return out
}

func (p *portfolio) shockAll(pct float64) []domain.Fixed {
	return p.shockBy(func(*domain.Instrument) float64 { return pct })
}

// marginCallAt searches each direction for the first uniform move that
// triggers a margin call. With every price scaled by the same factor, equity
// and maintenance margin are both linear in that factor, so there is at most
// one crossing and bisection finds it.
func (p *portfolio) marginCallAt() MarginCallAt {
	called := func(pct float64) bool { return p.metrics(p.shockAll(pct)).MarginCall }
	if called(0) {
		zero := 0.0
		return MarginCallAt{Down: &zero, Up: &zero}
	}
	search := func(safe, limit float64) *float64 {
		if !called(limit) {
			return nil
		}
		for range 40 {
			mid := (safe + limit) / 2
			if called(mid) {
				limit = mid
			} else {
				safe = mid
			}
		}
		v := math.Round(limit*100) / 100
		return &v
	}
	return MarginCallAt{Down: search(0, -99), Up: search(0, 500)}
}

func hasShock(s map[string]float64) bool {
	for _, v := range s {
		if v != 0 {
			return true
		}
	}
	return false
}
