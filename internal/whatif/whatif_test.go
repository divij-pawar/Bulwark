package whatif

import (
	"errors"
	"testing"

	"github.com/bulwark-rms/bulwark/internal/config"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
)

func setup(t *testing.T) (*domain.Registry, *posttrade.VaRModel) {
	t.Helper()
	reg, err := config.Default().Registry()
	if err != nil {
		t.Fatal(err)
	}
	return reg, posttrade.NewVaRModel(reg, 0.8, 0.999)
}

var d = domain.MustParse

func TestHandComputed(t *testing.T) {
	reg, vm := setup(t)
	res, err := Evaluate(reg, vm, Request{
		Collateral: d("100000"),
		Positions:  []Position{{Symbol: "BTC-PERP", Qty: d("1"), AvgPrice: d("60000"), Mark: d("65000")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := res.Summary
	want := map[string][2]domain.Fixed{
		"equity": {s.Equity, d("105000")}, "upnl": {s.UnrealizedPnL, d("5000")},
		"gross": {s.Gross, d("65000")}, "net": {s.Net, d("65000")},
		"im": {s.InitialMargin, d("3250")}, "mm": {s.MaintMargin, d("1625")},
		"free": {s.FreeMargin, d("101750")},
	}
	for k, v := range want {
		if v[0] != v[1] {
			t.Errorf("%s = %s, want %s", k, v[0], v[1])
		}
	}
	if s.MarginCall || res.MarginCallAt.Down != nil || res.MarginCallAt.Up != nil {
		t.Errorf("well-collateralized long flagged: %+v %+v", s, res.MarginCallAt)
	}
	if len(res.Positions) != 1 || res.Positions[0].InitialMargin != d("3250") {
		t.Errorf("positions: %+v", res.Positions)
	}
	if len(res.Stress) != len(StressShocks) {
		t.Errorf("stress rows: %d", len(res.Stress))
	}
}

func TestMarginCallBoundary(t *testing.T) {
	reg, vm := setup(t)
	req := Request{Collateral: d("5000"), Positions: []Position{{Symbol: "BTC-PERP", Qty: d("1")}}}
	res, err := Evaluate(reg, vm, req)
	if err != nil {
		t.Fatal(err)
	}
	down := res.MarginCallAt.Down
	// Equity 5000 + 65000(k-1) falls below MM 1625k at k = 60000/63375.
	if down == nil || *down > -5.3 || *down < -5.35 {
		t.Fatalf("down = %v, want about -5.33", down)
	}
	if res.MarginCallAt.Up != nil {
		t.Errorf("a long cannot be margin-called by rising prices: %v", *res.MarginCallAt.Up)
	}
	at := func(pct float64) bool {
		r := req
		r.Shocks = map[string]float64{"BTC": pct}
		out, err := Evaluate(reg, vm, r)
		if err != nil {
			t.Fatal(err)
		}
		return out.Shocked.MarginCall
	}
	if !at(*down) || at(*down+0.02) {
		t.Errorf("margin call does not flip at %v%%", *down)
	}
}

func TestHedgeCutsVaR(t *testing.T) {
	reg, vm := setup(t)
	naked, err := Evaluate(reg, vm, Request{Collateral: d("100000"), Positions: []Position{{Symbol: "BTC-USD", Qty: d("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	hedged, err := Evaluate(reg, vm, Request{Collateral: d("100000"), Positions: []Position{
		{Symbol: "BTC-USD", Qty: d("1")}, {Symbol: "BTC-PERP", Qty: d("-1")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if naked.Summary.VaR99 <= 0 || hedged.Summary.VaR99*100 > naked.Summary.VaR99 {
		t.Errorf("VaR99 naked %s, hedged %s", naked.Summary.VaR99, hedged.Summary.VaR99)
	}
}

func TestMatchesEngineCode(t *testing.T) {
	reg, vm := setup(t)
	req := Request{Collateral: d("25000"), Positions: []Position{
		{Symbol: "ETH-PERP", Qty: d("-10"), AvgPrice: d("3000")},
		{Symbol: "SOL-PERP", Qty: d("200"), AvgPrice: d("140"), Mark: d("155")},
	}}
	res, err := Evaluate(reg, vm, req)
	if err != nil {
		t.Fatal(err)
	}
	a := ledger.NewAccount("x", reg.Len())
	a.Balance = d("25000")
	eth, sol := reg.Lookup("ETH-PERP"), reg.Lookup("SOL-PERP")
	a.Positions[eth.ID] = ledger.Position{Qty: d("-10"), AvgPrice: d("3000")}
	a.Positions[sol.ID] = ledger.Position{Qty: d("200"), AvgPrice: d("140")}
	marks := map[int]domain.Fixed{eth.ID: eth.RefPrice, sol.ID: d("155")}
	v := a.Value(reg, func(id int) domain.Fixed { return marks[id] })
	expo := make([]float64, reg.Len())
	expo[eth.ID] = domain.Mul(d("-10"), eth.RefPrice).Float()
	expo[sol.ID] = domain.Mul(d("200"), d("155")).Float()
	_, v99 := vm.VaR(expo)
	s := res.Summary
	if s.Equity != v.Equity || s.InitialMargin != v.InitialMargin || s.MaintMargin != v.MaintMargin || s.Net != v.Net {
		t.Errorf("valuation differs: %+v vs %+v", s, v)
	}
	if s.VaR99 != domain.FromFloat(v99) {
		t.Errorf("VaR99 %s, engine model %v", s.VaR99, v99)
	}
}

func TestRejects(t *testing.T) {
	reg, vm := setup(t)
	for name, req := range map[string]Request{
		"unknown":    {Positions: []Position{{Symbol: "NOPE-PERP", Qty: d("1")}}},
		"spot short": {Positions: []Position{{Symbol: "ETH-USD", Qty: d("-1")}}},
		"duplicate":  {Positions: []Position{{Symbol: "BTC-PERP", Qty: d("1")}, {Symbol: "BTC-PERP", Qty: d("1")}}},
		"negative":   {Collateral: d("-1")},
		"shock":      {Shocks: map[string]float64{"BTC": -100}},
	} {
		if _, err := Evaluate(reg, vm, req); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
