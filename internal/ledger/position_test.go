package ledger

import (
	"math/rand/v2"
	"testing"

	"github.com/bulwark-rms/bulwark/internal/domain"
)

var f = domain.MustParse

func TestPositionApply(t *testing.T) {
	type step struct {
		side             domain.Side
		qty, price       string
		wantQty, wantAvg string
		wantRealized     string
	}
	cases := map[string][]step{
		"open and add": {
			{domain.Buy, "1", "100", "1", "100", "0"},
			{domain.Buy, "1", "200", "2", "150", "0"},
		},
		"partial close long at profit": {
			{domain.Buy, "2", "100", "2", "100", "0"},
			{domain.Sell, "0.5", "120", "1.5", "100", "10"},
		},
		"close short at loss": {
			{domain.Sell, "3", "50", "-3", "50", "0"},
			{domain.Buy, "3", "60", "0", "0", "-30"},
		},
		"flip long to short": {
			{domain.Buy, "1", "100", "1", "100", "0"},
			{domain.Sell, "3", "90", "-2", "90", "-10"},
		},
		"flip short to long": {
			{domain.Sell, "2", "100", "-2", "100", "0"},
			{domain.Buy, "5", "80", "3", "80", "40"},
		},
	}
	for name, steps := range cases {
		t.Run(name, func(t *testing.T) {
			var p Position
			for i, s := range steps {
				r := p.Apply(s.side, f(s.qty), f(s.price))
				if p.Qty != f(s.wantQty) || p.AvgPrice != f(s.wantAvg) || r != f(s.wantRealized) {
					t.Fatalf("step %d: got qty=%s avg=%s realized=%s, want %s %s %s",
						i, p.Qty, p.AvgPrice, r, s.wantQty, s.wantAvg, s.wantRealized)
				}
			}
		})
	}
}

// Property: for any sequence of fills, balance + unrealized P&L equals the
// raw cash-flow identity  deposits - Σ(side*qty*price) - fees + qty*mark.
// Average-price truncation can only introduce a tiny bounded error.
func TestValuationCashFlowIdentity(t *testing.T) {
	reg, err := domain.NewRegistry([]domain.Instrument{{
		Symbol: "BTC-PERP", Kind: domain.Perp,
		InitialMarginRate: f("0.1"), MaintMarginRate: f("0.05"),
	}})
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(7, 11))
	for trial := range 500 {
		a := NewAccount("a", 1)
		a.ApplyDeposit(f("1000000"))
		cash := f("1000000").Float()
		var netQty float64
		n := 1 + r.IntN(60)
		for range n {
			side := domain.Buy
			if r.IntN(2) == 0 {
				side = domain.Sell
			}
			qty := domain.Fixed(1 + r.Int64N(5*domain.Scale))
			price := domain.Fixed(20_000*domain.Scale + r.Int64N(60_000*domain.Scale))
			fee := domain.Mul(domain.Mul(qty, price), f("0.0005"))
			a.ApplyFill(&Fill{Side: side, Qty: qty, Price: price, Fee: fee})
			cash -= float64(side)*qty.Float()*price.Float() + fee.Float()
			netQty += float64(side) * qty.Float()
		}
		mark := domain.Fixed(20_000*domain.Scale + r.Int64N(60_000*domain.Scale))
		v := a.Value(reg, func(int) domain.Fixed { return mark })
		want := cash + netQty*mark.Float()
		if diff := v.Equity.Float() - want; diff > 0.01*float64(n) || diff < -0.01*float64(n) {
			t.Fatalf("trial %d: equity %s, cash-flow identity %.8f (diff %.8f)", trial, v.Equity, want, diff)
		}
		if a.Positions[0].Qty.Float()-netQty > 1e-6 || netQty-a.Positions[0].Qty.Float() > 1e-6 {
			t.Fatalf("trial %d: qty %s, want %.8f", trial, a.Positions[0].Qty, netQty)
		}
	}
}

func TestValuationMargin(t *testing.T) {
	reg, _ := domain.NewRegistry([]domain.Instrument{
		{Symbol: "BTC-PERP", Kind: domain.Perp, InitialMarginRate: f("0.1"), MaintMarginRate: f("0.05")},
		{Symbol: "ETH-USD", Kind: domain.Spot, InitialMarginRate: f("1"), MaintMarginRate: f("1")},
	})
	a := NewAccount("a", 2)
	a.ApplyDeposit(f("10000"))
	a.ApplyFill(&Fill{InstrumentID: 0, Side: domain.Sell, Qty: f("1"), Price: f("50000")})
	a.ApplyFill(&Fill{InstrumentID: 1, Side: domain.Buy, Qty: f("2"), Price: f("2000")})
	marks := []domain.Fixed{f("51000"), f("2100")}
	v := a.Value(reg, func(id int) domain.Fixed { return marks[id] })
	check := func(name string, got domain.Fixed, want string) {
		t.Helper()
		if got != f(want) {
			t.Errorf("%s = %s, want %s", name, got, want)
		}
	}
	check("unrealized", v.UnrealizedPnL, "-800") // -1000 on BTC, +200 on ETH
	check("equity", v.Equity, "9200")
	check("gross", v.Gross, "55200")
	check("net", v.Net, "-46800")
	check("initial margin", v.InitialMargin, "9300") // 5100 + 4200
	check("maint margin", v.MaintMargin, "6750")     // 2550 + 4200
}

func BenchmarkPositionApply(b *testing.B) {
	var p Position
	q, px := f("0.01"), f("65000")
	for i := 0; b.Loop(); i++ {
		side := domain.Buy
		if i&1 == 1 {
			side = domain.Sell
		}
		p.Apply(side, q, px)
	}
}
