// Package sim simulates an execution venue: a correlated price process that
// publishes market data, and a matching engine that turns accepted orders
// into fills.
package sim

import (
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/market"
)

// marketBeta is how much of each underlying's variance comes from a common
// crypto-wide factor; crypto majors are highly correlated.
const marketBeta = 0.8

const secondsPerYear = 365 * 24 * 3600

// Prices evolves one geometric Brownian motion per underlying, driven by a
// shared market factor plus idiosyncratic noise, and derives instrument
// marks from it (perps track the underlying, spot adds a tiny basis).
type Prices struct {
	mu          sync.Mutex
	rng         *rand.Rand
	reg         *domain.Registry
	underlyings []string
	level       map[string]float64
	vol         map[string]float64
	marks       *market.Marks
	seq         int64
}

// NewPrices seeds every underlying at its instruments' reference price.
func NewPrices(reg *domain.Registry, marks *market.Marks, seed uint64) *Prices {
	p := &Prices{
		rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)), reg: reg,
		level: map[string]float64{}, vol: map[string]float64{}, marks: marks,
	}
	for _, in := range reg.All() {
		u := underlying(in)
		if _, ok := p.level[u]; !ok {
			p.underlyings = append(p.underlyings, u)
			p.level[u] = in.RefPrice.Float()
			p.vol[u] = in.AnnualVol
		}
	}
	p.publishLocked()
	return p
}

func underlying(in *domain.Instrument) string {
	if in.Underlying != "" {
		return in.Underlying
	}
	return in.Symbol
}

// Step advances every price by dt and updates the marks.
func (p *Prices) Step(dt time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	years := dt.Seconds() / secondsPerYear
	common := p.rng.NormFloat64()
	for _, u := range p.underlyings {
		z := marketBeta*common + math.Sqrt(1-marketBeta*marketBeta)*p.rng.NormFloat64()
		sigma := p.vol[u]
		p.level[u] *= math.Exp(-0.5*sigma*sigma*years + sigma*math.Sqrt(years)*z)
	}
	p.publishLocked()
}

// Shock moves an underlying by pct percent instantly (e.g. -20 for a crash).
func (p *Prices) Shock(u string, pct float64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.level[u]; !ok {
		return false
	}
	p.level[u] *= 1 + pct/100
	p.publishLocked()
	return true
}

func (p *Prices) publishLocked() {
	p.seq++
	for _, in := range p.reg.All() {
		px := p.level[underlying(in)]
		if in.Kind == domain.Spot {
			px *= 1 + 0.0001*p.rng.NormFloat64()
		}
		mark := domain.FromFloat(px)
		if in.TickSize > 0 {
			mark = mark / in.TickSize * in.TickSize
		}
		if mark <= 0 {
			mark = max(in.TickSize, 1)
		}
		p.marks.Set(in.ID, mark)
	}
}

// Seq returns the tick sequence number.
func (p *Prices) Seq() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seq
}

// Levels returns the current underlying prices.
func (p *Prices) Levels() map[string]float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]float64, len(p.level))
	for k, v := range p.level {
		out[k] = v
	}
	return out
}
