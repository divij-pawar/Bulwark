package posttrade

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/market"
)

// One-tailed normal quantiles.
const (
	z95 = 1.6448536269514722
	z99 = 2.3263478740408408
)

// VaRModel estimates a 1-day covariance matrix of instrument returns with
// an exponentially weighted moving average (RiskMetrics style), sampled
// from live marks. Portfolio VaR is parametric: z * sqrt(xᵀ Σ x) for
// notional exposures x.
//
// It starts from a prior built from configured annual vols and a single
// market-factor correlation, so VaR is meaningful before any data arrives.
type VaRModel struct {
	n      int
	lambda float64
	cov    atomic.Pointer[[]float64] // n*n, daily variance units

	mu     sync.Mutex // guards sampling state
	last   []float64
	lastAt time.Time
	work   []float64
}

// NewVaRModel builds the prior: daily vol from annual vol, correlation 1
// within an underlying and beta² across underlyings.
func NewVaRModel(reg *domain.Registry, beta, lambda float64) *VaRModel {
	n := reg.Len()
	m := &VaRModel{n: n, lambda: lambda, last: make([]float64, n)}
	cov := make([]float64, n*n)
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			a, b := reg.ByID(i), reg.ByID(j)
			si := a.AnnualVol / math.Sqrt(365)
			sj := b.AnnualVol / math.Sqrt(365)
			rho := beta * beta
			if underlying(a) == underlying(b) {
				rho = 1
			}
			cov[i*n+j] = rho * si * sj
		}
	}
	m.cov.Store(&cov)
	m.work = make([]float64, n*n)
	return m
}

func underlying(in *domain.Instrument) string {
	if in.Underlying != "" {
		return in.Underlying
	}
	return in.Symbol
}

// Sample folds the returns since the previous sample into the covariance.
// Call it on a fixed cadence (e.g. every second) from one goroutine.
func (m *VaRModel) Sample(marks *market.Marks, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	px := make([]float64, m.n)
	for i := range px {
		px[i] = marks.Get(i).Float()
	}
	if m.lastAt.IsZero() {
		copy(m.last, px)
		m.lastAt = now
		return
	}
	dt := now.Sub(m.lastAt).Seconds()
	if dt <= 0 {
		return
	}
	r := make([]float64, m.n)
	for i := range r {
		if px[i] > 0 && m.last[i] > 0 {
			r[i] = math.Log(px[i] / m.last[i])
		}
	}
	scale := 86400 / dt // annualize the sample variance to one day
	cur := *m.cov.Load()
	next := make([]float64, len(cur))
	for i := 0; i < m.n; i++ {
		for j := 0; j < m.n; j++ {
			k := i*m.n + j
			next[k] = m.lambda*cur[k] + (1-m.lambda)*r[i]*r[j]*scale
		}
	}
	m.cov.Store(&next)
	copy(m.last, px)
	m.lastAt = now
}

// VaR returns 1-day 95% and 99% VaR for notional exposures by instrument.
func (m *VaRModel) VaR(exposure []float64) (var95, var99 float64) {
	cov := *m.cov.Load()
	var q float64
	for i := 0; i < m.n; i++ {
		if exposure[i] == 0 {
			continue
		}
		row := cov[i*m.n : (i+1)*m.n]
		var s float64
		for j := 0; j < m.n; j++ {
			s += row[j] * exposure[j]
		}
		q += exposure[i] * s
	}
	if q <= 0 {
		return 0, 0
	}
	sd := math.Sqrt(q)
	return z95 * sd, z99 * sd
}

// DailyVol returns the model's current daily volatility of an instrument.
func (m *VaRModel) DailyVol(id int) float64 {
	cov := *m.cov.Load()
	return math.Sqrt(cov[id*m.n+id])
}
