// Package costsim compares autoscaled and statically provisioned engine
// replicas over a 24-hour traffic profile. It is a simulation: the traffic
// curve is synthetic (a diurnal cycle plus volatility bursts) and per-replica
// capacity comes from a measured benchmark passed in by the caller. Results
// are reported as simulated, never as observed cloud spend.
package costsim

import (
	"math"
	"math/rand/v2"
)

// Options configures a simulation.
type Options struct {
	// CapacityPerReplica is sustained fills/s one replica handles (measured).
	CapacityPerReplica float64
	// PeakRate is the busiest minute of the day in fills/s.
	PeakRate float64
	// TroughRatio is the quietest hour as a fraction of the peak.
	TroughRatio float64
	// Bursts is the number of volatility spikes during the day.
	Bursts int
	// TargetUtilization is the autoscaler's per-replica target (e.g. 0.7).
	TargetUtilization float64
	// StaticHeadroom over peak for static provisioning (e.g. 1.3).
	StaticHeadroom float64
	MinReplicas    int
	MaxReplicas    int
	// ScaleUpDelaySec is the time from decision to a ready replica.
	ScaleUpDelaySec int
	// ScaleDownStabilizationSec is how long load must stay low before
	// scaling in (prevents flapping).
	ScaleDownStabilizationSec int
	// PricePerReplicaHour in USD.
	PricePerReplicaHour float64
	// LagSLOSec is the backlog (in seconds of traffic) considered an SLO miss.
	LagSLOSec float64
	Seed      uint64
}

// Defaults are documented in docs/benchmarks.md.
func Defaults() Options {
	return Options{
		TroughRatio: 0.2, Bursts: 6, TargetUtilization: 0.7, StaticHeadroom: 1.3,
		MinReplicas: 2, MaxReplicas: 24, ScaleUpDelaySec: 45, ScaleDownStabilizationSec: 300,
		PricePerReplicaHour: 0.17, LagSLOSec: 5, Seed: 1,
	}
}

// Result summarizes a simulation.
type Result struct {
	StaticReplicas     int     `json:"static_replicas"`
	StaticReplicaHours float64 `json:"static_replica_hours"`
	AutoReplicaHours   float64 `json:"auto_replica_hours"`
	StaticCostUSD      float64 `json:"static_cost_usd_per_day"`
	AutoCostUSD        float64 `json:"auto_cost_usd_per_day"`
	SavingsPct         float64 `json:"savings_pct"`
	AutoAvgReplicas    float64 `json:"auto_avg_replicas"`
	AutoMaxReplicas    int     `json:"auto_max_replicas"`
	ScaleEvents        int     `json:"scale_events"`
	SLOMissMinutes     float64 `json:"slo_miss_minutes"`
	MaxBacklogSec      float64 `json:"max_backlog_sec"`
	StaticUtilization  float64 `json:"static_avg_utilization"`
	AutoUtilization    float64 `json:"auto_avg_utilization"`
	Timeline           []Point `json:"timeline_5min"`
}

// Point is a 5-minute sample for plotting.
type Point struct {
	Minute   int     `json:"minute"`
	Rate     float64 `json:"rate"`
	Replicas int     `json:"replicas"`
	Backlog  float64 `json:"backlog_records"`
}

// Profile returns the arrival rate (fills/s) for each second of a day.
func Profile(o Options) []float64 {
	const day = 86400
	rng := rand.New(rand.NewPCG(o.Seed, o.Seed*31+7))
	rate := make([]float64, day)
	type burst struct{ at, dur, mult float64 }
	var bursts []burst
	for range o.Bursts {
		bursts = append(bursts, burst{at: rng.Float64() * day, dur: 300 + rng.Float64()*1500, mult: 1.5 + rng.Float64()*1.5})
	}
	base := o.PeakRate / 2.2 // bursts on top of the diurnal peak reach PeakRate
	for s := range day {
		h := float64(s) / 3600
		// Two humps: Asia open (~02:00 UTC) and US open (~14:30 UTC).
		d := 0.55*bump(h, 2, 3) + 1.0*bump(h, 14.5, 3)
		r := base * (o.TroughRatio + (1-o.TroughRatio)*math.Min(1, d))
		for _, b := range bursts {
			if x := float64(s) - b.at; x >= 0 && x < b.dur {
				r *= 1 + (b.mult-1)*math.Exp(-x/(b.dur/3))
			}
		}
		rate[s] = r * (1 + 0.05*rng.NormFloat64())
	}
	// Normalize so the busiest second equals PeakRate.
	peak := 0.0
	for _, r := range rate {
		peak = math.Max(peak, r)
	}
	for i := range rate {
		rate[i] = math.Max(0, rate[i]*o.PeakRate/peak)
	}
	return rate
}

func bump(h, center, width float64) float64 {
	d := math.Abs(h - center)
	d = math.Min(d, 24-d)
	return math.Exp(-(d * d) / (2 * width * width))
}

// Run simulates both policies over the profile.
func Run(o Options) Result {
	rate := Profile(o)
	var res Result
	peak := 0.0
	for _, r := range rate {
		peak = math.Max(peak, r)
	}
	res.StaticReplicas = max(o.MinReplicas, int(math.Ceil(peak*o.StaticHeadroom/o.CapacityPerReplica)))
	res.StaticReplicaHours = float64(res.StaticReplicas) * 24
	var staticUtil float64

	// Autoscaled: a KEDA-style controller evaluated every 15s on observed
	// arrival rate plus backlog, with scale-up delay and scale-down
	// stabilization.
	replicas := o.MinReplicas
	pending := []struct{ at, n int }{}
	var backlog, replicaSeconds, autoUtil float64
	lowSince := -1
	for s, r := range rate {
		// Replicas whose start-up finished.
		for len(pending) > 0 && pending[0].at <= s {
			replicas = max(replicas, pending[0].n)
			pending = pending[1:]
		}
		capacity := float64(replicas) * o.CapacityPerReplica
		backlog = math.Max(0, backlog+r-capacity)
		replicaSeconds += float64(replicas)
		autoUtil += math.Min(1, (r+math.Min(backlog, capacity))/capacity)
		staticUtil += math.Min(1, r/(float64(res.StaticReplicas)*o.CapacityPerReplica))
		if backlog/math.Max(r, 1) > o.LagSLOSec {
			res.SLOMissMinutes += 1.0 / 60
		}
		res.MaxBacklogSec = math.Max(res.MaxBacklogSec, backlog/math.Max(r, 1))
		if s%300 == 0 {
			res.Timeline = append(res.Timeline, Point{Minute: s / 60, Rate: math.Round(r), Replicas: replicas, Backlog: math.Round(backlog)})
		}
		if s%15 != 0 {
			continue
		}
		// Demand includes draining the backlog within 60s.
		demand := r + backlog/60
		want := int(math.Ceil(demand / (o.CapacityPerReplica * o.TargetUtilization)))
		want = min(o.MaxReplicas, max(o.MinReplicas, want))
		switch {
		case want > replicas:
			lowSince = -1
			if len(pending) == 0 || pending[len(pending)-1].n < want {
				pending = append(pending, struct{ at, n int }{s + o.ScaleUpDelaySec, want})
				res.ScaleEvents++
			}
		case want < replicas:
			if lowSince < 0 {
				lowSince = s
			} else if s-lowSince >= o.ScaleDownStabilizationSec {
				replicas = want
				lowSince = -1
				res.ScaleEvents++
			}
		default:
			lowSince = -1
		}
		res.AutoMaxReplicas = max(res.AutoMaxReplicas, replicas)
	}
	res.AutoReplicaHours = replicaSeconds / 3600
	res.AutoAvgReplicas = replicaSeconds / float64(len(rate))
	res.StaticCostUSD = round2(res.StaticReplicaHours * o.PricePerReplicaHour)
	res.AutoCostUSD = round2(res.AutoReplicaHours * o.PricePerReplicaHour)
	res.SavingsPct = round2(100 * (1 - res.AutoReplicaHours/res.StaticReplicaHours))
	res.StaticUtilization = round2(staticUtil / float64(len(rate)))
	res.AutoUtilization = round2(autoUtil / float64(len(rate)))
	res.SLOMissMinutes = round2(res.SLOMissMinutes)
	res.MaxBacklogSec = round2(res.MaxBacklogSec)
	res.AutoReplicaHours = round2(res.AutoReplicaHours)
	res.AutoAvgReplicas = round2(res.AutoAvgReplicas)
	return res
}

func round2(f float64) float64 { return math.Round(f*100) / 100 }
