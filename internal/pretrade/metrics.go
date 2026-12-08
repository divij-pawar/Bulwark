package pretrade

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
)

var (
	decisions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_gateway_decisions_total",
		Help: "Pre-trade decisions by result and reject reason.",
	}, []string{"result", "reason"})
	checkDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "bulwark_gateway_check_duration_seconds",
		Help: "Time spent in the pre-trade pipeline (excludes network).",
		Buckets: []float64{
			1e-6, 2e-6, 5e-6, 10e-6, 20e-6, 50e-6, 100e-6, 250e-6, 500e-6, 1e-3, 5e-3,
		},
	})
	controlLag = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "bulwark_gateway_control_propagation_seconds",
		Help:    "Delay between a control event being produced and the gateway enforcing it.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	}, []string{"kind"})
	accountsGauge = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "bulwark_gateway_accounts",
		Help: "Accounts tracked by this replica.",
	})
	reservationsExpired = promauto.NewCounter(prometheus.CounterOpts{
		Name: "bulwark_gateway_reservations_expired_total",
		Help: "Open-order reservations released by TTL because no close event arrived.",
	})
	eventsApplied = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_gateway_events_applied_total",
		Help: "Account events applied to gateway state.",
	}, []string{"type"})
	publishFailures = promauto.NewCounter(prometheus.CounterOpts{
		Name: "bulwark_gateway_publish_failures_total",
		Help: "Accepted orders whose publication to the event log failed.",
	})
)

// Pre-resolved counters: WithLabelValues on every decision would cost a
// map lookup and allocation on the hot path.
var (
	acceptedCounter = decisions.WithLabelValues("accepted", "none")
	rejectCounters  = func() map[pb.RejectReason]prometheus.Counter {
		m := map[pb.RejectReason]prometheus.Counter{}
		for v, name := range pb.RejectReason_name {
			if v != 0 {
				m[pb.RejectReason(v)] = decisions.WithLabelValues("rejected", reasonLabel(name))
			}
		}
		return m
	}()
)

func reasonLabel(enumName string) string {
	const prefix = "REJECT_REASON_"
	b := []byte(enumName[len(prefix):])
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}
