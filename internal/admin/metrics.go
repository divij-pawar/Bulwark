package admin

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var relayLag = promauto.NewHistogram(prometheus.HistogramOpts{
	Name:    "bulwark_admin_outbox_relay_seconds",
	Help:    "Delay from an admin change committing to its event being published.",
	Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
})
