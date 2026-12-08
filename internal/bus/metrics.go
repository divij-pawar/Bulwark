package bus

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	consumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_consumer_lag_records",
		Help: "Records between the last consumed offset and the partition high watermark.",
	}, []string{"group", "topic", "partition"})
	produceErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_produce_errors_total",
		Help: "Asynchronous produce failures.",
	}, []string{"topic"})
	recordsConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_records_consumed_total",
		Help: "Records delivered to handlers.",
	}, []string{"group", "topic"})
)
