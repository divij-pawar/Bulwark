package posttrade

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_engine_events_total", Help: "account.events records applied, by type.",
	}, []string{"type"})
	fillToBook = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "bulwark_engine_fill_to_book_seconds",
		Help:    "Execution timestamp to the fill being applied to in-memory positions.",
		Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
	})
	fillToPersist = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "bulwark_engine_fill_to_persist_seconds",
		Help:    "Execution timestamp to the fill being durably committed to the read model.",
		Buckets: prometheus.ExponentialBuckets(0.005, 2, 14),
	})
	commitDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "bulwark_engine_commit_seconds", Help: "Read-model commit duration.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
	commitFills = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "bulwark_engine_commit_fills", Help: "Fills per commit.",
		Buckets: prometheus.ExponentialBuckets(1, 4, 10),
	})
	accountsOwned = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_engine_accounts", Help: "Accounts owned by a worker.",
	}, []string{"member"})
	partitionsOwned = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_engine_partitions", Help: "account.events partitions owned by a worker.",
	}, []string{"member"})
	breachesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_engine_breaches_total", Help: "Limit breaches opened.",
	}, []string{"type", "severity"})
	sagasTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_engine_sagas_total", Help: "Auto-deleverage saga transitions.",
	}, []string{"state"})
	dlqTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "bulwark_engine_dlq_total", Help: "Records dead-lettered.",
	})
	recoverySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "bulwark_engine_partition_recovery_seconds", Help: "Time to load a partition's state on assignment.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
	})
	rebalances = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "bulwark_engine_rebalance_total", Help: "Partition assignment changes.",
	}, []string{"kind"})

	riskGross = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_gross_notional", Help: "Gross notional of accounts owned by a worker.",
	}, []string{"member"})
	riskNet = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_net_notional", Help: "Net notional of accounts owned by a worker.",
	}, []string{"member"})
	riskEquity = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_equity", Help: "Equity of accounts owned by a worker.",
	}, []string{"member"})
	riskUPnL = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_unrealized_pnl", Help: "Unrealized P&L of accounts owned by a worker.",
	}, []string{"member"})
	riskVaR99 = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_var99_sum", Help: "Sum of per-account 1-day 99% VaR.",
	}, []string{"member"})
	riskOpenBreaches = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bulwark_risk_open_breaches", Help: "Open breaches by type.",
	}, []string{"member", "type"})
	evalDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "bulwark_engine_mtm_seconds", Help: "Time to mark every owned account to market.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
	})
)
