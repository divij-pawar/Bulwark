// Package config loads service configuration from an optional YAML file,
// then applies BULWARK_* environment overrides. Every field has a default so
// `bulwark demo` runs with no configuration at all.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/bulwark-rms/bulwark/internal/domain"
)

type Config struct {
	Instance    string             `yaml:"instance"`
	LogLevel    string             `yaml:"log_level"`
	Kafka       Kafka              `yaml:"kafka"`
	Postgres    Postgres           `yaml:"postgres"`
	Redis       Redis              `yaml:"redis"`
	Tracing     Tracing            `yaml:"tracing"`
	Instruments []InstrumentConfig `yaml:"instruments"`
	Limits      LimitsConfig       `yaml:"default_limits"`
	Gateway     Gateway            `yaml:"gateway"`
	Engine      Engine             `yaml:"engine"`
	Admin       Admin              `yaml:"admin"`
	Simulator   Simulator          `yaml:"simulator"`
}

type Kafka struct {
	Brokers           []string      `yaml:"brokers"`
	Partitions        int32         `yaml:"partitions"`
	ReplicationFactor int16         `yaml:"replication_factor"`
	Linger            time.Duration `yaml:"linger"`
}

type Postgres struct {
	DSN      string `yaml:"dsn"`
	MaxConns int32  `yaml:"max_conns"`
}

type Redis struct {
	Addr string `yaml:"addr"`
}

type Tracing struct {
	// OTLP gRPC endpoint, e.g. "jaeger:4317". Empty disables tracing.
	Endpoint    string  `yaml:"endpoint"`
	SampleRatio float64 `yaml:"sample_ratio"`
}

type InstrumentConfig struct {
	Symbol        string  `yaml:"symbol"`
	Underlying    string  `yaml:"underlying"`
	Kind          string  `yaml:"kind"`
	InitialMargin string  `yaml:"initial_margin"`
	MaintMargin   string  `yaml:"maint_margin"`
	LotSize       string  `yaml:"lot_size"`
	TickSize      string  `yaml:"tick_size"`
	RefPrice      string  `yaml:"ref_price"`
	AnnualVol     float64 `yaml:"annual_vol"`
}

type LimitsConfig struct {
	MaxOrderQty         string `yaml:"max_order_qty"`
	MaxOrderNotional    string `yaml:"max_order_notional"`
	MaxPositionNotional string `yaml:"max_position_notional"`
	MaxGrossNotional    string `yaml:"max_gross_notional"`
	MaxNetNotional      string `yaml:"max_net_notional"`
	MaxVaR99            string `yaml:"max_var_99"`
	OrdersPerSecond     int32  `yaml:"orders_per_second"`
	OrderBurst          int32  `yaml:"order_burst"`
	PriceBandBps        int32  `yaml:"price_band_bps"`
}

type Gateway struct {
	GRPCAddr string `yaml:"grpc_addr"`
	HTTPAddr string `yaml:"http_addr"`
	// Self is this replica's advertised address; Peers lists every replica
	// (including Self). Accounts are assigned by rendezvous hashing over Peers.
	Self   string   `yaml:"self"`
	Peers  []string `yaml:"peers"`
	Shards int      `yaml:"shards"`
	// ReservationTTL releases open-order reservations whose close event was
	// never seen, so a lost venue message cannot pin exposure forever.
	ReservationTTL  time.Duration   `yaml:"reservation_ttl"`
	DedupeWindow    int             `yaml:"dedupe_window"`
	GlobalRateLimit GlobalRateLimit `yaml:"global_rate_limit"`
}

type GlobalRateLimit struct {
	Enabled   bool `yaml:"enabled"`
	PerSecond int  `yaml:"per_second"`
	Burst     int  `yaml:"burst"`
}

type Engine struct {
	HTTPAddr         string        `yaml:"http_addr"`
	Workers          int           `yaml:"workers"`
	CommitInterval   time.Duration `yaml:"commit_interval"`
	SnapshotInterval time.Duration `yaml:"snapshot_interval"`
	VaRInterval      time.Duration `yaml:"var_interval"`
	Saga             Saga          `yaml:"saga"`
}

type Saga struct {
	// StepTimeout escalates to a kill switch if liquidation orders do not
	// close within this window.
	StepTimeout time.Duration `yaml:"step_timeout"`
	MaxAttempts int           `yaml:"max_attempts"`
	// TargetMaintRatio is the maintenance-margin/equity ratio the saga
	// deleverages down to (e.g. 0.5 = equity covers twice maintenance).
	TargetMaintRatio float64 `yaml:"target_maint_ratio"`
}

type Admin struct {
	HTTPAddr string   `yaml:"http_addr"`
	APIKeys  []APIKey `yaml:"api_keys"`
	// DebugEndpoints enables fault injection (poison records) for tests.
	DebugEndpoints bool `yaml:"debug_endpoints"`
}

type APIKey struct {
	Key  string `yaml:"key"`
	Name string `yaml:"name"`
	Role string `yaml:"role"` // "viewer" or "operator"
}

type Simulator struct {
	HTTPAddr     string        `yaml:"http_addr"`
	Workers      int           `yaml:"workers"`
	TickInterval time.Duration `yaml:"tick_interval"`
	OrderTTL     time.Duration `yaml:"order_ttl"`
	FeeBps       int32         `yaml:"fee_bps"`
	SlippageBps  int32         `yaml:"slippage_bps"`
	Seed         uint64        `yaml:"seed"`
}

// Default returns the built-in configuration.
func Default() Config {
	host, _ := os.Hostname()
	return Config{
		Instance: host,
		LogLevel: "info",
		Kafka:    Kafka{Brokers: []string{"localhost:9092"}, Partitions: 12, ReplicationFactor: 1, Linger: 2 * time.Millisecond},
		Postgres: Postgres{DSN: "postgres://bulwark:bulwark@localhost:5432/bulwark?sslmode=disable", MaxConns: 16},
		Redis:    Redis{Addr: "localhost:6379"},
		Tracing:  Tracing{SampleRatio: 0.01},
		Instruments: []InstrumentConfig{
			{Symbol: "BTC-PERP", Underlying: "BTC", Kind: "perp", InitialMargin: "0.05", MaintMargin: "0.025", LotSize: "0.0001", TickSize: "0.1", RefPrice: "65000", AnnualVol: 0.60},
			{Symbol: "ETH-PERP", Underlying: "ETH", Kind: "perp", InitialMargin: "0.05", MaintMargin: "0.025", LotSize: "0.001", TickSize: "0.01", RefPrice: "3200", AnnualVol: 0.75},
			{Symbol: "SOL-PERP", Underlying: "SOL", Kind: "perp", InitialMargin: "0.1", MaintMargin: "0.05", LotSize: "0.01", TickSize: "0.001", RefPrice: "150", AnnualVol: 1.00},
			{Symbol: "XRP-PERP", Underlying: "XRP", Kind: "perp", InitialMargin: "0.1", MaintMargin: "0.05", LotSize: "1", TickSize: "0.0001", RefPrice: "0.6", AnnualVol: 0.90},
			{Symbol: "DOGE-PERP", Underlying: "DOGE", Kind: "perp", InitialMargin: "0.1", MaintMargin: "0.05", LotSize: "1", TickSize: "0.00001", RefPrice: "0.15", AnnualVol: 1.10},
			{Symbol: "BTC-USD", Underlying: "BTC", Kind: "spot", InitialMargin: "1", MaintMargin: "1", LotSize: "0.0001", TickSize: "0.1", RefPrice: "65000", AnnualVol: 0.60},
			{Symbol: "ETH-USD", Underlying: "ETH", Kind: "spot", InitialMargin: "1", MaintMargin: "1", LotSize: "0.001", TickSize: "0.01", RefPrice: "3200", AnnualVol: 0.75},
			{Symbol: "SOL-USD", Underlying: "SOL", Kind: "spot", InitialMargin: "1", MaintMargin: "1", LotSize: "0.01", TickSize: "0.001", RefPrice: "150", AnnualVol: 1.00},
		},
		Limits: LimitsConfig{
			MaxOrderQty:         "1000000",
			MaxOrderNotional:    "1000000",
			MaxPositionNotional: "5000000",
			MaxGrossNotional:    "20000000",
			MaxNetNotional:      "10000000",
			MaxVaR99:            "2000000",
			OrdersPerSecond:     500,
			OrderBurst:          1000,
			PriceBandBps:        500,
		},
		Gateway: Gateway{
			GRPCAddr: ":7070", HTTPAddr: ":7071", Self: "localhost:7070",
			Shards: 256, ReservationTTL: 2 * time.Minute, DedupeWindow: 128,
			GlobalRateLimit: GlobalRateLimit{PerSecond: 200_000, Burst: 400_000},
		},
		Engine: Engine{
			HTTPAddr: ":7081", Workers: 4, CommitInterval: 250 * time.Millisecond,
			SnapshotInterval: time.Second, VaRInterval: time.Second,
			Saga: Saga{StepTimeout: 15 * time.Second, MaxAttempts: 3, TargetMaintRatio: 0.5},
		},
		Admin: Admin{
			HTTPAddr: ":7090", DebugEndpoints: true,
			APIKeys: []APIKey{
				{Key: "dev-operator-key", Name: "dev-operator", Role: "operator"},
				{Key: "dev-viewer-key", Name: "dev-viewer", Role: "viewer"},
			},
		},
		Simulator: Simulator{
			HTTPAddr: ":7095", Workers: 2, TickInterval: 100 * time.Millisecond, OrderTTL: 30 * time.Second,
			FeeBps: 5, SlippageBps: 2, Seed: 42,
		},
	}
}

// Load reads path (if non-empty) over the defaults and applies env overrides.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return cfg, err
		}
		if err := yaml.Unmarshal(b, &cfg); err != nil {
			return cfg, fmt.Errorf("parse %s: %w", path, err)
		}
	}
	if err := applyEnv(&cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func applyEnv(c *Config) error {
	str := func(name string, dst *string) {
		if v, ok := os.LookupEnv(name); ok {
			*dst = v
		}
	}
	list := func(name string, dst *[]string) {
		if v, ok := os.LookupEnv(name); ok && v != "" {
			*dst = strings.Split(v, ",")
		}
	}
	num := func(name string, set func(int64)) error {
		if v, ok := os.LookupEnv(name); ok && v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return fmt.Errorf("%s: %w", name, err)
			}
			set(n)
		}
		return nil
	}
	str("BULWARK_INSTANCE", &c.Instance)
	str("BULWARK_LOG_LEVEL", &c.LogLevel)
	list("BULWARK_KAFKA_BROKERS", &c.Kafka.Brokers)
	str("BULWARK_POSTGRES_DSN", &c.Postgres.DSN)
	str("BULWARK_REDIS_ADDR", &c.Redis.Addr)
	str("BULWARK_OTLP_ENDPOINT", &c.Tracing.Endpoint)
	str("BULWARK_GATEWAY_SELF", &c.Gateway.Self)
	list("BULWARK_GATEWAY_PEERS", &c.Gateway.Peers)
	if v := os.Getenv("BULWARK_GLOBAL_RATE_LIMIT"); v != "" {
		c.Gateway.GlobalRateLimit.Enabled = v == "true" || v == "1"
	}
	for _, e := range []error{
		num("BULWARK_KAFKA_PARTITIONS", func(n int64) { c.Kafka.Partitions = int32(n) }),
		num("BULWARK_KAFKA_REPLICATION", func(n int64) { c.Kafka.ReplicationFactor = int16(n) }),
		num("BULWARK_ENGINE_WORKERS", func(n int64) { c.Engine.Workers = int(n) }),
	} {
		if e != nil {
			return e
		}
	}
	if v := os.Getenv("BULWARK_TRACE_SAMPLE_RATIO"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return fmt.Errorf("BULWARK_TRACE_SAMPLE_RATIO: %w", err)
		}
		c.Tracing.SampleRatio = f
	}
	return nil
}

// Registry builds the instrument registry.
func (c Config) Registry() (*domain.Registry, error) {
	var list []domain.Instrument
	for _, ic := range c.Instruments {
		kind, err := domain.ParseKind(ic.Kind)
		if err != nil {
			return nil, err
		}
		in := domain.Instrument{Symbol: ic.Symbol, Underlying: ic.Underlying, Kind: kind, AnnualVol: ic.AnnualVol}
		for _, f := range []struct {
			s   string
			dst *domain.Fixed
		}{
			{ic.InitialMargin, &in.InitialMarginRate}, {ic.MaintMargin, &in.MaintMarginRate},
			{ic.LotSize, &in.LotSize}, {ic.TickSize, &in.TickSize}, {ic.RefPrice, &in.RefPrice},
		} {
			v, err := domain.Parse(f.s)
			if err != nil {
				return nil, fmt.Errorf("instrument %s: %w", ic.Symbol, err)
			}
			*f.dst = v
		}
		list = append(list, in)
	}
	return domain.NewRegistry(list)
}

// DefaultLimits parses the default limits.
func (c Config) DefaultLimits() (domain.Limits, error) {
	l := domain.Limits{
		OrdersPerSecond: c.Limits.OrdersPerSecond,
		OrderBurst:      c.Limits.OrderBurst,
		PriceBandBps:    c.Limits.PriceBandBps,
	}
	for _, f := range []struct {
		name, s string
		dst     *domain.Fixed
	}{
		{"max_order_qty", c.Limits.MaxOrderQty, &l.MaxOrderQty},
		{"max_order_notional", c.Limits.MaxOrderNotional, &l.MaxOrderNotional},
		{"max_position_notional", c.Limits.MaxPositionNotional, &l.MaxPositionNotional},
		{"max_gross_notional", c.Limits.MaxGrossNotional, &l.MaxGrossNotional},
		{"max_net_notional", c.Limits.MaxNetNotional, &l.MaxNetNotional},
		{"max_var_99", c.Limits.MaxVaR99, &l.MaxVaR99},
	} {
		if f.s == "" {
			continue
		}
		v, err := domain.Parse(f.s)
		if err != nil {
			return l, fmt.Errorf("default_limits.%s: %w", f.name, err)
		}
		*f.dst = v
	}
	return l, nil
}
