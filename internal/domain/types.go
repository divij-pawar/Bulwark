package domain

import "fmt"

// Side is +1 for buys and -1 for sells so that signed quantity is qty*side.
type Side int8

const (
	Buy  Side = 1
	Sell Side = -1
)

func (s Side) String() string {
	if s == Buy {
		return "buy"
	}
	return "sell"
}

// Kind distinguishes fully funded spot from leveraged perpetuals.
type Kind uint8

const (
	Spot Kind = iota + 1
	Perp
)

func (k Kind) String() string {
	if k == Spot {
		return "spot"
	}
	return "perp"
}

// ParseKind parses "spot" or "perp".
func ParseKind(s string) (Kind, error) {
	switch s {
	case "spot":
		return Spot, nil
	case "perp":
		return Perp, nil
	}
	return 0, fmt.Errorf("unknown instrument kind %q", s)
}

// Instrument is static reference data. ID is a dense index used for
// slice-based lookups on the hot path.
type Instrument struct {
	ID         int
	Symbol     string
	Underlying string
	Kind       Kind
	// InitialMarginRate is the fraction of notional that must be posted to
	// open a position (1.0 for spot, i.e. no leverage).
	InitialMarginRate Fixed
	// MaintMarginRate is the fraction below which the account is liquidated.
	MaintMarginRate Fixed
	LotSize         Fixed
	TickSize        Fixed
	// RefPrice seeds the simulator and bounds the first price band check.
	RefPrice Fixed
	// AnnualVol seeds the simulator's price process.
	AnnualVol float64
}

// Registry is an immutable set of instruments. Safe for concurrent reads.
type Registry struct {
	list     []*Instrument
	bySymbol map[string]*Instrument
}

// NewRegistry assigns dense IDs in the given order.
func NewRegistry(instruments []Instrument) (*Registry, error) {
	if len(instruments) > 64 {
		// Position change tracking uses a 64-bit mask per account.
		return nil, fmt.Errorf("at most 64 instruments are supported, got %d", len(instruments))
	}
	r := &Registry{bySymbol: make(map[string]*Instrument, len(instruments))}
	for i := range instruments {
		in := instruments[i]
		in.ID = i
		if in.Symbol == "" {
			return nil, fmt.Errorf("instrument %d has no symbol", i)
		}
		if _, dup := r.bySymbol[in.Symbol]; dup {
			return nil, fmt.Errorf("duplicate instrument %s", in.Symbol)
		}
		if in.InitialMarginRate <= 0 || in.MaintMarginRate <= 0 || in.MaintMarginRate > in.InitialMarginRate {
			return nil, fmt.Errorf("instrument %s: need 0 < maint margin <= initial margin", in.Symbol)
		}
		r.list = append(r.list, &in)
		r.bySymbol[in.Symbol] = &in
	}
	return r, nil
}

// Lookup returns the instrument for symbol, or nil.
func (r *Registry) Lookup(symbol string) *Instrument { return r.bySymbol[symbol] }

// ByID returns the instrument with the given dense ID.
func (r *Registry) ByID(id int) *Instrument { return r.list[id] }

// Len is the number of instruments.
func (r *Registry) Len() int { return len(r.list) }

// All returns the instruments in ID order.
func (r *Registry) All() []*Instrument { return r.list }

// Limits are per-account risk limits. Zero means "no limit" for every field.
type Limits struct {
	MaxOrderQty         Fixed `json:"max_order_qty"`
	MaxOrderNotional    Fixed `json:"max_order_notional"`
	MaxPositionNotional Fixed `json:"max_position_notional"`
	MaxGrossNotional    Fixed `json:"max_gross_notional"`
	MaxNetNotional      Fixed `json:"max_net_notional"`
	MaxVaR99            Fixed `json:"max_var_99"`
	OrdersPerSecond     int32 `json:"orders_per_second"`
	OrderBurst          int32 `json:"order_burst"`
	PriceBandBps        int32 `json:"price_band_bps"`
}

// AccountMode controls which orders an account may place.
type AccountMode uint8

const (
	ModeActive AccountMode = iota + 1
	ModeReduceOnly
	ModeKilled
)

func (m AccountMode) String() string {
	switch m {
	case ModeReduceOnly:
		return "reduce_only"
	case ModeKilled:
		return "killed"
	}
	return "active"
}
