package ledger

import "github.com/bulwark-rms/bulwark/internal/domain"

// Fill is the ledger's view of an execution.
type Fill struct {
	ID           string
	OrderID      string
	AccountID    string
	InstrumentID int
	Side         domain.Side
	Qty          domain.Fixed
	Price        domain.Fixed
	Fee          domain.Fixed
	Liquidation  bool
	ExecTSNanos  int64
}

// Account is the event-sourced state of one trading account.
type Account struct {
	ID      string
	Balance domain.Fixed // deposits + realized P&L - fees
	// Positions is indexed by instrument ID.
	Positions []Position
	Mode      domain.AccountMode
	// Partition and Offset record the last account.events record applied, so
	// that replaying the log is idempotent.
	Partition int32
	Offset    int64
}

// NewAccount returns an empty, active account for n instruments.
func NewAccount(id string, n int) *Account {
	return &Account{ID: id, Positions: make([]Position, n), Mode: domain.ModeActive, Offset: -1}
}

// ApplyFill books a fill and returns the realized P&L.
func (a *Account) ApplyFill(f *Fill) domain.Fixed {
	r := a.Positions[f.InstrumentID].Apply(f.Side, f.Qty, f.Price)
	a.Balance += r - f.Fee
	return r
}

// ApplyDeposit credits (or debits) collateral.
func (a *Account) ApplyDeposit(amount domain.Fixed) { a.Balance += amount }

// Seen reports whether the record at (partition, offset) was already applied.
func (a *Account) Seen(partition int32, offset int64) bool {
	return a.Partition == partition && offset <= a.Offset
}

// Advance records that the record at (partition, offset) has been applied.
func (a *Account) Advance(partition int32, offset int64) {
	a.Partition, a.Offset = partition, offset
}

// Clone returns a deep copy, used when handing state to the persistence layer.
func (a *Account) Clone() *Account {
	c := *a
	c.Positions = append([]Position(nil), a.Positions...)
	return &c
}

// Valuation is an account marked to market.
type Valuation struct {
	Equity        domain.Fixed
	UnrealizedPnL domain.Fixed
	RealizedPnL   domain.Fixed
	Gross         domain.Fixed // Σ |qty| * mark
	Net           domain.Fixed // Σ qty * mark
	InitialMargin domain.Fixed
	MaintMargin   domain.Fixed
}

// MarkFunc returns the mark price of an instrument, or 0 if none is known.
type MarkFunc func(id int) domain.Fixed

// Value marks every position to market. Positions without a mark are valued
// at their entry price, which is the conservative choice for margin.
func (a *Account) Value(reg *domain.Registry, mark MarkFunc) Valuation {
	v := Valuation{}
	for id := range a.Positions {
		p := &a.Positions[id]
		v.RealizedPnL += p.Realized
		if p.Qty == 0 {
			continue
		}
		in := reg.ByID(id)
		m := mark(id)
		if m == 0 {
			m = p.AvgPrice
		}
		upnl := p.Unrealized(m)
		notional := domain.Mul(p.Qty, m)
		v.UnrealizedPnL += upnl
		v.Net += notional
		abs := notional.Abs()
		v.Gross += abs
		v.InitialMargin += domain.Mul(abs, in.InitialMarginRate)
		v.MaintMargin += domain.Mul(abs, in.MaintMarginRate)
	}
	v.Equity = a.Balance + v.UnrealizedPnL
	return v
}
