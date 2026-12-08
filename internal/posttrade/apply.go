package posttrade

import (
	"errors"
	"fmt"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ledger"
)

// ErrPoison marks records that can never be processed.
var ErrPoison = errors.New("poison record")

// Applied describes what ApplyLedgerEvent did.
type Applied struct {
	Account *ledger.Account // nil for records that touch no account
	Fill    *ledger.Fill    // set for fills
	Changed bool            // false when the record was already applied
}

// ApplyLedgerEvent is the single definition of how an account.events record
// changes ledger state. The engine and the replay verifier both call it, so
// a rebuilt read model is the same computation, not a re-implementation.
func ApplyLedgerEvent(book *ledger.Book, rec *bus.Record, env *pb.Envelope) (Applied, error) {
	reg := book.Registry()
	switch p := env.Payload.(type) {
	case *pb.Envelope_Fill:
		f := p.Fill
		inst := reg.Lookup(f.Symbol)
		side := events.SideFromPB(f.Side)
		if inst == nil || side == 0 || f.Qty <= 0 || f.AccountId == "" {
			return Applied{}, fmt.Errorf("%w: invalid fill %s (symbol %q)", ErrPoison, f.FillId, f.Symbol)
		}
		a := book.Get(f.AccountId)
		if a.Seen(rec.Partition, rec.Offset) {
			return Applied{Account: a}, nil
		}
		lf := &ledger.Fill{
			ID: f.FillId, OrderID: f.OrderId, AccountID: f.AccountId, InstrumentID: inst.ID,
			Side: side, Qty: domain.Fixed(f.Qty), Price: domain.Fixed(f.Price), Fee: domain.Fixed(f.Fee),
			Liquidation: f.Liquidation, ExecTSNanos: f.ExecTsNs,
		}
		a.ApplyFill(lf)
		a.Advance(rec.Partition, rec.Offset)
		return Applied{Account: a, Fill: lf, Changed: true}, nil
	case *pb.Envelope_Deposit:
		d := p.Deposit
		if d.AccountId == "" {
			return Applied{}, fmt.Errorf("%w: deposit without account", ErrPoison)
		}
		a := book.Get(d.AccountId)
		if a.Seen(rec.Partition, rec.Offset) {
			return Applied{Account: a}, nil
		}
		a.ApplyDeposit(domain.Fixed(d.Amount))
		a.Advance(rec.Partition, rec.Offset)
		return Applied{Account: a, Changed: true}, nil
	case *pb.Envelope_OrderClosed:
		a := book.Get(p.OrderClosed.AccountId)
		if a.Seen(rec.Partition, rec.Offset) {
			return Applied{Account: a}, nil
		}
		a.Advance(rec.Partition, rec.Offset)
		return Applied{Account: a, Changed: true}, nil
	case *pb.Envelope_Probe:
		return Applied{}, nil
	}
	return Applied{}, fmt.Errorf("%w: unexpected %s on %s", ErrPoison, env.Type, rec.Topic)
}
