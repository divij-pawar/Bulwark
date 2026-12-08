// Package ledger holds account state derived from the account.events log:
// cash balance, positions, average entry prices and realized P&L. It is the
// one place position math lives; the gateway and the engine both embed it so
// they can never disagree about what a fill does to an account.
package ledger

import "github.com/bulwark-rms/bulwark/internal/domain"

// Position is a signed position in one instrument.
type Position struct {
	Qty      domain.Fixed // >0 long, <0 short
	AvgPrice domain.Fixed // volume-weighted entry price of the open quantity
	Realized domain.Fixed // cumulative realized P&L
}

// Apply books a fill and returns the realized P&L it produced.
//
// Increasing a position moves the average price; reducing realizes P&L
// against the average and leaves it unchanged; crossing through zero closes
// the old position and opens the remainder at the fill price.
func (p *Position) Apply(side domain.Side, qty, price domain.Fixed) domain.Fixed {
	signed := qty
	if side == domain.Sell {
		signed = -qty
	}
	if p.Qty == 0 || (p.Qty > 0) == (signed > 0) {
		held := p.Qty.Abs()
		total := held + qty
		p.AvgPrice = domain.Div(domain.Mul(held, p.AvgPrice)+domain.Mul(qty, price), total)
		p.Qty += signed
		return 0
	}

	closing := min(qty, p.Qty.Abs())
	realized := domain.Mul(closing, price-p.AvgPrice)
	if p.Qty < 0 {
		realized = -realized
	}
	p.Qty += signed
	switch {
	case p.Qty == 0:
		p.AvgPrice = 0
	case (p.Qty > 0) == (signed > 0):
		// Flipped through zero: the remainder is a fresh position.
		p.AvgPrice = price
	}
	p.Realized += realized
	return realized
}

// Unrealized is the mark-to-market P&L of the open quantity.
func (p *Position) Unrealized(mark domain.Fixed) domain.Fixed {
	if p.Qty == 0 || mark == 0 {
		return 0
	}
	return domain.Mul(p.Qty, mark-p.AvgPrice)
}
