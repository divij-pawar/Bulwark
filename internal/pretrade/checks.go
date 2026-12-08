package pretrade

import (
	"fmt"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
)

// checkCtx is the per-order input to the pipeline. It lives on the stack of
// Gateway.Check; checks must not retain it.
type checkCtx struct {
	g        *Gateway
	st       *acctState
	limits   *domain.Limits
	inst     *domain.Instrument
	side     domain.Side
	qty      domain.Fixed
	price    domain.Fixed // limit price, or the mark for market orders
	mark     domain.Fixed
	reduce   bool // the order can only shrink an existing position
	now      int64
	notional domain.Fixed
	detail   string
}

// Check is one stage of the pre-trade pipeline. It returns
// REJECT_REASON_UNSPECIFIED to pass, or a reason to reject. Checks run in
// order and the first rejection wins.
type Check struct {
	Name string
	Fn   func(*checkCtx) pb.RejectReason
}

// DefaultPipeline orders checks cheapest-first so most rejects short-circuit
// before the exposure and margin math.
func DefaultPipeline() []Check {
	return []Check{
		{"account_mode", checkAccountMode},
		{"rate_limit", checkRateLimit},
		{"price_band", checkPriceBand},
		{"max_order_qty", checkMaxQty},
		{"max_order_notional", checkMaxNotional},
		{"spot_short", checkSpotShort},
		{"position_limit", checkPositionLimit},
		{"exposure", checkExposure},
		{"margin", checkMargin},
	}
}

func checkAccountMode(c *checkCtx) pb.RejectReason {
	switch c.st.acct.Mode {
	case domain.ModeKilled:
		return pb.RejectReason_REJECT_REASON_ACCOUNT_KILLED
	case domain.ModeReduceOnly:
		if !c.reduce {
			c.detail = "account is reduce-only"
			return pb.RejectReason_REJECT_REASON_REDUCE_ONLY
		}
	}
	return 0
}

func checkRateLimit(c *checkCtx) pb.RejectReason {
	if !c.st.bucket.take(c.now, c.limits.OrdersPerSecond, c.limits.OrderBurst) {
		return pb.RejectReason_REJECT_REASON_RATE_LIMITED
	}
	return 0
}

// checkPriceBand is the fat-finger check: limit prices must sit within
// PriceBandBps of the mark.
func checkPriceBand(c *checkCtx) pb.RejectReason {
	if c.limits.PriceBandBps <= 0 || c.price == c.mark {
		return 0
	}
	band := domain.MulBps(c.mark, c.limits.PriceBandBps)
	if (c.price - c.mark).Abs() > band {
		c.detail = fmt.Sprintf("price %s outside %d bps of mark %s", c.price, c.limits.PriceBandBps, c.mark)
		return pb.RejectReason_REJECT_REASON_PRICE_BAND
	}
	return 0
}

func checkMaxQty(c *checkCtx) pb.RejectReason {
	if c.limits.MaxOrderQty > 0 && c.qty > c.limits.MaxOrderQty {
		c.detail = fmt.Sprintf("qty %s > %s", c.qty, c.limits.MaxOrderQty)
		return pb.RejectReason_REJECT_REASON_MAX_ORDER_QTY
	}
	return 0
}

func checkMaxNotional(c *checkCtx) pb.RejectReason {
	if c.limits.MaxOrderNotional > 0 && c.notional > c.limits.MaxOrderNotional {
		c.detail = fmt.Sprintf("notional %s > %s", c.notional, c.limits.MaxOrderNotional)
		return pb.RejectReason_REJECT_REASON_MAX_ORDER_NOTIONAL
	}
	return 0
}

// checkSpotShort: spot is fully funded, so sells cannot exceed holdings net
// of sells already resting.
func checkSpotShort(c *checkCtx) pb.RejectReason {
	if c.inst.Kind != domain.Spot || c.side != domain.Sell {
		return 0
	}
	held := c.st.acct.Positions[c.inst.ID].Qty - c.st.res[c.inst.ID].sell
	if c.qty > held {
		c.detail = fmt.Sprintf("sell %s exceeds available %s", c.qty, max(held, 0))
		return pb.RejectReason_REJECT_REASON_SPOT_SHORT
	}
	return 0
}

// worstCase is the largest absolute position reachable in an instrument if
// every resting order on one side fills.
func worstCase(pos domain.Fixed, r reservation) domain.Fixed {
	return max((pos + r.buy).Abs(), (pos - r.sell).Abs())
}

// projected returns the worst-case position in the order's instrument
// before and after adding this order.
func (c *checkCtx) projected() (before, after domain.Fixed) {
	pos := c.st.acct.Positions[c.inst.ID].Qty
	r := c.st.res[c.inst.ID]
	before = worstCase(pos, r)
	if c.side == domain.Buy {
		r.buy += c.qty
	} else {
		r.sell += c.qty
	}
	return before, worstCase(pos, r)
}

func checkPositionLimit(c *checkCtx) pb.RejectReason {
	if c.limits.MaxPositionNotional <= 0 {
		return 0
	}
	before, after := c.projected()
	if after <= before {
		return 0 // risk-reducing orders are always allowed
	}
	n := domain.Mul(after, c.mark)
	if n > c.limits.MaxPositionNotional {
		c.detail = fmt.Sprintf("projected %s notional %s > %s", c.inst.Symbol, n, c.limits.MaxPositionNotional)
		return pb.RejectReason_REJECT_REASON_POSITION_LIMIT
	}
	return 0
}

// exposure sums worst-case gross and net notional across instruments,
// including this order.
func (c *checkCtx) exposure() (gross, netLong, netShort domain.Fixed) {
	g := c.g
	for id := range c.st.acct.Positions {
		pos := c.st.acct.Positions[id].Qty
		r := c.st.res[id]
		if id == c.inst.ID {
			if c.side == domain.Buy {
				r.buy += c.qty
			} else {
				r.sell += c.qty
			}
		}
		if pos == 0 && r.buy == 0 && r.sell == 0 {
			continue
		}
		m := g.marks.Get(id)
		if m == 0 {
			m = c.st.acct.Positions[id].AvgPrice
		}
		gross += domain.Mul(worstCase(pos, r), m)
		netLong += domain.Mul(pos+r.buy, m)
		netShort += domain.Mul(pos-r.sell, m)
	}
	return gross, netLong, netShort
}

func checkExposure(c *checkCtx) pb.RejectReason {
	l := c.limits
	if l.MaxGrossNotional <= 0 && l.MaxNetNotional <= 0 {
		return 0
	}
	if c.reduce {
		return 0
	}
	gross, netLong, netShort := c.exposure()
	if l.MaxGrossNotional > 0 && gross > l.MaxGrossNotional {
		c.detail = fmt.Sprintf("gross %s > %s", gross, l.MaxGrossNotional)
		return pb.RejectReason_REJECT_REASON_GROSS_EXPOSURE
	}
	if l.MaxNetNotional > 0 {
		net := max(netLong.Abs(), netShort.Abs())
		if net > l.MaxNetNotional {
			c.detail = fmt.Sprintf("net %s > %s", net, l.MaxNetNotional)
			return pb.RejectReason_REJECT_REASON_NET_EXPOSURE
		}
	}
	return 0
}

// checkMargin requires equity to cover the initial margin of every
// position at its worst-case size, including this order.
func checkMargin(c *checkCtx) pb.RejectReason {
	if c.reduce {
		return 0
	}
	g := c.g
	a := c.st.acct
	equity := a.Balance
	var required domain.Fixed
	for id := range a.Positions {
		p := &a.Positions[id]
		r := c.st.res[id]
		if id == c.inst.ID {
			if c.side == domain.Buy {
				r.buy += c.qty
			} else {
				r.sell += c.qty
			}
		}
		if p.Qty == 0 && r.buy == 0 && r.sell == 0 {
			continue
		}
		m := g.marks.Get(id)
		if m == 0 {
			m = p.AvgPrice
		}
		equity += p.Unrealized(m)
		required += domain.Mul(domain.Mul(worstCase(p.Qty, r), m), g.reg.ByID(id).InitialMarginRate)
	}
	// A buy limit above the mark would pay more than the mark; charge it.
	if c.side == domain.Buy && c.price > c.mark {
		required += domain.Mul(c.qty, c.price-c.mark)
	}
	if required > equity {
		c.detail = fmt.Sprintf("initial margin %s > equity %s", required, equity)
		return pb.RejectReason_REJECT_REASON_INSUFFICIENT_MARGIN
	}
	return 0
}
