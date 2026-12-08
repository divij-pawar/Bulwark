package pretrade

import (
	"context"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/events"
)

type pubItem struct {
	order       *pb.Order
	traceParent string
}

// publisher encodes and produces accepted orders off the decision path.
// Orders for one account always use the same lane, preserving per-account
// order on the wire. A full lane blocks the caller, which is the
// backpressure signal (it shows up as decision latency).
type publisher struct {
	lanes []chan pubItem
	bus   bus.Bus
	done  func(error)
}

func newPublisher(b bus.Bus, lanes, depth int, done func(error)) *publisher {
	p := &publisher{bus: b, done: done}
	for range lanes {
		p.lanes = append(p.lanes, make(chan pubItem, depth))
	}
	return p
}

func (p *publisher) run(ctx context.Context) {
	for _, lane := range p.lanes {
		go func() {
			for it := range lane {
				payload := events.Marshal(&pb.OrderAccepted{Order: it.order}, events.Meta{
					CorrelationID: it.order.OrderId,
					TraceParent:   it.traceParent,
				})
				p.bus.Produce(ctx, bus.Keyed(bus.TopicOrders, it.order.AccountId, payload), p.done)
			}
		}()
	}
}

func (p *publisher) enqueue(shard int, it pubItem) {
	p.lanes[shard%len(p.lanes)] <- it
}

// close drains the lanes; call after the gRPC server has stopped.
func (p *publisher) close() {
	for _, l := range p.lanes {
		close(l)
	}
}
