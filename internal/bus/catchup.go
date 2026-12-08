package bus

import (
	"context"
	"sync"
)

// CatchUp tracks progress toward a set of end offsets captured at startup,
// so a service can replay the log and only then declare itself ready.
type CatchUp struct {
	mu      sync.Mutex
	pending map[int32]int64 // partition -> offset that must be reached
	done    chan struct{}
	closed  bool
}

// NewCatchUp captures the current end offsets of topic.
func NewCatchUp(ctx context.Context, b Bus, topic string) (*CatchUp, error) {
	ends, err := b.EndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	c := &CatchUp{pending: map[int32]int64{}, done: make(chan struct{})}
	for p, end := range ends {
		if end > 0 {
			c.pending[p] = end - 1
		}
	}
	c.check()
	return c, nil
}

// Observe records that rec was processed.
func (c *CatchUp) Observe(rec *Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if target, ok := c.pending[rec.Partition]; ok && rec.Offset >= target {
		delete(c.pending, rec.Partition)
		c.check()
	}
}

func (c *CatchUp) check() {
	if len(c.pending) == 0 && !c.closed {
		c.closed = true
		close(c.done)
	}
}

// Done is closed once every partition reached its captured end offset.
func (c *CatchUp) Done() <-chan struct{} { return c.done }
