// Package market keeps the latest mark price per instrument.
package market

import (
	"sync/atomic"
	"time"

	"github.com/bulwark-rms/bulwark/internal/domain"
)

// Marks is a lock-free table of mark prices indexed by instrument ID. Reads
// on the pre-trade hot path are a single atomic load.
type Marks struct {
	px []atomic.Int64
	ts []atomic.Int64 // unix nanos of last update
}

// NewMarks creates an empty table for n instruments.
func NewMarks(n int) *Marks {
	return &Marks{px: make([]atomic.Int64, n), ts: make([]atomic.Int64, n)}
}

// Get returns the mark, or 0 if none has been seen.
func (m *Marks) Get(id int) domain.Fixed { return domain.Fixed(m.px[id].Load()) }

// Set stores a new mark.
func (m *Marks) Set(id int, p domain.Fixed) {
	m.px[id].Store(int64(p))
	m.ts[id].Store(time.Now().UnixNano())
}

// Age returns how long ago the mark was updated (max duration if never).
func (m *Marks) Age(id int) time.Duration {
	t := m.ts[id].Load()
	if t == 0 {
		return time.Duration(1<<63 - 1)
	}
	return time.Since(time.Unix(0, t))
}

// Len returns the number of instruments.
func (m *Marks) Len() int { return len(m.px) }

// Func adapts Marks to ledger.MarkFunc.
func (m *Marks) Func() func(int) domain.Fixed { return m.Get }
