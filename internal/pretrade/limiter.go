package pretrade

import (
	"context"
	"sync"
	"time"
)

// TokenSource grants up to n tokens from a shared, cluster-wide bucket.
// The Redis implementation runs an atomic Lua script; the in-memory one is
// for single-process demo mode.
type TokenSource interface {
	Take(ctx context.Context, n int) (int, error)
}

// LeasedLimiter enforces a cluster-wide order rate without a network round
// trip per order: it leases tokens from the shared bucket in batches and
// spends them locally. Leases expire quickly so idle replicas cannot hoard
// capacity, which bounds the overshoot to one lease per replica.
type LeasedLimiter struct {
	src      TokenSource
	lease    int
	ttl      time.Duration
	failOpen bool

	mu      sync.Mutex
	local   int
	expires time.Time
}

// NewLeasedLimiter creates a limiter leasing `lease` tokens at a time.
func NewLeasedLimiter(src TokenSource, lease int, ttl time.Duration, failOpen bool) *LeasedLimiter {
	return &LeasedLimiter{src: src, lease: lease, ttl: ttl, failOpen: failOpen}
}

// Allow spends one token, leasing more when the local pool is empty.
func (l *LeasedLimiter) Allow(ctx context.Context) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.local > 0 && now.Before(l.expires) {
		l.local--
		return true
	}
	got, err := l.src.Take(ctx, l.lease)
	if err != nil {
		return l.failOpen
	}
	if got == 0 {
		l.local = 0
		return false
	}
	l.local = got - 1
	l.expires = now.Add(l.ttl)
	return true
}

// MemTokenSource is an in-process token bucket implementing TokenSource.
type MemTokenSource struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

// NewMemTokenSource creates a bucket refilling at rate tokens/s.
func NewMemTokenSource(rate, burst int) *MemTokenSource {
	return &MemTokenSource{rate: float64(rate), burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

func (m *MemTokenSource) Take(_ context.Context, n int) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	m.tokens = min(m.burst, m.tokens+now.Sub(m.last).Seconds()*m.rate)
	m.last = now
	got := min(n, int(m.tokens))
	m.tokens -= float64(got)
	return got, nil
}
