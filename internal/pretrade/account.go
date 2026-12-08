package pretrade

import (
	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
)

// reservation is the exposure held by open orders in one instrument.
type reservation struct {
	buy  domain.Fixed
	sell domain.Fixed
}

type openOrder struct {
	instrument int
	side       domain.Side
	remaining  domain.Fixed
	expiresAt  int64 // unix nanos
}

// acctState is everything the gateway knows about one account. It is only
// touched with its shard's mutex held.
type acctState struct {
	acct     *ledger.Account
	limits   *domain.Limits // nil = defaults
	bucket   tokenBucket
	res      []reservation
	open     map[string]*openOrder
	dedupe   dedupeRing
	dedupeOn bool
}

// newAcctState allocates only what every account needs. The dedupe ring
// grows on first use: eagerly allocating it for every account multiplies
// the pointers the GC has to scan.
func newAcctState(id string, instruments, dedupeWindow int) *acctState {
	return &acctState{
		acct:     ledger.NewAccount(id, instruments),
		res:      make([]reservation, instruments),
		open:     make(map[string]*openOrder),
		dedupe:   dedupeRing{size: dedupeWindow},
		dedupeOn: dedupeWindow > 0,
	}
}

// release returns qty of reserved exposure for an order, clamped at zero.
func (s *acctState) release(o *openOrder, qty domain.Fixed) {
	qty = min(qty, o.remaining)
	o.remaining -= qty
	r := &s.res[o.instrument]
	if o.side == domain.Buy {
		r.buy = max(0, r.buy-qty)
	} else {
		r.sell = max(0, r.sell-qty)
	}
}

// tokenBucket is a classic token bucket refilled lazily on use.
type tokenBucket struct {
	tokens float64
	last   int64 // unix nanos
}

func (b *tokenBucket) take(now int64, rate, burst int32) bool {
	if rate <= 0 {
		return true
	}
	if b.last == 0 {
		b.tokens = float64(burst)
	} else {
		b.tokens += float64(now-b.last) * float64(rate) / 1e9
		if b.tokens > float64(burst) {
			b.tokens = float64(burst)
		}
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// dedupeRing remembers the decisions for the last N client order IDs so a
// retried request returns the original decision instead of double-booking.
type dedupeRing struct {
	size int
	keys []string
	pos  int
	seen map[string]*pb.Decision
}

func (d *dedupeRing) get(k string) *pb.Decision { return d.seen[k] }

func (d *dedupeRing) put(k string, dec *pb.Decision) {
	if d.seen == nil {
		d.seen = make(map[string]*pb.Decision)
	}
	if len(d.keys) < d.size {
		d.keys = append(d.keys, k)
	} else {
		delete(d.seen, d.keys[d.pos])
		d.keys[d.pos] = k
		d.pos = (d.pos + 1) % d.size
	}
	d.seen[k] = dec
}
