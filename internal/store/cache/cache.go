// Package cache holds the latest account snapshots for low-latency reads
// (Redis in deployments, memory in demo mode) and the shared token bucket
// behind the cluster-wide order rate limit.
package cache

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
)

// ErrNotFound is returned for unknown accounts.
var ErrNotFound = errors.New("snapshot not found")

// Snapshots is a read/write view of the latest account snapshots.
type Snapshots interface {
	PutSnapshots(ctx context.Context, snaps []*pb.AccountSnapshot) error
	Snapshot(ctx context.Context, account string) (*pb.AccountSnapshot, error)
	// TopRisk returns the accounts with the highest maintenance-margin
	// utilization (maintenance margin / equity).
	TopRisk(ctx context.Context, n int) ([]*pb.AccountSnapshot, error)
}

// utilization is maintenance margin over equity; >= 1 means a margin call.
func utilization(s *pb.AccountSnapshot) float64 {
	if s.MaintMargin == 0 {
		return 0
	}
	if s.Equity <= 0 {
		return 1e9
	}
	return float64(s.MaintMargin) / float64(s.Equity)
}

// --- Redis ---------------------------------------------------------------------

const (
	snapPrefix = "bulwark:snap:"
	riskZSet   = "bulwark:risk:utilization"
	snapTTL    = 10 * time.Minute
)

// Redis implements Snapshots and pretrade.TokenSource.
type Redis struct {
	rdb *redis.Client
}

// NewRedis connects to addr.
func NewRedis(addr string) *Redis {
	return &Redis{rdb: redis.NewClient(&redis.Options{Addr: addr, PoolSize: 64})}
}

// Ping checks connectivity.
func (r *Redis) Ping(ctx context.Context) error { return r.rdb.Ping(ctx).Err() }

// Close closes the client.
func (r *Redis) Close() error { return r.rdb.Close() }

func (r *Redis) PutSnapshots(ctx context.Context, snaps []*pb.AccountSnapshot) error {
	pipe := r.rdb.Pipeline()
	for _, s := range snaps {
		b, err := proto.Marshal(s)
		if err != nil {
			return err
		}
		pipe.Set(ctx, snapPrefix+s.AccountId, b, snapTTL)
		pipe.ZAdd(ctx, riskZSet, redis.Z{Score: utilization(s), Member: s.AccountId})
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (r *Redis) Snapshot(ctx context.Context, account string) (*pb.AccountSnapshot, error) {
	b, err := r.rdb.Get(ctx, snapPrefix+account).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	s := &pb.AccountSnapshot{}
	return s, proto.Unmarshal(b, s)
}

func (r *Redis) TopRisk(ctx context.Context, n int) ([]*pb.AccountSnapshot, error) {
	ids, err := r.rdb.ZRevRange(ctx, riskZSet, 0, int64(n-1)).Result()
	if err != nil || len(ids) == 0 {
		return nil, err
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = snapPrefix + id
	}
	vals, err := r.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	var out []*pb.AccountSnapshot
	for _, v := range vals {
		str, ok := v.(string)
		if !ok {
			continue
		}
		s := &pb.AccountSnapshot{}
		if proto.Unmarshal([]byte(str), s) == nil {
			out = append(out, s)
		}
	}
	return out, nil
}

// takeScript is an atomic token bucket. It uses the Redis server clock, so
// replicas with skewed clocks still share one consistent bucket, and grants
// up to the requested number of tokens in one round trip (token leasing).
var takeScript = redis.NewScript(`
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local want = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local s = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(s[1])
local ts = tonumber(s[2])
if tokens == nil then
  tokens = burst
  ts = now
end
tokens = math.min(burst, tokens + (now - ts) * rate / 1000)
local granted = math.min(want, math.floor(tokens))
tokens = tokens - granted
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], 60000)
return granted
`)

// TokenBucket is a cluster-wide bucket implementing pretrade.TokenSource.
type TokenBucket struct {
	r     *Redis
	key   string
	rate  int
	burst int
}

// NewTokenBucket creates a bucket named key.
func (r *Redis) NewTokenBucket(key string, rate, burst int) *TokenBucket {
	return &TokenBucket{r: r, key: "bulwark:ratelimit:" + key, rate: rate, burst: burst}
}

// Take grants up to n tokens.
func (b *TokenBucket) Take(ctx context.Context, n int) (int, error) {
	return takeScript.Run(ctx, b.r.rdb, []string{b.key}, b.rate, b.burst, n).Int()
}

// --- memory ----------------------------------------------------------------------

// Mem is an in-process Snapshots for demo mode.
type Mem struct {
	mu    sync.RWMutex
	snaps map[string]*pb.AccountSnapshot
}

// NewMem creates an empty cache.
func NewMem() *Mem { return &Mem{snaps: map[string]*pb.AccountSnapshot{}} }

func (m *Mem) PutSnapshots(_ context.Context, snaps []*pb.AccountSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range snaps {
		m.snaps[s.AccountId] = s
	}
	return nil
}

func (m *Mem) Snapshot(_ context.Context, account string) (*pb.AccountSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if s, ok := m.snaps[account]; ok {
		return s, nil
	}
	return nil, ErrNotFound
}

func (m *Mem) TopRisk(_ context.Context, n int) ([]*pb.AccountSnapshot, error) {
	m.mu.RLock()
	all := make([]*pb.AccountSnapshot, 0, len(m.snaps))
	for _, s := range m.snaps {
		all = append(all, s)
	}
	m.mu.RUnlock()
	sort.Slice(all, func(i, j int) bool { return utilization(all[i]) > utilization(all[j]) })
	if len(all) > n {
		all = all[:n]
	}
	return all, nil
}
