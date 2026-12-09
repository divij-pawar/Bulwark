package bus

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// KafkaOptions configures the Kafka bus.
type KafkaOptions struct {
	Brokers           []string
	ClientID          string
	ReplicationFactor int16
	// Linger trades a little latency for much larger producer batches.
	Linger time.Duration
}

// Kafka is the franz-go implementation of Bus.
type Kafka struct {
	opts     KafkaOptions
	producer *kgo.Client
	adm      *kadm.Client
}

// partitionHeader pins a record to an explicit partition (used by probes).
const partitionHeader = "bulwark-partition"

// NewKafka connects a producer client. Consumers get their own clients.
func NewKafka(opts KafkaOptions) (*Kafka, error) {
	if opts.ReplicationFactor == 0 {
		opts.ReplicationFactor = 1
	}
	if opts.Linger == 0 {
		opts.Linger = 2 * time.Millisecond
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(opts.Brokers...),
		kgo.ClientID(opts.ClientID),
		kgo.ProducerLinger(opts.Linger),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.MaxBufferedRecords(1_000_000),
		kgo.ProducerBatchMaxBytes(4<<20),
		kgo.RecordPartitioner(headerOrKeyPartitioner()),
	)
	if err != nil {
		return nil, err
	}
	return &Kafka{opts: opts, producer: cl, adm: kadm.NewClient(cl)}, nil
}

// headerOrKeyPartitioner honors an explicit partition header and otherwise
// hashes the key exactly like the Java client (murmur2), so every producer
// agrees on which partition owns an account.
func headerOrKeyPartitioner() kgo.Partitioner {
	return &hkPartitioner{inner: kgo.StickyKeyPartitioner(nil)}
}

type hkPartitioner struct{ inner kgo.Partitioner }

func (p *hkPartitioner) ForTopic(t string) kgo.TopicPartitioner {
	return &hkTopicPartitioner{inner: p.inner.ForTopic(t)}
}

type hkTopicPartitioner struct{ inner kgo.TopicPartitioner }

func (p *hkTopicPartitioner) RequiresConsistency(*kgo.Record) bool { return true }

func (p *hkTopicPartitioner) Partition(r *kgo.Record, n int) int {
	for _, h := range r.Headers {
		if h.Key == partitionHeader {
			if v, err := strconv.Atoi(string(h.Value)); err == nil && v < n {
				return v
			}
		}
	}
	return p.inner.Partition(r, n)
}

func toKgo(m Message) *kgo.Record {
	r := &kgo.Record{Topic: m.Topic, Key: m.Key, Value: m.Value}
	if m.Partition >= 0 {
		r.Headers = []kgo.RecordHeader{{Key: partitionHeader, Value: []byte(strconv.Itoa(int(m.Partition)))}}
	}
	return r
}

func (k *Kafka) Produce(ctx context.Context, m Message, done func(error)) {
	k.producer.Produce(ctx, toKgo(m), func(_ *kgo.Record, err error) {
		if err != nil {
			produceErrors.WithLabelValues(m.Topic).Inc()
		}
		if done != nil {
			done(err)
		}
	})
}

func (k *Kafka) ProduceSync(ctx context.Context, m Message) error {
	return k.producer.ProduceSync(ctx, toKgo(m)).FirstErr()
}

func (k *Kafka) Flush(ctx context.Context) error { return k.producer.Flush(ctx) }

func (k *Kafka) Close() { k.producer.Close() }

func (k *Kafka) consumerOpts(extra ...kgo.Opt) []kgo.Opt {
	return append([]kgo.Opt{
		kgo.SeedBrokers(k.opts.Brokers...),
		kgo.ClientID(k.opts.ClientID),
		kgo.FetchMaxWait(500 * time.Millisecond),
		kgo.FetchMaxBytes(32 << 20),
	}, extra...)
}

func (k *Kafka) Subscribe(ctx context.Context, opts SubscribeOptions, h Handler) error {
	start := kgo.NewOffset().AtEnd()
	if opts.Start == Earliest {
		start = kgo.NewOffset().AtStart()
	}
	var extra []kgo.Opt
	if len(opts.Offsets) == 0 {
		extra = append(extra, kgo.ConsumeTopics(opts.Topics...), kgo.ConsumeResetOffset(start))
	} else {
		parts := make(map[string]map[int32]kgo.Offset)
		for _, t := range opts.Topics {
			n, err := k.Partitions(ctx, t)
			if err != nil {
				return err
			}
			parts[t] = make(map[int32]kgo.Offset, n)
			for p := range n {
				if off, ok := opts.Offsets[t][p]; ok {
					parts[t][p] = kgo.NewOffset().At(off)
				} else {
					parts[t][p] = start
				}
			}
		}
		extra = append(extra, kgo.ConsumePartitions(parts), kgo.ConsumeResetOffset(start))
	}
	cl, err := kgo.NewClient(k.consumerOpts(extra...)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	maxBatch := opts.MaxBatch
	if maxBatch == 0 {
		maxBatch = 10_000
	}
	buf := make([]Record, 0, maxBatch)
	for {
		fetches := cl.PollRecords(ctx, maxBatch)
		if ctx.Err() != nil {
			return nil
		}
		if err := fetchErr(fetches); err != nil {
			return err
		}
		buf = appendRecords(buf[:0], fetches, "")
		if len(buf) == 0 {
			continue
		}
		if err := h(ctx, buf); err != nil {
			return err
		}
	}
}

func (k *Kafka) JoinGroup(ctx context.Context, opts GroupOptions, h GroupHandler) error {
	if opts.PollInterval == 0 {
		opts.PollInterval = 100 * time.Millisecond
	}
	if opts.MaxBatch == 0 {
		opts.MaxBatch = 10_000
	}
	// Offsets returned by Assigned, applied in AdjustFetchOffsetsFn which
	// franz-go calls right after OnPartitionsAssigned.
	var (
		mu      sync.Mutex
		pending = map[int32]int64{}
		cbErr   error
	)
	// Latest consumed offsets awaiting the (informational) Kafka commit.
	var offMu sync.Mutex
	latest := map[int32]kgo.EpochOffset{}
	forget := func(ps []int32) {
		offMu.Lock()
		for _, p := range ps {
			delete(latest, p)
		}
		offMu.Unlock()
	}
	// hmu serializes every handler callback. BlockRebalanceOnPoll only holds
	// off rebalances while a poll has returned records; after an empty poll
	// franz-go may run the partition callbacks on its own goroutine while
	// this loop is in Tick.
	var hmu sync.Mutex
	cl, err := kgo.NewClient(k.consumerOpts(
		kgo.ConsumerGroup(opts.Group),
		kgo.ConsumeTopics(opts.Topic),
		// A crashed member is detected after SessionTimeout (franz-go's
		// default is 45s). 10s with 1s heartbeats bounds failover while
		// tolerating multi-second GC or scheduling pauses.
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(time.Second),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.OnPartitionsAssigned(func(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
			ps := assigned[opts.Topic]
			if len(ps) == 0 {
				return
			}
			hmu.Lock()
			offs, err := h.Assigned(ctx, opts.Topic, ps)
			hmu.Unlock()
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				cbErr = fmt.Errorf("assign %v: %w", ps, err)
				return
			}
			if offs == nil {
				return // keep the group's committed offsets
			}
			for _, p := range ps {
				if off, ok := offs[p]; ok {
					pending[p] = off
				} else {
					pending[p] = -2 // earliest
				}
			}
		}),
		kgo.AdjustFetchOffsetsFn(func(_ context.Context, in map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			mu.Lock()
			defer mu.Unlock()
			for p := range in[opts.Topic] {
				off, ok := pending[p]
				if !ok {
					continue
				}
				if off == -2 {
					in[opts.Topic][p] = kgo.NewOffset().AtStart()
				} else {
					in[opts.Topic][p] = kgo.NewOffset().At(off).WithEpoch(-1)
				}
				delete(pending, p)
			}
			return in, nil
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
			if ps := revoked[opts.Topic]; len(ps) > 0 {
				hmu.Lock()
				h.Revoked(ctx, opts.Topic, ps)
				hmu.Unlock()
				forget(ps)
				dropLag(opts.Group, opts.Topic, ps)
			}
		}),
		kgo.OnPartitionsLost(func(ctx context.Context, _ *kgo.Client, lost map[string][]int32) {
			if ps := lost[opts.Topic]; len(ps) > 0 {
				hmu.Lock()
				h.Revoked(ctx, opts.Topic, ps)
				hmu.Unlock()
				forget(ps)
				dropLag(opts.Group, opts.Topic, ps)
			}
		}),
	)...)
	if err != nil {
		return err
	}
	defer func() {
		// Leave the group promptly so partitions move without waiting for
		// the session timeout. Revoked runs as part of leaving.
		lctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = cl.LeaveGroupContext(lctx)
		cl.Close()
	}()

	// One committer per member, coalescing to the latest offsets, so
	// commits never race each other or block processing.
	go func() {
		t := time.NewTicker(500 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			offMu.Lock()
			if len(latest) == 0 {
				offMu.Unlock()
				continue
			}
			batch := map[string]map[int32]kgo.EpochOffset{opts.Topic: latest}
			latest = map[int32]kgo.EpochOffset{}
			offMu.Unlock()
			cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			cl.CommitOffsetsSync(cctx, batch, nil)
			cancel()
		}
	}()

	buf := make([]Record, 0, opts.MaxBatch)
	for {
		pctx, cancel := context.WithTimeout(ctx, opts.PollInterval)
		fetches := cl.PollRecords(pctx, opts.MaxBatch)
		cancel()
		if ctx.Err() != nil {
			cl.AllowRebalance()
			return nil
		}
		mu.Lock()
		err := cbErr
		mu.Unlock()
		if err != nil {
			cl.AllowRebalance()
			return err
		}
		if err := fetchErr(fetches); err != nil {
			cl.AllowRebalance()
			return err
		}
		buf = appendRecords(buf[:0], fetches, opts.Group)
		hmu.Lock()
		if len(buf) > 0 {
			if err := h.Handle(ctx, buf); err != nil {
				hmu.Unlock()
				cl.AllowRebalance()
				return err
			}
			// Kafka-side commits are informational: they drive consumer-lag
			// metrics and autoscaling. The authoritative checkpoint lives in
			// the handler's own store, written atomically with its state.
			fetches.EachPartition(func(p kgo.FetchTopicPartition) {
				if n := len(p.Records); n > 0 {
					last := p.Records[n-1]
					offMu.Lock()
					latest[p.Partition] = kgo.EpochOffset{Epoch: -1, Offset: last.Offset + 1}
					offMu.Unlock()
				}
			})
		}
		h.Tick(ctx)
		hmu.Unlock()
		cl.AllowRebalance()
	}
}

// dropLag removes lag series for partitions this member no longer owns, so
// dashboards do not show stale values.
func dropLag(group, topic string, ps []int32) {
	for _, p := range ps {
		consumerLag.DeleteLabelValues(group, topic, strconv.Itoa(int(p)))
	}
}

func fetchErr(f kgo.Fetches) error {
	for _, fe := range f.Errors() {
		if errors.Is(fe.Err, context.DeadlineExceeded) || errors.Is(fe.Err, context.Canceled) {
			continue
		}
		if errors.Is(fe.Err, kgo.ErrClientClosed) {
			return fe.Err
		}
		// Retriable broker errors are retried internally by franz-go; any
		// error surfaced here is fatal for this consumer.
		return fmt.Errorf("fetch %s[%d]: %w", fe.Topic, fe.Partition, fe.Err)
	}
	return nil
}

func appendRecords(buf []Record, f kgo.Fetches, group string) []Record {
	f.EachPartition(func(p kgo.FetchTopicPartition) {
		if n := len(p.Records); n > 0 {
			if group != "" {
				consumerLag.WithLabelValues(group, p.Topic, strconv.Itoa(int(p.Partition))).
					Set(float64(p.HighWatermark - p.Records[n-1].Offset - 1))
				recordsConsumed.WithLabelValues(group, p.Topic).Add(float64(n))
			}
		}
		for _, r := range p.Records {
			buf = append(buf, Record{
				Topic: r.Topic, Partition: r.Partition, Offset: r.Offset,
				Key: r.Key, Value: r.Value, Timestamp: r.Timestamp,
			})
		}
	})
	return buf
}

func (k *Kafka) EnsureTopics(ctx context.Context, specs []TopicSpec) error {
	for _, s := range specs {
		cfg := map[string]*string{}
		if s.Compacted {
			v := "compact"
			cfg["cleanup.policy"] = &v
		}
		if s.Retention > 0 {
			v := strconv.FormatInt(s.Retention.Milliseconds(), 10)
			cfg["retention.ms"] = &v
		}
		if k.opts.ReplicationFactor > 1 {
			v := strconv.Itoa(int(k.opts.ReplicationFactor) - 1)
			cfg["min.insync.replicas"] = &v
		}
		resp, err := k.adm.CreateTopic(ctx, s.Partitions, k.opts.ReplicationFactor, cfg, s.Name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", s.Name, err)
		}
	}
	return nil
}

func (k *Kafka) Partitions(ctx context.Context, topic string) (int32, error) {
	td, err := k.adm.ListTopics(ctx, topic)
	if err != nil {
		return 0, err
	}
	d, ok := td[topic]
	if !ok {
		return 0, fmt.Errorf("topic %s not found", topic)
	}
	if d.Err != nil {
		return 0, fmt.Errorf("topic %s: %w", topic, d.Err)
	}
	return int32(len(d.Partitions)), nil
}

func (k *Kafka) EndOffsets(ctx context.Context, topic string) (map[int32]int64, error) {
	lo, err := k.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	// Per-partition failures (e.g. a just-created partition whose leader is
	// not known yet) must not read as offset 0.
	if err := lo.Error(); err != nil {
		return nil, err
	}
	out := map[int32]int64{}
	lo.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out, nil
}

// GroupLag returns the total and per-partition lag (end offset minus
// committed offset) of a consumer group on a topic.
func (k *Kafka) GroupLag(ctx context.Context, group, topic string) (int64, map[int32]int64, error) {
	ends, err := k.EndOffsets(ctx, topic)
	if err != nil {
		return 0, nil, err
	}
	committed, err := k.adm.FetchOffsets(ctx, group)
	if err != nil {
		return 0, nil, err
	}
	per := map[int32]int64{}
	var total int64
	for p, end := range ends {
		c := int64(0)
		if o, ok := committed.Lookup(topic, p); ok && o.At >= 0 {
			c = o.At
		}
		per[p] = max(0, end-c)
		total += per[p]
	}
	return total, per, nil
}
