package bus

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"sync"
	"time"
)

// Mem is an in-process Bus with Kafka-like semantics: partitioned,
// offset-addressed, ordered per partition, with consumer groups that hand a
// partition to a new owner only after the previous owner has released it.
type Mem struct {
	mu        sync.Mutex
	notify    chan struct{}
	topics    map[string]*memTopic
	groups    map[string]*memGroup
	retain    int
	defaultNP int32
}

type memPartition struct {
	base int64 // offset of recs[0]
	recs []Record
}

type memTopic struct {
	parts []*memPartition
}

type memGroup struct {
	committed map[int32]int64
	members   map[string]bool
	target    map[int32]string // desired owner
	owner     map[int32]string // current owner ("" = free)
}

// NewMem creates an in-memory bus. retainPerPartition bounds memory: older
// records are dropped once a partition exceeds it.
func NewMem(defaultPartitions int32, retainPerPartition int) *Mem {
	if retainPerPartition <= 0 {
		retainPerPartition = 2_000_000
	}
	return &Mem{
		notify:    make(chan struct{}),
		topics:    map[string]*memTopic{},
		groups:    map[string]*memGroup{},
		retain:    retainPerPartition,
		defaultNP: defaultPartitions,
	}
}

func (m *Mem) topic(name string) *memTopic {
	t := m.topics[name]
	if t == nil {
		t = &memTopic{}
		for range m.defaultNP {
			t.parts = append(t.parts, &memPartition{})
		}
		m.topics[name] = t
	}
	return t
}

func (m *Mem) broadcastLocked() {
	close(m.notify)
	m.notify = make(chan struct{})
}

func (m *Mem) Produce(_ context.Context, msg Message, done func(error)) {
	err := m.produce(msg)
	if done != nil {
		done(err)
	}
}

func (m *Mem) ProduceSync(_ context.Context, msg Message) error { return m.produce(msg) }

func (m *Mem) produce(msg Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.topic(msg.Topic)
	p := msg.Partition
	if p < 0 {
		h := fnv.New32a()
		_, _ = h.Write(msg.Key)
		p = int32(h.Sum32() % uint32(len(t.parts)))
	}
	if int(p) >= len(t.parts) {
		return fmt.Errorf("partition %d out of range for %s", p, msg.Topic)
	}
	part := t.parts[p]
	part.recs = append(part.recs, Record{
		Topic: msg.Topic, Partition: p, Offset: part.base + int64(len(part.recs)),
		Key: msg.Key, Value: msg.Value, Timestamp: time.Now(),
	})
	if len(part.recs) > m.retain {
		drop := len(part.recs) - m.retain*3/4
		part.recs = slices.Clone(part.recs[drop:])
		part.base += int64(drop)
	}
	m.broadcastLocked()
	return nil
}

func (m *Mem) Flush(context.Context) error { return nil }
func (m *Mem) Close()                      {}

func (m *Mem) EnsureTopics(_ context.Context, specs []TopicSpec) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range specs {
		if _, ok := m.topics[s.Name]; ok {
			continue
		}
		t := &memTopic{}
		for range s.Partitions {
			t.parts = append(t.parts, &memPartition{})
		}
		m.topics[s.Name] = t
	}
	return nil
}

func (m *Mem) Partitions(_ context.Context, topic string) (int32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int32(len(m.topic(topic).parts)), nil
}

func (m *Mem) EndOffsets(_ context.Context, topic string) (map[int32]int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[int32]int64{}
	for i, p := range m.topic(topic).parts {
		out[int32(i)] = p.base + int64(len(p.recs))
	}
	return out, nil
}

// collectLocked copies up to max records from the given positions,
// advancing them. Positions are "next offset to read".
func (m *Mem) collectLocked(topic string, pos map[int32]int64, buf []Record, max int) []Record {
	t := m.topic(topic)
	for p, next := range pos {
		part := t.parts[p]
		if next < part.base {
			next = part.base // retention already dropped them, like Kafka's reset
		}
		i := int(next - part.base)
		for ; i < len(part.recs) && len(buf) < max; i++ {
			buf = append(buf, part.recs[i])
		}
		pos[p] = part.base + int64(i)
	}
	return buf
}

func (m *Mem) Subscribe(ctx context.Context, opts SubscribeOptions, h Handler) error {
	maxBatch := opts.MaxBatch
	if maxBatch == 0 {
		maxBatch = 10_000
	}
	pos := map[string]map[int32]int64{}
	m.mu.Lock()
	for _, name := range opts.Topics {
		t := m.topic(name)
		pos[name] = map[int32]int64{}
		for i, p := range t.parts {
			off := p.base
			if opts.Start == Latest {
				off = p.base + int64(len(p.recs))
			}
			if o, ok := opts.Offsets[name][int32(i)]; ok {
				off = o
			}
			pos[name][int32(i)] = off
		}
	}
	m.mu.Unlock()

	buf := make([]Record, 0, maxBatch)
	for {
		m.mu.Lock()
		buf = buf[:0]
		for _, name := range opts.Topics {
			buf = m.collectLocked(name, pos[name], buf, maxBatch)
		}
		wait := m.notify
		m.mu.Unlock()
		if len(buf) > 0 {
			if err := h(ctx, buf); err != nil {
				return err
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-wait:
		}
	}
}

func (m *Mem) rebalanceLocked(g *memGroup, topic string) {
	members := make([]string, 0, len(g.members))
	for id := range g.members {
		members = append(members, id)
	}
	slices.Sort(members)
	g.target = map[int32]string{}
	if len(members) > 0 {
		for p := range len(m.topic(topic).parts) {
			g.target[int32(p)] = members[p%len(members)]
		}
	}
	m.broadcastLocked()
}

func (m *Mem) JoinGroup(ctx context.Context, opts GroupOptions, h GroupHandler) error {
	if opts.PollInterval == 0 {
		opts.PollInterval = 100 * time.Millisecond
	}
	if opts.MaxBatch == 0 {
		opts.MaxBatch = 10_000
	}
	key := opts.Group + "/" + opts.Topic
	m.mu.Lock()
	g := m.groups[key]
	if g == nil {
		g = &memGroup{members: map[string]bool{}, owner: map[int32]string{}, committed: map[int32]int64{}}
		m.groups[key] = g
	}
	if g.members[opts.Member] {
		m.mu.Unlock()
		return fmt.Errorf("member %s already in group %s", opts.Member, key)
	}
	g.members[opts.Member] = true
	m.rebalanceLocked(g, opts.Topic)
	m.mu.Unlock()

	pos := map[int32]int64{}
	release := func(ctx context.Context, ps []int32) {
		if len(ps) == 0 {
			return
		}
		h.Revoked(ctx, opts.Topic, ps)
		dropLag(opts.Group, opts.Topic, ps)
		m.mu.Lock()
		for _, p := range ps {
			delete(pos, p)
			g.owner[p] = ""
		}
		m.broadcastLocked()
		m.mu.Unlock()
	}
	defer func() {
		owned := make([]int32, 0, len(pos))
		for p := range pos {
			owned = append(owned, p)
		}
		release(context.Background(), owned)
		m.mu.Lock()
		delete(g.members, opts.Member)
		m.rebalanceLocked(g, opts.Topic)
		m.mu.Unlock()
	}()

	buf := make([]Record, 0, opts.MaxBatch)
	timer := time.NewTimer(opts.PollInterval)
	defer timer.Stop()
	for {
		if ctx.Err() != nil {
			return nil
		}
		// Release partitions that now belong to someone else, then acquire
		// partitions targeted at us that their previous owner has freed.
		m.mu.Lock()
		var drop, acquire []int32
		for p := range pos {
			if g.target[p] != opts.Member {
				drop = append(drop, p)
			}
		}
		for p, want := range g.target {
			if want == opts.Member && g.owner[p] == "" {
				g.owner[p] = opts.Member
				acquire = append(acquire, p)
			}
		}
		m.mu.Unlock()
		release(ctx, drop)
		if len(acquire) > 0 {
			slices.Sort(acquire)
			offs, err := h.Assigned(ctx, opts.Topic, acquire)
			if err != nil {
				return err
			}
			m.mu.Lock()
			t := m.topic(opts.Topic)
			for _, p := range acquire {
				if o, ok := offs[p]; ok {
					pos[p] = o
				} else if c, ok := g.committed[p]; ok && offs == nil {
					pos[p] = c
				} else {
					pos[p] = t.parts[p].base
				}
			}
			m.mu.Unlock()
		}

		m.mu.Lock()
		buf = m.collectLocked(opts.Topic, pos, buf[:0], opts.MaxBatch)
		t := m.topic(opts.Topic)
		for p, next := range pos {
			part := t.parts[p]
			consumerLag.WithLabelValues(opts.Group, opts.Topic, strconv.Itoa(int(p))).
				Set(float64(part.base + int64(len(part.recs)) - next))
		}
		wait := m.notify
		m.mu.Unlock()

		if len(buf) > 0 {
			recordsConsumed.WithLabelValues(opts.Group, opts.Topic).Add(float64(len(buf)))
			if err := h.Handle(ctx, buf); err != nil {
				return err
			}
			m.mu.Lock()
			for p, next := range pos {
				g.committed[p] = next
			}
			m.mu.Unlock()
			h.Tick(ctx)
			continue
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(opts.PollInterval)
		select {
		case <-ctx.Done():
		case <-wait:
		case <-timer.C:
			h.Tick(ctx)
		}
	}
}
