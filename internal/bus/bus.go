// Package bus abstracts the event log. Business logic depends only on the
// Bus interface; the Kafka implementation is used in every deployed
// environment and the in-memory implementation powers `bulwark demo` and
// fast tests.
package bus

import (
	"context"
	"time"
)

// Topic names.
const (
	TopicOrders        = "orders.accepted"
	TopicAccountEvents = "account.events"
	TopicTicks         = "marketdata.ticks"
	TopicControl       = "risk.control"
	TopicSnapshots     = "risk.snapshots"
	TopicBreaches      = "risk.breaches"
	TopicSagas         = "risk.sagas"
	TopicProbes        = "risk.probes"
	TopicDLQ           = "account.events.dlq"
)

// TopicSpec describes a topic to provision.
type TopicSpec struct {
	Name       string
	Partitions int32
	Compacted  bool
	Retention  time.Duration // 0 = broker default
}

// Topics returns the topics every environment needs. accountPartitions sets
// the parallelism of account.events (and of everything keyed by account).
func Topics(accountPartitions int32) []TopicSpec {
	return []TopicSpec{
		{Name: TopicOrders, Partitions: accountPartitions, Retention: 24 * time.Hour},
		{Name: TopicAccountEvents, Partitions: accountPartitions, Retention: 7 * 24 * time.Hour},
		{Name: TopicTicks, Partitions: 4, Retention: 6 * time.Hour},
		{Name: TopicControl, Partitions: 1, Compacted: true},
		{Name: TopicSnapshots, Partitions: accountPartitions, Compacted: true},
		{Name: TopicBreaches, Partitions: accountPartitions, Retention: 7 * 24 * time.Hour},
		{Name: TopicSagas, Partitions: accountPartitions, Retention: 7 * 24 * time.Hour},
		{Name: TopicProbes, Partitions: 1, Retention: time.Hour},
		{Name: TopicDLQ, Partitions: 1, Retention: 30 * 24 * time.Hour},
	}
}

// Message is a record to produce.
type Message struct {
	Topic string
	Key   []byte
	Value []byte
	// Partition < 0 means "choose by key". Use Keyed to build keyed messages.
	Partition int32
}

// Keyed builds a message partitioned by key.
func Keyed(topic string, key string, value []byte) Message {
	return Message{Topic: topic, Key: []byte(key), Value: value, Partition: -1}
}

// Record is a consumed record.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Timestamp time.Time
}

// StartAt selects where a subscription begins on partitions without an
// explicit offset.
type StartAt int

const (
	Latest StartAt = iota
	Earliest
)

// SubscribeOptions configures a non-group subscription over every partition
// of the given topics.
type SubscribeOptions struct {
	Topics []string
	Start  StartAt
	// Offsets optionally pins the next offset to read per topic/partition.
	Offsets map[string]map[int32]int64
	// MaxBatch caps records per handler call (0 = implementation default).
	MaxBatch int
}

// Handler processes a batch of records in partition order.
type Handler func(ctx context.Context, recs []Record) error

// GroupHandler is driven by a consumer-group member. Callbacks are never
// invoked concurrently with each other (implementations serialize them).
type GroupHandler interface {
	// Assigned is called when partitions are assigned. It returns the next
	// offset to read for each partition; partitions missing from the result
	// start from the earliest retained offset. A nil map means "resume from
	// the group's committed offsets" (earliest if nothing was committed).
	Assigned(ctx context.Context, topic string, partitions []int32) (map[int32]int64, error)
	// Revoked is called before partitions move to another member.
	Revoked(ctx context.Context, topic string, partitions []int32)
	// Handle processes a batch of records.
	Handle(ctx context.Context, recs []Record) error
	// Tick runs after every poll, including empty ones, so time-based work
	// (flushes, snapshots, timeouts) runs on the owning goroutine.
	Tick(ctx context.Context)
}

// GroupOptions configures a consumer-group member.
type GroupOptions struct {
	Group  string
	Topic  string
	Member string
	// PollInterval bounds how long a poll waits before Tick runs.
	PollInterval time.Duration
	MaxBatch     int
}

// Bus is the event log.
type Bus interface {
	// Produce writes asynchronously; done (optional) is called once the
	// write is durable or has failed.
	Produce(ctx context.Context, m Message, done func(error))
	// ProduceSync writes and waits.
	ProduceSync(ctx context.Context, m Message) error
	// Flush waits for every buffered write.
	Flush(ctx context.Context) error
	// Subscribe consumes until ctx is done or the handler fails.
	Subscribe(ctx context.Context, opts SubscribeOptions, h Handler) error
	// JoinGroup runs a group member until ctx is done or the handler fails.
	JoinGroup(ctx context.Context, opts GroupOptions, h GroupHandler) error
	// EnsureTopics creates any missing topics.
	EnsureTopics(ctx context.Context, specs []TopicSpec) error
	// Partitions returns the partition count of a topic.
	Partitions(ctx context.Context, topic string) (int32, error)
	// EndOffsets returns the next offset that would be written per partition.
	EndOffsets(ctx context.Context, topic string) (map[int32]int64, error)
	Close()
}
