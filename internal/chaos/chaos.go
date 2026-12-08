// Package chaos measures how long account processing stops when something
// fails. It writes a probe into every account.events partition on a fixed
// interval; the engine worker owning the partition echoes it to
// risk.probes. The longest gap between echoes on a partition is the outage
// that partition experienced, measured end to end through the real log,
// consumer group and engine.
package chaos

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"sort"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/events"
)

// Action is a shell command run at an offset from the start, e.g.
// "docker kill rms-engine-1".
type Action struct {
	At  time.Duration `json:"at"`
	Cmd string        `json:"cmd"`
}

// Options configures a run.
type Options struct {
	Bus      bus.Bus
	Interval time.Duration
	Duration time.Duration
	Grace    time.Duration
	Actions  []Action
}

// Report summarizes a run.
type Report struct {
	Partitions      int32              `json:"partitions"`
	Sent            int64              `json:"probes_sent"`
	Acked           int64              `json:"probes_acked"`
	Lost            int64              `json:"probes_lost"`
	Reprocessed     int64              `json:"probes_reprocessed"`
	RTT             map[string]float64 `json:"rtt_ms"`
	MaxGapMs        float64            `json:"max_gap_ms"`
	MaxGapPartition int32              `json:"max_gap_partition"`
	Actions         []ActionResult     `json:"actions"`
	PerPartition    map[int32]float64  `json:"max_gap_ms_by_partition"`
	Owners          map[int32][]string `json:"owners_by_partition"`
	Errors          []string           `json:"errors,omitempty"`
}

// ActionResult reports the outage following one action.
type ActionResult struct {
	Action
	RanAt         time.Time `json:"ran_at"`
	Output        string    `json:"output"`
	OutageMs      float64   `json:"outage_ms"`
	PartitionsHit int       `json:"partitions_hit"`
}

type ack struct {
	partition int32
	sent      time.Time
	recv      time.Time
	instance  string
}

// Run executes the experiment.
func Run(ctx context.Context, o Options) (*Report, error) {
	n, err := o.Bus.Partitions(ctx, bus.TopicAccountEvents)
	if err != nil {
		return nil, err
	}
	if o.Grace == 0 {
		o.Grace = 20 * time.Second
	}
	rep := &Report{Partitions: n, PerPartition: map[int32]float64{}, Owners: map[int32][]string{}, RTT: map[string]float64{}}
	var mu sync.Mutex
	acks := map[string]ack{}
	var dupes int64

	subCtx, stopSub := context.WithCancel(ctx)
	defer stopSub()
	subReady := make(chan struct{})
	go func() {
		close(subReady)
		_ = o.Bus.Subscribe(subCtx, bus.SubscribeOptions{Topics: []string{bus.TopicProbes}, Start: bus.Latest},
			func(_ context.Context, recs []bus.Record) error {
				now := time.Now()
				mu.Lock()
				defer mu.Unlock()
				for _, r := range recs {
					env, err := events.Decode(r.Value)
					if err != nil || env.GetProbe() == nil {
						continue
					}
					p := env.GetProbe()
					if _, seen := acks[p.ProbeId]; seen {
						dupes++ // reprocessed after a failover: at-least-once delivery
						continue
					}
					acks[p.ProbeId] = ack{partition: p.Partition, sent: time.Unix(0, p.SentAtNs), recv: now, instance: p.Instance}
				}
				return nil
			})
	}()
	<-subReady
	time.Sleep(2 * time.Second) // let the subscription settle at the log end

	type sentProbe struct {
		id        string
		partition int32
		at        time.Time
	}
	var sent []sentProbe
	start := time.Now()
	actions := append([]Action(nil), o.Actions...)
	sort.Slice(actions, func(i, j int) bool { return actions[i].At < actions[j].At })
	var results []ActionResult
	t := time.NewTicker(o.Interval)
	defer t.Stop()
	seq := 0
	for time.Since(start) < o.Duration && ctx.Err() == nil {
		<-t.C
		for len(actions) > 0 && time.Since(start) >= actions[0].At {
			a := actions[0]
			actions = actions[1:]
			ar := ActionResult{Action: a, RanAt: time.Now()}
			out, err := exec.CommandContext(ctx, "sh", "-c", a.Cmd).CombinedOutput()
			ar.Output = string(out)
			if err != nil {
				rep.Errors = append(rep.Errors, fmt.Sprintf("%q: %v", a.Cmd, err))
			}
			fmt.Fprintf(os.Stderr, "[%5.1fs] ran %q\n", time.Since(start).Seconds(), a.Cmd)
			results = append(results, ar)
		}
		now := time.Now()
		for p := range n {
			seq++
			id := fmt.Sprintf("probe-%d-%d", p, seq)
			payload := events.Marshal(&pb.Probe{ProbeId: id, Partition: p, SentAtNs: now.UnixNano()}, events.Meta{})
			o.Bus.Produce(ctx, bus.Message{Topic: bus.TopicAccountEvents, Key: []byte(id), Value: payload, Partition: p}, nil)
			sent = append(sent, sentProbe{id: id, partition: p, at: now})
		}
	}
	fmt.Fprintf(os.Stderr, "sent %d probes; waiting %s for stragglers\n", len(sent), o.Grace)
	time.Sleep(o.Grace)
	stopSub()

	mu.Lock()
	defer mu.Unlock()
	rtt := hdrhistogram.New(1, 600_000_000, 3)
	// Per partition: an outage is the span during which probes were sent
	// but not processed, i.e. ack time minus send time of the slowest probe,
	// minus the normal processing time.
	byPart := map[int32][]ack{}
	for _, s := range sent {
		rep.Sent++
		a, ok := acks[s.id]
		if !ok {
			rep.Lost++
			continue
		}
		rep.Acked++
		_ = rtt.RecordValue(max(a.recv.Sub(a.sent).Microseconds(), 1))
		byPart[s.partition] = append(byPart[s.partition], a)
	}
	rep.Reprocessed = dupes
	for p, list := range byPart {
		sort.Slice(list, func(i, j int) bool { return list[i].sent.Before(list[j].sent) })
		var worst time.Duration
		owners := map[string]bool{}
		for _, a := range list {
			owners[a.instance] = true
			if d := a.recv.Sub(a.sent); d > worst {
				worst = d
			}
		}
		ms := float64(worst.Microseconds()) / 1000
		rep.PerPartition[p] = ms
		if ms > rep.MaxGapMs {
			rep.MaxGapMs, rep.MaxGapPartition = ms, p
		}
		for o := range owners {
			rep.Owners[p] = append(rep.Owners[p], o)
		}
		sort.Strings(rep.Owners[p])
	}
	// Outage attributed to each action: the worst probe latency among probes
	// sent within 30s after it.
	for i := range results {
		from := results[i].RanAt
		to := from.Add(30 * time.Second)
		if i+1 < len(results) && results[i+1].RanAt.Before(to) {
			to = results[i+1].RanAt
		}
		hit := map[int32]bool{}
		var worst time.Duration
		baseline := time.Duration(rtt.ValueAtQuantile(50)) * time.Microsecond
		for _, s := range sent {
			if s.at.Before(from) || s.at.After(to) {
				continue
			}
			a, ok := acks[s.id]
			if !ok {
				continue
			}
			d := a.recv.Sub(a.sent)
			if d > worst {
				worst = d
			}
			if d > 10*baseline+100*time.Millisecond {
				hit[s.partition] = true
			}
		}
		results[i].OutageMs = math.Round(float64(worst.Microseconds())/100) / 10
		results[i].PartitionsHit = len(hit)
	}
	rep.Actions = results
	rep.RTT = map[string]float64{
		"p50": float64(rtt.ValueAtQuantile(50)) / 1000, "p99": float64(rtt.ValueAtQuantile(99)) / 1000,
		"p999": float64(rtt.ValueAtQuantile(99.9)) / 1000, "max": float64(rtt.Max()) / 1000,
	}
	return rep, nil
}
