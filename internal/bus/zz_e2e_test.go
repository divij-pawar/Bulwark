package bus_test

import (
	"context"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/bulwark-rms/bulwark/internal/bus"
)

func TestProduceConsumeLatency(t *testing.T) {
	k, err := bus.NewKafka(bus.KafkaOptions{Brokers: []string{"localhost:9092"}, ClientID: "e2etest", Linger: time.Microsecond})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	var lat []time.Duration
	go k.Subscribe(ctx, bus.SubscribeOptions{Topics: []string{"risk.probes"}, Start: bus.Latest}, func(_ context.Context, recs []bus.Record) error {
		now := time.Now()
		mu.Lock()
		defer mu.Unlock()
		for _, r := range recs {
			ns, _ := strconv.ParseInt(string(r.Value), 10, 64)
			lat = append(lat, now.Sub(time.Unix(0, ns)))
		}
		return nil
	})
	time.Sleep(3 * time.Second)
	for range 60 {
		_ = k.ProduceSync(ctx, bus.Keyed("risk.probes", "x", []byte(strconv.FormatInt(time.Now().UnixNano(), 10))))
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second)
	mu.Lock()
	defer mu.Unlock()
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("n=%d produce->consume p50 %s p90 %s max %s", len(lat), lat[len(lat)/2], lat[len(lat)*9/10], lat[len(lat)-1])
}
