package bus

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

type recordingHandler struct {
	mu       sync.Mutex
	name     string
	owned    map[int32]bool
	seen     map[string]int
	overlaps *int
	shared   *sync.Mutex
	ownerOf  map[int32]string
}

func (h *recordingHandler) Assigned(_ context.Context, _ string, ps []int32) (map[int32]int64, error) {
	h.shared.Lock()
	defer h.shared.Unlock()
	for _, p := range ps {
		if o := h.ownerOf[p]; o != "" {
			*h.overlaps++
		}
		h.ownerOf[p] = h.name
		h.owned[p] = true
	}
	return nil, nil
}

func (h *recordingHandler) Revoked(_ context.Context, _ string, ps []int32) {
	h.shared.Lock()
	defer h.shared.Unlock()
	for _, p := range ps {
		delete(h.owned, p)
		h.ownerOf[p] = ""
	}
}

func (h *recordingHandler) Handle(_ context.Context, recs []Record) error {
	h.shared.Lock()
	defer h.shared.Unlock()
	for _, r := range recs {
		h.seen[string(r.Value)]++
	}
	return nil
}

func (h *recordingHandler) Tick(context.Context) {}

// Every record is delivered, and no partition ever has two owners, even as
// members join and leave mid-stream.
func TestMemGroupHandoff(t *testing.T) {
	m := NewMem(8, 0)
	ctx := context.Background()
	var shared sync.Mutex
	seen := map[string]int{}
	overlaps := 0
	ownerOf := map[int32]string{}
	newH := func(name string) *recordingHandler {
		return &recordingHandler{name: name, owned: map[int32]bool{}, seen: seen, overlaps: &overlaps, shared: &shared, ownerOf: ownerOf}
	}
	run := func(name string) context.CancelFunc {
		c, cancel := context.WithCancel(ctx)
		go func() {
			_ = m.JoinGroup(c, GroupOptions{Group: "g", Topic: "t", Member: name, PollInterval: 5 * time.Millisecond}, newH(name))
		}()
		return cancel
	}
	stopA := run("a")
	const n = 20_000
	for i := range n {
		if err := m.ProduceSync(ctx, Keyed("t", fmt.Sprint(i%97), []byte(fmt.Sprint(i)))); err != nil {
			t.Fatal(err)
		}
		switch i {
		case 5_000:
			defer run("b")()
		case 10_000:
			stopA()
		case 15_000:
			defer run("c")()
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		shared.Lock()
		got := len(seen)
		shared.Unlock()
		if got == n || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	shared.Lock()
	defer shared.Unlock()
	if len(seen) != n {
		t.Fatalf("delivered %d distinct records, want %d", len(seen), n)
	}
	if overlaps != 0 {
		t.Fatalf("%d partitions were assigned while still owned", overlaps)
	}
}
