package replay

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
	"github.com/bulwark-rms/bulwark/internal/store"
	"github.com/bulwark-rms/bulwark/internal/store/memstore"
)

// Engine output verified against a replay of the same log must match, and
// tampering with the read model must be detected.
func TestVerifyMatchesEngineAndDetectsTampering(t *testing.T) {
	reg, _ := domain.NewRegistry([]domain.Instrument{
		{Symbol: "BTC-PERP", Kind: domain.Perp, InitialMarginRate: domain.MustParse("0.1"), MaintMarginRate: domain.MustParse("0.05")},
	})
	b := bus.NewMem(4, 0)
	st := memstore.New(reg)
	marks := market.NewMarks(1)
	marks.Set(0, domain.MustParse("50000"))
	eng := posttrade.New(posttrade.Options{
		Registry: reg, Bus: b, Store: st, Control: posttrade.NewControlView(domain.Limits{}), Marks: marks,
		VaR: posttrade.NewVaRModel(reg, 0.8, 0.999), Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		CommitInterval: 5 * time.Millisecond, SnapshotInterval: time.Hour, SagaMaxAttempts: 1, TargetMaintRatio: 0.5,
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = b.JoinGroup(ctx, bus.GroupOptions{Group: "e", Topic: bus.TopicAccountEvents, Member: "m", PollInterval: 5 * time.Millisecond}, eng.NewWorker("m"))
	}()
	produce := func(key string, payload *pb.Envelope) {
		if err := b.ProduceSync(ctx, bus.Keyed(bus.TopicAccountEvents, key, events.Encode(payload))); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 50 {
		acct := fmt.Sprintf("a%d", i%7)
		if i < 7 {
			produce(acct, events.New(&pb.Deposit{AccountId: acct, Amount: int64(domain.FromInt(1_000_000))}, events.Meta{}))
		}
		side := pb.Side_SIDE_BUY
		if i%3 == 0 {
			side = pb.Side_SIDE_SELL
		}
		produce(acct, events.New(&pb.Fill{FillId: fmt.Sprint(i), AccountId: acct, Symbol: "BTC-PERP", Side: side,
			Qty: int64(domain.MustParse("0.1")), Price: int64(domain.FromInt(int64(49_000 + i*37))), Fee: 1000}, events.Meta{}))
	}
	produce("x", events.New(&pb.Fill{FillId: "poison", AccountId: "x", Symbol: "NOPE"}, events.Meta{}))
	ends, _ := b.EndOffsets(ctx, bus.TopicAccountEvents)
	deadline := time.Now().Add(5 * time.Second)
	for {
		ck, _, _ := st.ReadModelAt(ctx, "engine")
		caught := true
		for p, end := range ends {
			if end > 0 && ck[p] != end-1 {
				caught = false
			}
		}
		if caught {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("engine did not catch up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done

	rep, err := Verify(context.Background(), Options{Bus: b, Store: st, Registry: reg, Consumer: "engine"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Mismatches) != 0 || rep.Fills != 50 || rep.Poison != 1 || rep.Accounts != 7 {
		t.Fatalf("clean verify: %+v", rep)
	}

	// Tamper: apply one fill twice to the persisted state.
	_, accts, _ := st.ReadModelAt(context.Background(), "engine")
	a := ledger.NewAccount(accts[0].AccountID, 1)
	a.Balance = accts[0].Balance + 1
	a.Partition, a.Offset = accts[0].Partition, accts[0].Offset
	for _, p := range accts[0].Positions {
		a.Positions[0] = ledger.Position{Qty: p.Qty, AvgPrice: p.AvgPrice, Realized: p.Realized}
	}
	if err := st.CommitEngine(context.Background(), &store.EngineBatch{Consumer: "engine", Accounts: []*ledger.Account{a}}); err != nil {
		t.Fatal(err)
	}
	rep, err = Verify(context.Background(), Options{Bus: b, Store: st, Registry: reg, Consumer: "engine"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Mismatches) != 1 {
		t.Fatalf("tampering not detected exactly once: %v", rep.Mismatches)
	}
}
