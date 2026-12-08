package pgstore

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// Runs against a real Postgres when BULWARK_TEST_POSTGRES_DSN is set (CI's
// compose job, or `docker compose up postgres` locally).
func TestCommitAndLoadRoundTrip(t *testing.T) {
	dsn := os.Getenv("BULWARK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("BULWARK_TEST_POSTGRES_DSN not set")
	}
	ctx := context.Background()
	dsn = scratchDatabase(t, ctx, dsn)
	reg, _ := domain.NewRegistry([]domain.Instrument{
		{Symbol: "BTC-PERP", Kind: domain.Perp, InitialMarginRate: domain.MustParse("0.1"), MaintMarginRate: domain.MustParse("0.05")},
		{Symbol: "ETH-PERP", Kind: domain.Perp, InitialMarginRate: domain.MustParse("0.1"), MaintMarginRate: domain.MustParse("0.05")},
	})
	s, err := Open(ctx, dsn, 4, reg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	consumer := "test-" + time.Now().Format("150405.000000")
	part := int32(900 + time.Now().Nanosecond()%99)

	a := ledger.NewAccount(consumer+"-a", 2)
	a.Partition, a.Offset, a.Balance = part, 41, domain.MustParse("1000.5")
	a.Positions[1] = ledger.Position{Qty: domain.MustParse("-2"), AvgPrice: domain.MustParse("3000"), Realized: domain.MustParse("12.5")}
	b := &store.EngineBatch{
		Consumer: consumer, Checkpoints: map[int32]int64{part: 42}, Accounts: []*ledger.Account{a},
		Fills: []store.FillRow{{FillID: consumer + "-f1", OrderID: "o", AccountID: a.ID, Symbol: "ETH-PERP", Side: domain.Sell,
			Qty: domain.MustParse("2"), Price: domain.MustParse("3000"), ExecTS: time.Now(), Partition: part, Offset: 41}},
		Sagas: []store.SagaRow{{SagaID: consumer + "-s", AccountID: a.ID, Partition: part, State: "orders_sent", Attempt: 1,
			OpenOrders: []string{"liq-1"}, Deadline: time.Now().Add(time.Minute), StartedAt: time.Now(), UpdatedAt: time.Now()}},
		Outbox: []store.OutboxRow{{Partition: part, Topic: "risk.sagas", Key: a.ID, Payload: []byte("x")}},
	}
	if err := s.CommitEngine(ctx, b); err != nil {
		t.Fatal(err)
	}
	if b.Outbox[0].ID == 0 {
		t.Fatal("outbox id not returned")
	}
	st, err := s.LoadPartition(ctx, consumer, part, reg)
	if err != nil {
		t.Fatal(err)
	}
	if st.Offset != 42 || len(st.Accounts) != 1 || len(st.Sagas) != 1 || len(st.Outbox) != 1 {
		t.Fatalf("loaded %+v", st)
	}
	got := st.Accounts[0]
	if got.Balance != a.Balance || got.Positions[1] != a.Positions[1] || got.Offset != 41 {
		t.Fatalf("account round trip: %+v", got)
	}
	// The primary key rejects a duplicate fill rather than double-counting.
	if err := s.CommitEngine(ctx, &store.EngineBatch{Consumer: consumer, Fills: b.Fills}); err == nil {
		t.Fatal("duplicate fill was accepted")
	}
	if err := s.DeleteOutbox(ctx, []int64{b.Outbox[0].ID}); err != nil {
		t.Fatal(err)
	}
}

// scratchDatabase creates a throwaway database next to the one in dsn and
// drops it when the test ends, so the test never writes into a database that
// a running system (and its replay verification) depends on.
func scratchDatabase(t *testing.T, ctx context.Context, dsn string) string {
	t.Helper()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("bulwark_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		admin.Close(ctx)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer admin.Close(ctx)
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	return withDatabase(t, dsn, name)
}

// withDatabase returns dsn pointing at database name, for both URL and
// keyword/value connection strings.
func withDatabase(t *testing.T, dsn, name string) string {
	t.Helper()
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		u.Path = "/" + name
		return u.String()
	}
	return dsn + " dbname=" + name
}
