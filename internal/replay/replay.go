// Package replay rebuilds account state from the event log and compares it
// with the persisted read model. Because the engine writes state and its
// log checkpoint in one transaction, the two must match exactly: any
// difference means a fill was lost, applied twice, or applied wrongly.
package replay

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/posttrade"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// Options configures a verification run.
type Options struct {
	Bus      bus.Bus
	Store    store.Store
	Registry *domain.Registry
	Consumer string
	Log      *slog.Logger
}

// Report summarizes a verification run.
type Report struct {
	Records       int64           `json:"records"`
	Fills         int64           `json:"fills"`
	Poison        int64           `json:"poison_skipped"`
	Accounts      int             `json:"accounts"`
	Partitions    int             `json:"partitions"`
	Seconds       float64         `json:"seconds"`
	RecordsPerSec float64         `json:"records_per_sec"`
	FillsPerSec   float64         `json:"fills_per_sec"`
	Mismatches    []string        `json:"mismatches"`
	Checkpoints   map[int32]int64 `json:"checkpoints"`
}

// Verify replays account.events up to the read model's checkpoints and
// compares every account.
func Verify(ctx context.Context, o Options) (*Report, error) {
	ck, persisted, err := o.Store.ReadModelAt(ctx, o.Consumer)
	if err != nil {
		return nil, fmt.Errorf("read model: %w", err)
	}
	rep := &Report{Checkpoints: ck, Partitions: len(ck)}
	book := ledger.NewBook(o.Registry)
	pending := map[int32]bool{}
	for p, off := range ck {
		if off >= 0 {
			pending[p] = true
		}
	}
	start := time.Now()
	if len(pending) > 0 {
		rctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var env pb.Envelope
		err = o.Bus.Subscribe(rctx, bus.SubscribeOptions{Topics: []string{bus.TopicAccountEvents}, Start: bus.Earliest, MaxBatch: 50_000},
			func(_ context.Context, recs []bus.Record) error {
				for i := range recs {
					r := &recs[i]
					target, ok := ck[r.Partition]
					if !ok || r.Offset > target {
						continue
					}
					rep.Records++
					if events.DecodeInto(r.Value, &env) != nil {
						rep.Poison++
					} else if res, err := posttrade.ApplyLedgerEvent(book, r, &env); err != nil {
						rep.Poison++
					} else if res.Fill != nil && res.Changed {
						rep.Fills++
					}
					if r.Offset == target {
						delete(pending, r.Partition)
						if len(pending) == 0 {
							cancel()
						}
					}
				}
				return nil
			})
		if err != nil {
			return nil, err
		}
		if len(pending) > 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	rep.Seconds = time.Since(start).Seconds()
	if rep.Seconds > 0 {
		rep.RecordsPerSec = float64(rep.Records) / rep.Seconds
		rep.FillsPerSec = float64(rep.Fills) / rep.Seconds
	}
	rep.Accounts = len(persisted)
	rep.Mismatches = compare(book, persisted, o.Registry)
	return rep, nil
}

func compare(book *ledger.Book, persisted []store.AccountRow, reg *domain.Registry) []string {
	var out []string
	seen := map[string]bool{}
	for _, row := range persisted {
		seen[row.AccountID] = true
		a := book.Lookup(row.AccountID)
		if a == nil {
			out = append(out, fmt.Sprintf("%s: in read model but not in log", row.AccountID))
			continue
		}
		if a.Balance != row.Balance {
			out = append(out, fmt.Sprintf("%s: balance %s in read model, %s from log", row.AccountID, row.Balance, a.Balance))
		}
		got := map[string]store.PositionRow{}
		for _, p := range row.Positions {
			got[p.Symbol] = p
		}
		for id := range a.Positions {
			p := a.Positions[id]
			if p.Qty == 0 && p.Realized == 0 {
				continue
			}
			sym := reg.ByID(id).Symbol
			g, ok := got[sym]
			if !ok || g.Qty != p.Qty || g.AvgPrice != p.AvgPrice || g.Realized != p.Realized {
				out = append(out, fmt.Sprintf("%s %s: read model %+v, log qty=%s avg=%s realized=%s",
					row.AccountID, sym, g, p.Qty, p.AvgPrice, p.Realized))
			}
			delete(got, sym)
		}
		for sym := range got {
			out = append(out, fmt.Sprintf("%s %s: position in read model only", row.AccountID, sym))
		}
	}
	book.Each(func(a *ledger.Account) {
		if !seen[a.ID] {
			out = append(out, fmt.Sprintf("%s: in log but not in read model", a.ID))
		}
	})
	sort.Strings(out)
	if out == nil {
		out = []string{} // encode as [] rather than null
	}
	return out
}
