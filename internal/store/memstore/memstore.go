// Package memstore is an in-memory store.Store with the same transactional
// semantics as Postgres (each call is atomic), for demo mode and tests.
package memstore

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// Store is safe for concurrent use.
type Store struct {
	mu          sync.Mutex
	checkpoints map[string]int64 // consumer/partition
	accounts    map[string]*ledger.Account
	updated     map[string]time.Time
	fills       []store.FillRow
	fillIDs     map[string]bool
	breaches    map[string]*store.BreachRow
	sagas       map[string]*store.SagaRow
	outbox      map[int64]*store.OutboxRow
	claimed     map[int64]time.Time
	nextOutbox  int64
	control     map[string]json.RawMessage
	audit       []store.AuditEntry
	dlq         []store.DLQEntry
	reg         *domain.Registry
	maxFills    int
}

// New creates an empty store. Fill history is capped to bound memory.
func New(reg *domain.Registry) *Store {
	return &Store{
		checkpoints: map[string]int64{}, accounts: map[string]*ledger.Account{}, updated: map[string]time.Time{},
		fillIDs: map[string]bool{}, breaches: map[string]*store.BreachRow{},
		sagas: map[string]*store.SagaRow{}, outbox: map[int64]*store.OutboxRow{},
		claimed: map[int64]time.Time{}, control: map[string]json.RawMessage{},
		reg: reg, maxFills: 200_000,
	}
}

func ckey(consumer string, p int32) string { return consumer + "/" + strconv.Itoa(int(p)) }

func (s *Store) LoadPartition(_ context.Context, consumer string, p int32, _ *domain.Registry) (store.PartitionState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := store.PartitionState{Offset: -1}
	if off, ok := s.checkpoints[ckey(consumer, p)]; ok {
		st.Offset = off
	}
	for _, a := range s.accounts {
		if a.Partition == p {
			st.Accounts = append(st.Accounts, a.Clone())
		}
	}
	for _, sg := range s.sagas {
		if sg.Partition == p && sg.Active() {
			c := *sg
			c.OpenOrders = slices.Clone(sg.OpenOrders)
			st.Sagas = append(st.Sagas, c)
		}
	}
	inPartition := map[string]bool{}
	for _, a := range st.Accounts {
		inPartition[a.ID] = true
	}
	for _, b := range s.breaches {
		if b.ClearedAt == nil && inPartition[b.AccountID] {
			st.Breaches = append(st.Breaches, *b)
		}
	}
	for _, o := range s.outbox {
		if o.Partition == p {
			st.Outbox = append(st.Outbox, *o)
		}
	}
	sort.Slice(st.Outbox, func(i, j int) bool { return st.Outbox[i].ID < st.Outbox[j].ID })
	return st, nil
}

func (s *Store) CommitEngine(_ context.Context, b *store.EngineBatch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for p, off := range b.Checkpoints {
		s.checkpoints[ckey(b.Consumer, p)] = off
	}
	now := time.Now()
	for _, a := range b.Accounts {
		s.accounts[a.ID] = a.Clone()
		s.updated[a.ID] = now
	}
	for _, f := range b.Fills {
		if s.fillIDs[f.FillID] {
			continue
		}
		s.fillIDs[f.FillID] = true
		s.fills = append(s.fills, f)
	}
	if over := len(s.fills) - s.maxFills; over > 0 {
		for _, f := range s.fills[:over] {
			delete(s.fillIDs, f.FillID)
		}
		s.fills = slices.Clone(s.fills[over:])
	}
	for _, br := range b.Breaches {
		c := br
		s.breaches[br.BreachID] = &c
	}
	for _, sg := range b.Sagas {
		c := sg
		c.OpenOrders = slices.Clone(sg.OpenOrders)
		s.sagas[sg.SagaID] = &c
	}
	for i := range b.Outbox {
		s.nextOutbox++
		b.Outbox[i].ID = s.nextOutbox
		c := b.Outbox[i]
		s.outbox[c.ID] = &c
	}
	return nil
}

func (s *Store) DeleteOutbox(_ context.Context, ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range ids {
		delete(s.outbox, id)
		delete(s.claimed, id)
	}
	return nil
}

func (s *Store) AddDLQ(_ context.Context, e store.DLQEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e.ID = int64(len(s.dlq) + 1)
	e.CreatedAt = time.Now()
	s.dlq = append(s.dlq, e)
	return nil
}

func (s *Store) ApplyAdminChange(_ context.Context, c store.AdminChange) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.ControlKey != "" {
		s.control[c.ControlKey] = c.ControlValue
	}
	c.Audit.ID = int64(len(s.audit) + 1)
	if c.Audit.At.IsZero() {
		c.Audit.At = time.Now()
	}
	s.audit = append(s.audit, c.Audit)
	if c.Outbox.Topic == "" {
		return nil
	}
	s.nextOutbox++
	c.Outbox.ID = s.nextOutbox
	c.Outbox.Partition = -1
	c.Outbox.CreatedAt = time.Now()
	s.outbox[c.Outbox.ID] = &c.Outbox
	return nil
}

func (s *Store) ControlState(context.Context) (map[string]json.RawMessage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]json.RawMessage, len(s.control))
	for k, v := range s.control {
		out[k] = v
	}
	return out, nil
}

// ClaimOutbox returns unclaimed rows; a claim expires after 30s so a relay
// that died mid-publish does not strand them.
func (s *Store) ClaimOutbox(_ context.Context, p int32, limit int) ([]store.OutboxRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var out []store.OutboxRow
	for id, o := range s.outbox {
		if o.Partition != p {
			continue
		}
		if t, ok := s.claimed[id]; ok && now.Sub(t) < 30*time.Second {
			continue
		}
		out = append(out, *o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) > limit {
		out = out[:limit]
	}
	for _, o := range out {
		s.claimed[o.ID] = now
	}
	return out, nil
}

func (s *Store) accountRow(a *ledger.Account) store.AccountRow {
	r := store.AccountRow{AccountID: a.ID, Balance: a.Balance, Mode: a.Mode.String(), Partition: a.Partition, Offset: a.Offset, UpdatedAt: s.updated[a.ID]}
	for id, p := range a.Positions {
		if p.Qty != 0 || p.Realized != 0 {
			r.Positions = append(r.Positions, store.PositionRow{
				Symbol: s.reg.ByID(id).Symbol, Qty: p.Qty, AvgPrice: p.AvgPrice, Realized: p.Realized,
			})
		}
	}
	return r
}

func (s *Store) Account(_ context.Context, id string) (store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.accounts[id]
	if a == nil {
		return store.AccountRow{}, store.ErrNotFound
	}
	return s.accountRow(a), nil
}

func (s *Store) ReadModelAt(_ context.Context, consumer string) (map[int32]int64, []store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ck := map[int32]int64{}
	prefix := consumer + "/"
	for k, v := range s.checkpoints {
		if strings.HasPrefix(k, prefix) {
			p, _ := strconv.Atoi(k[len(prefix):])
			ck[int32(p)] = v
		}
	}
	return ck, s.allAccountsLocked(), nil
}

func (s *Store) AllAccounts(context.Context) ([]store.AccountRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.allAccountsLocked(), nil
}

func (s *Store) allAccountsLocked() []store.AccountRow {
	out := make([]store.AccountRow, 0, len(s.accounts))
	for _, a := range s.accounts {
		out = append(out, s.accountRow(a))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AccountID < out[j].AccountID })
	return out
}

func (s *Store) Fills(_ context.Context, account string, limit int) ([]store.FillRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.FillRow
	for i := len(s.fills) - 1; i >= 0 && len(out) < limit; i-- {
		if account == "" || s.fills[i].AccountID == account {
			out = append(out, s.fills[i])
		}
	}
	return out, nil
}

func (s *Store) Breaches(_ context.Context, account string, openOnly bool, limit int) ([]store.BreachRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.BreachRow
	for _, b := range s.breaches {
		if (account == "" || b.AccountID == account) && (!openOnly || b.ClearedAt == nil) {
			out = append(out, *b)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OpenedAt.After(out[j].OpenedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) Sagas(_ context.Context, account string, limit int) ([]store.SagaRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.SagaRow
	for _, sg := range s.sagas {
		if account == "" || sg.AccountID == account {
			out = append(out, *sg)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.After(out[j].StartedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *Store) Audit(_ context.Context, limit int) ([]store.AuditEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.AuditEntry
	for i := len(s.audit) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, s.audit[i])
	}
	return out, nil
}

func (s *Store) DLQ(_ context.Context, limit int) ([]store.DLQEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []store.DLQEntry
	for i := len(s.dlq) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, s.dlq[i])
	}
	return out, nil
}

func (s *Store) DLQEntry(_ context.Context, id int64) (store.DLQEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id < 1 || int(id) > len(s.dlq) {
		return store.DLQEntry{}, store.ErrNotFound
	}
	return s.dlq[id-1], nil
}

func (s *Store) MarkRedriven(_ context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id < 1 || int(id) > len(s.dlq) {
		return store.ErrNotFound
	}
	now := time.Now()
	s.dlq[id-1].RedrivenAt = &now
	return nil
}

func (s *Store) ResetReadModel(_ context.Context, consumer string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.checkpoints {
		if len(k) > len(consumer) && k[:len(consumer)+1] == consumer+"/" {
			delete(s.checkpoints, k)
		}
	}
	s.accounts = map[string]*ledger.Account{}
	s.fills, s.fillIDs = nil, map[string]bool{}
	s.breaches = map[string]*store.BreachRow{}
	s.sagas = map[string]*store.SagaRow{}
	for id, o := range s.outbox {
		if o.Partition >= 0 {
			delete(s.outbox, id)
		}
	}
	return nil
}

func (s *Store) Close() {}
