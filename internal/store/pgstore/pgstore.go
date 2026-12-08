// Package pgstore implements store.Store on PostgreSQL with pgx.
package pgstore

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
	"github.com/bulwark-rms/bulwark/internal/store"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store is a Postgres-backed store.Store.
type Store struct {
	pool *pgxpool.Pool
	reg  *domain.Registry
}

// Open connects, retrying while the database starts, and runs migrations.
func Open(ctx context.Context, dsn string, maxConns int32, reg *domain.Registry) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	var pool *pgxpool.Pool
	for attempt := 0; ; attempt++ {
		pool, err = pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				break
			}
			pool.Close()
		}
		if attempt >= 30 {
			return nil, fmt.Errorf("connect postgres: %w", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	s := &Store{pool: pool, reg: reg}
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() { s.pool.Close() }

// migrate applies embedded migrations in order under an advisory lock so
// concurrent replicas starting together do not race.
func (s *Store) migrate(ctx context.Context) error {
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(727274)`); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(727274)`) //nolint:errcheck
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version int PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	for _, f := range files {
		base := strings.TrimPrefix(f, "migrations/")
		v, err := strconv.Atoi(strings.SplitN(base, "_", 2)[0])
		if err != nil {
			return fmt.Errorf("migration %s: bad version", f)
		}
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, v).Scan(&exists); err != nil {
			return err
		}
		if exists {
			continue
		}
		sql, err := migrations.ReadFile(f)
		if err != nil {
			return err
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("migration %s: %w", f, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, v); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

// --- engine -------------------------------------------------------------------

func (s *Store) LoadPartition(ctx context.Context, consumer string, p int32, reg *domain.Registry) (store.PartitionState, error) {
	st := store.PartitionState{Offset: -1}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return st, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	err = tx.QueryRow(ctx, `SELECT "offset" FROM checkpoints WHERE consumer = $1 AND partition = $2`, consumer, p).Scan(&st.Offset)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return st, err
	}

	accts := map[string]*ledger.Account{}
	rows, err := tx.Query(ctx, `SELECT account_id, "offset", balance FROM accounts WHERE partition = $1`, p)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var id string
		var off, bal int64
		if err := rows.Scan(&id, &off, &bal); err != nil {
			return st, err
		}
		a := ledger.NewAccount(id, reg.Len())
		a.Partition, a.Offset, a.Balance = p, off, domain.Fixed(bal)
		accts[id] = a
		st.Accounts = append(st.Accounts, a)
	}
	if err := rows.Err(); err != nil {
		return st, err
	}

	rows, err = tx.Query(ctx, `
		SELECT p.account_id, p.symbol, p.qty, p.avg_price, p.realized
		FROM positions p JOIN accounts a USING (account_id) WHERE a.partition = $1`, p)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var id, sym string
		var qty, avg, realized int64
		if err := rows.Scan(&id, &sym, &qty, &avg, &realized); err != nil {
			return st, err
		}
		in := reg.Lookup(sym)
		if a := accts[id]; a != nil && in != nil {
			a.Positions[in.ID] = ledger.Position{Qty: domain.Fixed(qty), AvgPrice: domain.Fixed(avg), Realized: domain.Fixed(realized)}
		}
	}
	if err := rows.Err(); err != nil {
		return st, err
	}

	rows, err = tx.Query(ctx, `
		SELECT saga_id, account_id, state, attempt, open_orders, deadline, started_at, updated_at, detail
		FROM sagas WHERE partition = $1 AND state IN ('started', 'orders_sent')`, p)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		r := store.SagaRow{Partition: p}
		if err := rows.Scan(&r.SagaID, &r.AccountID, &r.State, &r.Attempt, &r.OpenOrders, &r.Deadline, &r.StartedAt, &r.UpdatedAt, &r.Detail); err != nil {
			return st, err
		}
		st.Sagas = append(st.Sagas, r)
	}
	if err := rows.Err(); err != nil {
		return st, err
	}

	rows, err = tx.Query(ctx, `
		SELECT b.breach_id, b.account_id, b.type, b.severity, b.symbol, b.value, b.limit_value, b.opened_at
		FROM breaches b JOIN accounts a USING (account_id)
		WHERE a.partition = $1 AND b.cleared_at IS NULL`, p)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var b store.BreachRow
		var v, l int64
		if err := rows.Scan(&b.BreachID, &b.AccountID, &b.Type, &b.Severity, &b.Symbol, &v, &l, &b.OpenedAt); err != nil {
			return st, err
		}
		b.Value, b.Limit = domain.Fixed(v), domain.Fixed(l)
		st.Breaches = append(st.Breaches, b)
	}
	if err := rows.Err(); err != nil {
		return st, err
	}

	rows, err = tx.Query(ctx, `SELECT id, topic, key, payload, created_at FROM outbox WHERE partition = $1 ORDER BY id`, p)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		o := store.OutboxRow{Partition: p}
		if err := rows.Scan(&o.ID, &o.Topic, &o.Key, &o.Payload, &o.CreatedAt); err != nil {
			return st, err
		}
		st.Outbox = append(st.Outbox, o)
	}
	return st, rows.Err()
}

var fillColumns = []string{"fill_id", "order_id", "account_id", "symbol", "side", "qty", "price", "fee", "liquidation", "exec_ts", "partition", "offset"}

// CommitEngine writes a whole engine flush in one transaction: fills via
// COPY (the bulk-load path) and everything else as array-parameter upserts
// in a single pipelined batch.
//
// Fills need no ON CONFLICT clause: the checkpoint commits with them, and a
// restarted engine resumes after it, so a fill is never written twice. The
// primary key still guards that invariant: a violation fails the commit
// loudly instead of silently double-counting.
func (s *Store) CommitEngine(ctx context.Context, b *store.EngineBatch) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	if len(b.Fills) > 0 {
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"fills"}, fillColumns, pgx.CopyFromSlice(len(b.Fills), func(i int) ([]any, error) {
			f := &b.Fills[i]
			return []any{f.FillID, f.OrderID, f.AccountID, f.Symbol, int16(f.Side), int64(f.Qty), int64(f.Price),
				int64(f.Fee), f.Liquidation, f.ExecTS, f.Partition, f.Offset}, nil
		}))
		if err != nil {
			return fmt.Errorf("copy fills: %w", err)
		}
	}
	batch := &pgx.Batch{}

	if n := len(b.Accounts); n > 0 {
		ids := make([]string, n)
		parts := make([]int32, n)
		offs := make([]int64, n)
		bals := make([]int64, n)
		var pAcct, pSym []string
		var pQty, pAvg, pReal []int64
		for i, a := range b.Accounts {
			ids[i], parts[i], offs[i], bals[i] = a.ID, a.Partition, a.Offset, int64(a.Balance)
			mask, masked := b.ChangedPositions[a.ID]
			for id, p := range a.Positions {
				if masked && mask&(1<<uint(id)) == 0 {
					continue // unchanged since the last commit
				}
				if p.Qty == 0 && p.Realized == 0 && p.AvgPrice == 0 {
					continue
				}
				pAcct = append(pAcct, a.ID)
				pSym = append(pSym, s.reg.ByID(id).Symbol)
				pQty = append(pQty, int64(p.Qty))
				pAvg = append(pAvg, int64(p.AvgPrice))
				pReal = append(pReal, int64(p.Realized))
			}
		}
		batch.Queue(`
			INSERT INTO accounts (account_id, partition, "offset", balance, updated_at)
			SELECT *, now() FROM unnest($1::text[], $2::int[], $3::bigint[], $4::bigint[])
			ON CONFLICT (account_id) DO UPDATE
			SET partition = EXCLUDED.partition, "offset" = EXCLUDED."offset",
			    balance = EXCLUDED.balance, updated_at = now()`, ids, parts, offs, bals)
		if len(pAcct) > 0 {
			batch.Queue(`
				INSERT INTO positions (account_id, symbol, qty, avg_price, realized)
				SELECT * FROM unnest($1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[])
				ON CONFLICT (account_id, symbol) DO UPDATE
				SET qty = EXCLUDED.qty, avg_price = EXCLUDED.avg_price, realized = EXCLUDED.realized`,
				pAcct, pSym, pQty, pAvg, pReal)
		}
	}

	for _, br := range b.Breaches {
		batch.Queue(`
			INSERT INTO breaches (breach_id, account_id, type, severity, symbol, value, limit_value, opened_at, cleared_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (breach_id) DO UPDATE SET cleared_at = EXCLUDED.cleared_at, value = EXCLUDED.value`,
			br.BreachID, br.AccountID, br.Type, br.Severity, br.Symbol, int64(br.Value), int64(br.Limit), br.OpenedAt, br.ClearedAt)
	}
	for _, sg := range b.Sagas {
		batch.Queue(`
			INSERT INTO sagas (saga_id, account_id, partition, state, attempt, open_orders, deadline, started_at, updated_at, detail)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
			ON CONFLICT (saga_id) DO UPDATE SET state = EXCLUDED.state, attempt = EXCLUDED.attempt,
			    open_orders = EXCLUDED.open_orders, deadline = EXCLUDED.deadline,
			    updated_at = EXCLUDED.updated_at, detail = EXCLUDED.detail`,
			sg.SagaID, sg.AccountID, sg.Partition, sg.State, sg.Attempt, nonNil(sg.OpenOrders), sg.Deadline, sg.StartedAt, sg.UpdatedAt, sg.Detail)
	}
	outboxIdx := batch.Len()
	for _, o := range b.Outbox {
		batch.Queue(`INSERT INTO outbox (partition, topic, key, payload) VALUES ($1, $2, $3, $4) RETURNING id`,
			o.Partition, o.Topic, o.Key, o.Payload)
	}
	if len(b.Checkpoints) > 0 {
		parts := make([]int32, 0, len(b.Checkpoints))
		offs := make([]int64, 0, len(b.Checkpoints))
		for p, off := range b.Checkpoints {
			parts = append(parts, p)
			offs = append(offs, off)
		}
		batch.Queue(`
			INSERT INTO checkpoints (consumer, partition, "offset")
			SELECT $1, * FROM unnest($2::int[], $3::bigint[])
			ON CONFLICT (consumer, partition) DO UPDATE SET "offset" = EXCLUDED."offset"`, b.Consumer, parts, offs)
	}

	res := tx.SendBatch(ctx, batch)
	for i := 0; i < batch.Len(); i++ {
		if i >= outboxIdx && i < outboxIdx+len(b.Outbox) {
			if err := res.QueryRow().Scan(&b.Outbox[i-outboxIdx].ID); err != nil {
				res.Close()
				return fmt.Errorf("outbox insert: %w", err)
			}
			continue
		}
		if _, err := res.Exec(); err != nil {
			res.Close()
			return err
		}
	}
	if err := res.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func (s *Store) DeleteOutbox(ctx context.Context, ids []int64) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids)
	return err
}

func (s *Store) AddDLQ(ctx context.Context, e store.DLQEntry) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO dlq (topic, partition, "offset", key, value, error) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (topic, partition, "offset") DO NOTHING`,
		e.Topic, e.Partition, e.Offset, e.Key, e.Value, e.Error)
	return err
}

// --- admin --------------------------------------------------------------------

func (s *Store) ApplyAdminChange(ctx context.Context, c store.AdminChange) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if c.ControlKey != "" {
			if _, err := tx.Exec(ctx, `
			INSERT INTO control_state (key, value, updated_at) VALUES ($1, $2, now())
			ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
				c.ControlKey, c.ControlValue); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO audit_log (actor, action, target, details) VALUES ($1, $2, $3, $4)`,
			c.Audit.Actor, c.Audit.Action, c.Audit.Target, c.Audit.Details); err != nil {
			return err
		}
		if c.Outbox.Topic == "" {
			return nil
		}
		_, err := tx.Exec(ctx, `INSERT INTO outbox (partition, topic, key, payload) VALUES (-1, $1, $2, $3)`,
			c.Outbox.Topic, c.Outbox.Key, c.Outbox.Payload)
		return err
	})
}

func (s *Store) ControlState(ctx context.Context) (map[string]json.RawMessage, error) {
	rows, err := s.pool.Query(ctx, `SELECT key, value FROM control_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]json.RawMessage{}
	for rows.Next() {
		var k string
		var v []byte
		if err := rows.Scan(&k, &v); err != nil {
			return nil, err
		}
		out[k] = v
	}
	return out, rows.Err()
}

// ClaimOutbox leases rows with SKIP LOCKED semantics via an atomic UPDATE so
// several relays can run without double-publishing in the common case.
// Claims expire after 30s so a relay that died mid-publish cannot strand rows.
func (s *Store) ClaimOutbox(ctx context.Context, p int32, limit int) ([]store.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE outbox SET claimed_at = now()
		WHERE id IN (
			SELECT id FROM outbox
			WHERE partition = $1 AND (claimed_at IS NULL OR claimed_at < now() - interval '30 seconds')
			ORDER BY id LIMIT $2 FOR UPDATE SKIP LOCKED)
		RETURNING id, topic, key, payload, created_at`, p, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.OutboxRow
	for rows.Next() {
		o := store.OutboxRow{Partition: p}
		if err := rows.Scan(&o.ID, &o.Topic, &o.Key, &o.Payload, &o.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, rows.Err()
}

func (s *Store) Account(ctx context.Context, id string) (store.AccountRow, error) {
	var r store.AccountRow
	var bal int64
	err := s.pool.QueryRow(ctx, `SELECT account_id, balance, partition, "offset", updated_at FROM accounts WHERE account_id = $1`, id).
		Scan(&r.AccountID, &bal, &r.Partition, &r.Offset, &r.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, store.ErrNotFound
	}
	if err != nil {
		return r, err
	}
	r.Balance = domain.Fixed(bal)
	r.Positions, err = s.positions(ctx, id)
	return r, err
}

func (s *Store) positions(ctx context.Context, id string) ([]store.PositionRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT symbol, qty, avg_price, realized FROM positions WHERE account_id = $1 ORDER BY symbol`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.PositionRow
	for rows.Next() {
		var p store.PositionRow
		var q, a, r int64
		if err := rows.Scan(&p.Symbol, &q, &a, &r); err != nil {
			return nil, err
		}
		p.Qty, p.AvgPrice, p.Realized = domain.Fixed(q), domain.Fixed(a), domain.Fixed(r)
		if p.Qty != 0 || p.Realized != 0 {
			out = append(out, p)
		}
	}
	return out, rows.Err()
}

func (s *Store) ReadModelAt(ctx context.Context, consumer string) (map[int32]int64, []store.AccountRow, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck
	rows, err := tx.Query(ctx, `SELECT partition, "offset" FROM checkpoints WHERE consumer = $1`, consumer)
	if err != nil {
		return nil, nil, err
	}
	ck := map[int32]int64{}
	for rows.Next() {
		var p int32
		var off int64
		if err := rows.Scan(&p, &off); err != nil {
			return nil, nil, err
		}
		ck[p] = off
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	accts, err := allAccounts(ctx, tx)
	return ck, accts, err
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func (s *Store) AllAccounts(ctx context.Context) ([]store.AccountRow, error) {
	return allAccounts(ctx, s.pool)
}

func allAccounts(ctx context.Context, q querier) ([]store.AccountRow, error) {
	rows, err := q.Query(ctx, `
		SELECT a.account_id, a.balance, a.partition, a."offset", a.updated_at,
		       coalesce(array_agg(p.symbol ORDER BY p.symbol) FILTER (WHERE p.qty <> 0 OR p.realized <> 0), '{}'),
		       coalesce(array_agg(p.qty ORDER BY p.symbol) FILTER (WHERE p.qty <> 0 OR p.realized <> 0), '{}'),
		       coalesce(array_agg(p.avg_price ORDER BY p.symbol) FILTER (WHERE p.qty <> 0 OR p.realized <> 0), '{}'),
		       coalesce(array_agg(p.realized ORDER BY p.symbol) FILTER (WHERE p.qty <> 0 OR p.realized <> 0), '{}')
		FROM accounts a LEFT JOIN positions p USING (account_id)
		GROUP BY a.account_id ORDER BY a.account_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.AccountRow
	for rows.Next() {
		var r store.AccountRow
		var bal int64
		var syms []string
		var qty, avg, real []int64
		if err := rows.Scan(&r.AccountID, &bal, &r.Partition, &r.Offset, &r.UpdatedAt, &syms, &qty, &avg, &real); err != nil {
			return nil, err
		}
		r.Balance = domain.Fixed(bal)
		for i := range syms {
			r.Positions = append(r.Positions, store.PositionRow{Symbol: syms[i], Qty: domain.Fixed(qty[i]), AvgPrice: domain.Fixed(avg[i]), Realized: domain.Fixed(real[i])})
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) Fills(ctx context.Context, account string, limit int) ([]store.FillRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT fill_id, order_id, account_id, symbol, side, qty, price, fee, liquidation, exec_ts
		FROM fills WHERE ($1 = '' OR account_id = $1) ORDER BY exec_ts DESC LIMIT $2`, account, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.FillRow
	for rows.Next() {
		var f store.FillRow
		var side int16
		var q, p, fee int64
		if err := rows.Scan(&f.FillID, &f.OrderID, &f.AccountID, &f.Symbol, &side, &q, &p, &fee, &f.Liquidation, &f.ExecTS); err != nil {
			return nil, err
		}
		f.Side, f.Qty, f.Price, f.Fee = domain.Side(side), domain.Fixed(q), domain.Fixed(p), domain.Fixed(fee)
		out = append(out, f)
	}
	return out, rows.Err()
}

func (s *Store) Breaches(ctx context.Context, account string, openOnly bool, limit int) ([]store.BreachRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT breach_id, account_id, type, severity, symbol, value, limit_value, opened_at, cleared_at
		FROM breaches WHERE ($1 = '' OR account_id = $1) AND (NOT $2 OR cleared_at IS NULL)
		ORDER BY opened_at DESC LIMIT $3`, account, openOnly, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.BreachRow
	for rows.Next() {
		var b store.BreachRow
		var v, l int64
		if err := rows.Scan(&b.BreachID, &b.AccountID, &b.Type, &b.Severity, &b.Symbol, &v, &l, &b.OpenedAt, &b.ClearedAt); err != nil {
			return nil, err
		}
		b.Value, b.Limit = domain.Fixed(v), domain.Fixed(l)
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Store) Sagas(ctx context.Context, account string, limit int) ([]store.SagaRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT saga_id, account_id, partition, state, attempt, open_orders, deadline, started_at, updated_at, detail
		FROM sagas WHERE ($1 = '' OR account_id = $1) ORDER BY started_at DESC LIMIT $2`, account, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.SagaRow
	for rows.Next() {
		var r store.SagaRow
		if err := rows.Scan(&r.SagaID, &r.AccountID, &r.Partition, &r.State, &r.Attempt, &r.OpenOrders, &r.Deadline, &r.StartedAt, &r.UpdatedAt, &r.Detail); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) Audit(ctx context.Context, limit int) ([]store.AuditEntry, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, at, actor, action, target, details FROM audit_log ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.AuditEntry
	for rows.Next() {
		var a store.AuditEntry
		var d []byte
		if err := rows.Scan(&a.ID, &a.At, &a.Actor, &a.Action, &a.Target, &d); err != nil {
			return nil, err
		}
		a.Details = d
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) DLQ(ctx context.Context, limit int) ([]store.DLQEntry, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, topic, partition, "offset", key, error, created_at, redriven_at FROM dlq ORDER BY id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []store.DLQEntry
	for rows.Next() {
		var e store.DLQEntry
		if err := rows.Scan(&e.ID, &e.Topic, &e.Partition, &e.Offset, &e.Key, &e.Error, &e.CreatedAt, &e.RedrivenAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) DLQEntry(ctx context.Context, id int64) (store.DLQEntry, error) {
	var e store.DLQEntry
	err := s.pool.QueryRow(ctx, `
		SELECT id, topic, partition, "offset", key, value, error, created_at, redriven_at FROM dlq WHERE id = $1`, id).
		Scan(&e.ID, &e.Topic, &e.Partition, &e.Offset, &e.Key, &e.Value, &e.Error, &e.CreatedAt, &e.RedrivenAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return e, store.ErrNotFound
	}
	return e, err
}

func (s *Store) MarkRedriven(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE dlq SET redriven_at = now() WHERE id = $1`, id)
	return err
}

// ResetReadModel drops everything derived from the log so it can be rebuilt
// by replay. Control state, audit and the DLQ are not derived and are kept.
func (s *Store) ResetReadModel(ctx context.Context, consumer string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM checkpoints WHERE consumer = $1`, consumer); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `TRUNCATE positions, accounts, fills, breaches, sagas`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM outbox WHERE partition >= 0`)
		return err
	})
}
