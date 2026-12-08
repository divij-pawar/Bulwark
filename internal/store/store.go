// Package store defines the read-model and checkpoint persistence used by
// the engine and the admin API. Postgres backs it in deployments; memstore
// backs single-process demo mode and unit tests.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/ledger"
)

// ErrNotFound is returned when a requested row does not exist.
var ErrNotFound = errors.New("not found")

// FillRow is a persisted execution.
type FillRow struct {
	FillID      string       `json:"fill_id"`
	OrderID     string       `json:"order_id"`
	AccountID   string       `json:"account_id"`
	Symbol      string       `json:"symbol"`
	Side        domain.Side  `json:"side"`
	Qty         domain.Fixed `json:"qty"`
	Price       domain.Fixed `json:"price"`
	Fee         domain.Fixed `json:"fee"`
	Liquidation bool         `json:"liquidation"`
	ExecTS      time.Time    `json:"exec_ts"`
	Partition   int32        `json:"-"`
	Offset      int64        `json:"-"`
}

// BreachRow is a limit breach. ClearedAt is nil while the breach is open.
type BreachRow struct {
	BreachID  string       `json:"breach_id"`
	AccountID string       `json:"account_id"`
	Type      string       `json:"type"`
	Severity  string       `json:"severity"`
	Symbol    string       `json:"symbol,omitempty"`
	Value     domain.Fixed `json:"value"`
	Limit     domain.Fixed `json:"limit"`
	OpenedAt  time.Time    `json:"opened_at"`
	ClearedAt *time.Time   `json:"cleared_at,omitempty"`
}

// SagaRow is the persisted state of an auto-deleverage saga.
type SagaRow struct {
	SagaID     string    `json:"saga_id"`
	AccountID  string    `json:"account_id"`
	Partition  int32     `json:"-"`
	State      string    `json:"state"`
	Attempt    int       `json:"attempt"`
	OpenOrders []string  `json:"open_orders"`
	Deadline   time.Time `json:"deadline"`
	StartedAt  time.Time `json:"started_at"`
	UpdatedAt  time.Time `json:"updated_at"`
	Detail     string    `json:"detail"`
}

// Active reports whether the saga still needs driving.
func (s *SagaRow) Active() bool { return s.State == "started" || s.State == "orders_sent" }

// OutboxRow is an event to publish after the transaction that created it
// commits. Partition is the account.events partition of the engine that
// owns the row, or -1 for rows owned by the admin relay.
type OutboxRow struct {
	ID        int64
	Partition int32
	Topic     string
	Key       string
	Payload   []byte
	CreatedAt time.Time
}

// EngineBatch is everything one engine flush writes, atomically.
type EngineBatch struct {
	Consumer    string
	Checkpoints map[int32]int64 // partition -> last applied offset
	Accounts    []*ledger.Account
	// ChangedPositions optionally limits which positions are written per
	// account: a bitmask of instrument IDs. Accounts absent from the map have
	// every position written.
	ChangedPositions map[string]uint64
	Fills            []FillRow
	Breaches         []BreachRow // inserts and clears (upsert by BreachID)
	Sagas            []SagaRow   // upsert by SagaID
	Outbox           []OutboxRow
}

// PartitionState is what an engine needs to take over a partition.
type PartitionState struct {
	Offset   int64 // last applied offset, -1 if none
	Accounts []*ledger.Account
	Sagas    []SagaRow
	Breaches []BreachRow // open breaches
	Outbox   []OutboxRow // committed but not yet published
}

// AuditEntry records an operator action.
type AuditEntry struct {
	ID      int64           `json:"id"`
	At      time.Time       `json:"at"`
	Actor   string          `json:"actor"`
	Action  string          `json:"action"`
	Target  string          `json:"target"`
	Details json.RawMessage `json:"details,omitempty"`
}

// DLQEntry is a record the engine could not process.
type DLQEntry struct {
	ID         int64      `json:"id"`
	Topic      string     `json:"topic"`
	Partition  int32      `json:"partition"`
	Offset     int64      `json:"offset"`
	Key        string     `json:"key"`
	Value      []byte     `json:"-"`
	Error      string     `json:"error"`
	CreatedAt  time.Time  `json:"created_at"`
	RedrivenAt *time.Time `json:"redriven_at,omitempty"`
}

// PositionRow is a read-model position.
type PositionRow struct {
	Symbol   string       `json:"symbol"`
	Qty      domain.Fixed `json:"qty"`
	AvgPrice domain.Fixed `json:"avg_price"`
	Realized domain.Fixed `json:"realized_pnl"`
}

// AccountRow is a read-model account.
type AccountRow struct {
	AccountID string        `json:"account_id"`
	Balance   domain.Fixed  `json:"balance"`
	Mode      string        `json:"mode"`
	Partition int32         `json:"partition"`
	Offset    int64         `json:"offset"`
	UpdatedAt time.Time     `json:"updated_at"`
	Positions []PositionRow `json:"positions"`
}

// AdminChange is one operator write: the control-state row (if any), the
// audit entry and the outbox event (if any) are committed together.
type AdminChange struct {
	ControlKey   string
	ControlValue json.RawMessage
	Audit        AuditEntry
	Outbox       OutboxRow
}

// Store is the persistence port.
type Store interface {
	// Engine.
	LoadPartition(ctx context.Context, consumer string, partition int32, reg *domain.Registry) (PartitionState, error)
	CommitEngine(ctx context.Context, b *EngineBatch) error
	DeleteOutbox(ctx context.Context, ids []int64) error
	AddDLQ(ctx context.Context, e DLQEntry) error

	// Admin.
	ApplyAdminChange(ctx context.Context, c AdminChange) error
	ControlState(ctx context.Context) (map[string]json.RawMessage, error)
	ClaimOutbox(ctx context.Context, partition int32, limit int) ([]OutboxRow, error)
	Account(ctx context.Context, id string) (AccountRow, error)
	Fills(ctx context.Context, account string, limit int) ([]FillRow, error)
	Breaches(ctx context.Context, account string, openOnly bool, limit int) ([]BreachRow, error)
	Sagas(ctx context.Context, account string, limit int) ([]SagaRow, error)
	Audit(ctx context.Context, limit int) ([]AuditEntry, error)
	DLQ(ctx context.Context, limit int) ([]DLQEntry, error)
	DLQEntry(ctx context.Context, id int64) (DLQEntry, error)
	MarkRedriven(ctx context.Context, id int64) error

	// Replay verification.
	AllAccounts(ctx context.Context) ([]AccountRow, error)
	// ReadModelAt returns the checkpoints and every account from one
	// consistent snapshot, so the two describe exactly the same log prefix.
	ReadModelAt(ctx context.Context, consumer string) (map[int32]int64, []AccountRow, error)
	ResetReadModel(ctx context.Context, consumer string) error

	Close()
}
