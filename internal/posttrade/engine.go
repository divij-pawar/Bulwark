// Package posttrade is the streaming post-trade risk engine. It consumes
// account.events as a consumer group, so each account is owned by exactly
// one worker at a time, and maintains positions, P&L, exposure, margin and
// VaR. It persists the read model and its log checkpoint in one
// transaction, which makes replay after a crash or rebalance exactly-once in
// effect, and it drives the auto-deleverage saga for accounts that fall
// below maintenance margin.
package posttrade

import (
	"context"
	"log/slog"
	"time"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/bus"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/market"
	"github.com/bulwark-rms/bulwark/internal/store"
)

// SnapshotSink receives account snapshots for low-latency reads (Redis).
type SnapshotSink interface {
	PutSnapshots(ctx context.Context, snaps []*pb.AccountSnapshot) error
}

// Options configures the engine.
type Options struct {
	Registry         *domain.Registry
	Bus              bus.Bus
	Store            store.Store
	Sink             SnapshotSink
	Control          *ControlView
	Marks            *market.Marks
	VaR              *VaRModel
	Log              *slog.Logger
	Consumer         string // checkpoint namespace, e.g. "engine"
	CommitInterval   time.Duration
	SnapshotInterval time.Duration
	MTMInterval      time.Duration
	SagaStepTimeout  time.Duration
	SagaMaxAttempts  int
	TargetMaintRatio float64
}

// Engine holds what workers share. Workers are created per group member.
type Engine struct {
	o Options
}

// New creates an engine.
func New(o Options) *Engine {
	if o.Consumer == "" {
		o.Consumer = "engine"
	}
	if o.MTMInterval == 0 {
		o.MTMInterval = 250 * time.Millisecond
	}
	return &Engine{o: o}
}

// Options returns the engine options.
func (e *Engine) Options() Options { return e.o }

// NewWorker returns a bus.GroupHandler for one consumer-group member.
func (e *Engine) NewWorker(member string) *Worker {
	return newWorker(e, member)
}
