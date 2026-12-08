package posttrade

import (
	"sync"

	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
	"github.com/bulwark-rms/bulwark/internal/events"
)

// ControlView is the engine's copy of the risk.control topic: limits and
// account modes. It is written by one consumer goroutine and read by every
// worker.
type ControlView struct {
	mu       sync.RWMutex
	defaults domain.Limits
	limits   map[string]domain.Limits
	modes    map[string]domain.AccountMode
}

// NewControlView starts with configured default limits.
func NewControlView(defaults domain.Limits) *ControlView {
	return &ControlView{defaults: defaults, limits: map[string]domain.Limits{}, modes: map[string]domain.AccountMode{}}
}

// Apply folds in one control event.
func (c *ControlView) Apply(env *pb.Envelope) {
	ce := env.GetControl()
	if ce == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch k := ce.Kind.(type) {
	case *pb.ControlEvent_Limits:
		l := events.LimitsFromPB(k.Limits)
		if k.Limits.AccountId == "" {
			c.defaults = l
		} else {
			c.limits[k.Limits.AccountId] = l
		}
	case *pb.ControlEvent_AccountMode:
		c.modes[k.AccountMode.AccountId] = events.ModeFromPB(k.AccountMode.Mode)
	}
}

// Limits returns the effective limits for an account.
func (c *ControlView) Limits(account string) domain.Limits {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if l, ok := c.limits[account]; ok {
		return l
	}
	return c.defaults
}

// Mode returns the account's mode (active if never set).
func (c *ControlView) Mode(account string) domain.AccountMode {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if m, ok := c.modes[account]; ok {
		return m
	}
	return domain.ModeActive
}

// SetMode records a mode change the engine itself decided, so it does not
// act on stale state while its own control event is in flight.
func (c *ControlView) SetMode(account string, m domain.AccountMode) {
	c.mu.Lock()
	c.modes[account] = m
	c.mu.Unlock()
}
