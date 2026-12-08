package events

import (
	pb "github.com/bulwark-rms/bulwark/gen/bulwark/v1"
	"github.com/bulwark-rms/bulwark/internal/domain"
)

// SideFromPB converts a wire side; unspecified maps to 0.
func SideFromPB(s pb.Side) domain.Side {
	switch s {
	case pb.Side_SIDE_BUY:
		return domain.Buy
	case pb.Side_SIDE_SELL:
		return domain.Sell
	}
	return 0
}

// SideToPB converts a domain side.
func SideToPB(s domain.Side) pb.Side {
	if s == domain.Buy {
		return pb.Side_SIDE_BUY
	}
	return pb.Side_SIDE_SELL
}

// ModeFromPB converts an account mode.
func ModeFromPB(m pb.AccountMode) domain.AccountMode {
	switch m {
	case pb.AccountMode_ACCOUNT_MODE_REDUCE_ONLY:
		return domain.ModeReduceOnly
	case pb.AccountMode_ACCOUNT_MODE_KILLED:
		return domain.ModeKilled
	}
	return domain.ModeActive
}

// ModeToPB converts an account mode.
func ModeToPB(m domain.AccountMode) pb.AccountMode {
	switch m {
	case domain.ModeReduceOnly:
		return pb.AccountMode_ACCOUNT_MODE_REDUCE_ONLY
	case domain.ModeKilled:
		return pb.AccountMode_ACCOUNT_MODE_KILLED
	}
	return pb.AccountMode_ACCOUNT_MODE_ACTIVE
}

// LimitsFromPB converts wire limits.
func LimitsFromPB(l *pb.Limits) domain.Limits {
	return domain.Limits{
		MaxOrderQty:         domain.Fixed(l.MaxOrderQty),
		MaxOrderNotional:    domain.Fixed(l.MaxOrderNotional),
		MaxPositionNotional: domain.Fixed(l.MaxPositionNotional),
		MaxGrossNotional:    domain.Fixed(l.MaxGrossNotional),
		MaxNetNotional:      domain.Fixed(l.MaxNetNotional),
		MaxVaR99:            domain.Fixed(l.MaxVar_99),
		OrdersPerSecond:     l.OrdersPerSecond,
		OrderBurst:          l.OrderBurst,
		PriceBandBps:        l.PriceBandBps,
	}
}

// LimitsToPB converts domain limits.
func LimitsToPB(account string, l domain.Limits) *pb.Limits {
	return &pb.Limits{
		AccountId:           account,
		MaxOrderQty:         int64(l.MaxOrderQty),
		MaxOrderNotional:    int64(l.MaxOrderNotional),
		MaxPositionNotional: int64(l.MaxPositionNotional),
		MaxGrossNotional:    int64(l.MaxGrossNotional),
		MaxNetNotional:      int64(l.MaxNetNotional),
		MaxVar_99:           int64(l.MaxVaR99),
		OrdersPerSecond:     l.OrdersPerSecond,
		OrderBurst:          l.OrderBurst,
		PriceBandBps:        l.PriceBandBps,
	}
}

// ControlKey returns the compaction key for a control event, so the
// compacted topic retains exactly the latest value of each setting.
func ControlKey(c *pb.ControlEvent) string {
	switch k := c.Kind.(type) {
	case *pb.ControlEvent_KillSwitch:
		if k.KillSwitch.Scope == pb.KillScope_KILL_SCOPE_GLOBAL {
			return "kill/global"
		}
		return "kill/symbol/" + k.KillSwitch.Symbol
	case *pb.ControlEvent_AccountMode:
		return "mode/" + k.AccountMode.AccountId
	case *pb.ControlEvent_Limits:
		if k.Limits.AccountId == "" {
			return "limits/default"
		}
		return "limits/" + k.Limits.AccountId
	}
	return "unknown"
}
