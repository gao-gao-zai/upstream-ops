package strategy

import (
	"fmt"

	"github.com/bejix/upstream-ops/backend/storage"
)

type routingTransitionChannel struct {
	PriorityBefore *int
	PriorityAfter  *int
	WeightBefore   *int
	WeightAfter    *int
}

type routingEndpoint struct {
	ID           int64
	Name         string
	HealthState  storage.HealthState
	HealthReason string
}

type routingGroupTransition struct {
	Group             string
	CurrentPrimary    []routingEndpoint
	ProposedPrimary   []routingEndpoint
	ScenariosPassed   bool
	DataBlockedReason string
}

type routingTransition struct {
	Groups   []routingGroupTransition
	Channels []routingTransitionChannel
}

type routingAuthorization struct {
	autoEligible          bool
	risk                  int
	reason                string
	blockedReason         string
	manualOverrideAllowed bool
}

func authorizeRoutingTransition(policy storage.StrategyPolicy, transition routingTransition) routingAuthorization {
	hasPriorityChange := false
	hasWeightChange := false
	hasHealthFailover := false
	hasUncertainSource := false
	hasUnsafeTarget := false
	unknownChannel := ""

	for _, channel := range transition.Channels {
		priorityChanged := changedInt(channel.PriorityBefore, channel.PriorityAfter)
		weightChanged := changedInt(channel.WeightBefore, channel.WeightAfter)
		hasPriorityChange = hasPriorityChange || priorityChanged
		hasWeightChange = hasWeightChange || weightChanged
	}

	for _, group := range transition.Groups {
		if !group.ScenariosPassed {
			// 压力场景未通过时自动执行必须停止，但人工介入必须保留：
			// 这正是渠道故障、需要在“短暂低毛利”与“留在坏渠道”之间
			// 做取舍的场景，把人工也一并封死会让可恢复的运营事故变成
			// 不可恢复的（例如主渠道已经 open 却无法切换）。
			// 与下方 unsafe_health_transition 保持一致。
			return routingAuthorization{
				risk:                  3,
				reason:                "scenario_failed",
				blockedReason:         "关联分组的基础压力场景未通过",
				manualOverrideAllowed: true,
			}
		}
		if group.DataBlockedReason != "" {
			return routingAuthorization{
				risk:   3,
				reason: "uncertain_model_cost",
			}
		}
		proposedIDs := make(map[int64]struct{}, len(group.ProposedPrimary))
		for _, channel := range group.ProposedPrimary {
			proposedIDs[channel.ID] = struct{}{}
			if channel.HealthState != storage.HealthStateHealthy && !allowedAutomaticTargetHealth(policy, channel.HealthState) {
				hasUnsafeTarget = true
				if channel.HealthState == storage.HealthStateUnknown && unknownChannel == "" {
					unknownChannel = channel.Name
				}
			}
		}
		for _, channel := range group.CurrentPrimary {
			if _, remainsPrimary := proposedIDs[channel.ID]; remainsPrimary {
				continue
			}
			switch channel.HealthState {
			case storage.HealthStateDegraded, storage.HealthStateOpen, storage.HealthStateManualOff:
				hasHealthFailover = true
			case storage.HealthStateHalfOpen:
				if !policy.AutoAllowHalfOpenSource {
					hasUncertainSource = true
				} else {
					hasHealthFailover = true
				}
			case storage.HealthStateUnknown:
				if !policy.AutoAllowUnknownSource {
					hasUncertainSource = true
					if unknownChannel == "" {
						unknownChannel = channel.Name
					}
				} else {
					hasHealthFailover = true
				}
			}
		}
	}

	if hasUnsafeTarget {
		blockedReason := unknownHealthBlockedReason(unknownChannel)
		return routingAuthorization{
			risk:                  3,
			reason:                "unsafe_health_transition",
			blockedReason:         blockedReason,
			manualOverrideAllowed: blockedReason != "",
		}
	}
	if hasUncertainSource {
		blockedReason := unknownHealthBlockedReason(unknownChannel)
		return routingAuthorization{
			risk:                  3,
			reason:                "uncertain_health_transition",
			blockedReason:         blockedReason,
			manualOverrideAllowed: blockedReason != "",
		}
	}
	if hasHealthFailover {
		return routingAuthorization{
			autoEligible: policy.AutoHealthFailover,
			risk:         2,
			reason:       "health_failover",
		}
	}
	if hasPriorityChange {
		auto := policy.AutoPriority
		if hasWeightChange {
			auto = auto && policy.AutoWeight
		}
		return routingAuthorization{
			autoEligible: auto,
			risk:         2,
			reason:       "route_cost_optimization",
		}
	}
	return routingAuthorization{
		autoEligible: hasWeightChange && policy.AutoWeight,
		risk:         1,
		reason:       "route_weight_optimization",
	}
}

func allowedAutomaticTargetHealth(policy storage.StrategyPolicy, state storage.HealthState) bool {
	switch state {
	case storage.HealthStateDegraded:
		return policy.AutoAllowDegradedTarget
	case storage.HealthStateHalfOpen:
		return policy.AutoAllowHalfOpenTarget
	case storage.HealthStateUnknown:
		return policy.AutoAllowUnknownTarget
	default:
		return false
	}
}
func changedInt(before, after *int) bool {
	return before != nil && after != nil && *before != *after
}

func unknownHealthBlockedReason(channel string) string {
	if channel == "" {
		return ""
	}
	return fmt.Sprintf("渠道 %s 健康状态未知，路由切换需要人工确认", channel)
}
