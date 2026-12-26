package notify

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type groupDecision struct {
	Group   string `json:"group"`
	Kind    string `json:"decision_kind"`
	Blocked bool   `json:"blocked"`
}

type groupPlan struct {
	plan         storage.RecommendationPlan
	DownstreamID uint            `json:"downstream_id"`
	Groups       []groupDecision `json:"groups"`
	actions      []storage.RecommendationAction
	completedAt  time.Time
}

type groupStrategy struct {
	policy   *storage.StrategyPolicy
	plans    []groupPlan
	failedAt time.Time
}

// Evaluate may swallow auto-execution errors (including a missing native grant).
// A completed evaluation with no applied routing action is terminal. A newly
// generated plan by itself can still be awaiting the automatic executor.
func loadGroupStrategy(db *gorm.DB, since time.Time) (groupStrategy, error) {
	var result groupStrategy
	policy, err := storage.NewStrategies(db).Policy()
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return result, err
	}
	if err == nil {
		result.policy = policy
	}

	var events []storage.EventRecord
	err = db.Select("occurred_at, type, data_json").Where("occurred_at >= ? AND type IN ?", since, []string{
		"strategy.evaluation.failed", "strategy.evaluation.completed",
	}).Order("occurred_at DESC").Limit(128).Find(&events).Error
	if err != nil {
		return result, err
	}
	done := map[uint]time.Time{}
	for _, event := range events {
		var data struct {
			PlanID uint     `json:"plan_id"`
			Causes []string `json:"cause_types"`
		}
		if json.Unmarshal([]byte(event.DataJSON), &data) != nil || !slices.Contains(data.Causes, "health.channel.state_changed") {
			continue
		}
		if event.Type == "strategy.evaluation.failed" && result.failedAt.IsZero() {
			result.failedAt = event.OccurredAt
		} else if data.PlanID > 0 && done[data.PlanID].IsZero() {
			done[data.PlanID] = event.OccurredAt
		}
	}

	var plans []storage.RecommendationPlan
	// An unchanged plan may be reused by a new evaluation.
	reused := make([]uint, 0, len(done))
	for id := range done {
		reused = append(reused, id)
	}
	if err := db.Select("id, status, observation_at, summary_json").Where("observation_at >= ? OR id IN ?", since, reused).
		Order("observation_at DESC, id DESC").Limit(64).Find(&plans).Error; err != nil {
		return result, err
	}
	if len(plans) == 0 {
		return result, nil
	}
	ids := make([]uint, 0, len(plans))
	for _, plan := range plans {
		ids = append(ids, plan.ID)
	}
	var actions []storage.RecommendationAction
	if err := db.Select("plan_id, action_type, status, reason_code, impact_json, auto_eligible, blocked_reason, executed_at").
		Where("plan_id IN ? AND action_type = ?", ids, "set_group_routing").Find(&actions).Error; err != nil {
		return result, err
	}
	byPlan := make(map[uint][]storage.RecommendationAction)
	for _, action := range actions {
		byPlan[action.PlanID] = append(byPlan[action.PlanID], action)
	}
	for _, plan := range plans {
		view := groupPlan{plan: plan, actions: byPlan[plan.ID], completedAt: done[plan.ID]}
		if json.Unmarshal([]byte(plan.SummaryJSON), &view) == nil {
			result.plans = append(result.plans, view)
		}
	}
	return result, nil
}

func routingAffects(action storage.RecommendationAction, name string) bool {
	var impact struct {
		Groups   []string `json:"groups"`
		Affected []string `json:"affected_groups"`
	}
	return action.ActionType == "set_group_routing" && json.Unmarshal([]byte(action.ImpactJSON), &impact) == nil &&
		(slices.Contains(impact.Affected, name) || slices.Contains(impact.Groups, name))
}

func (s groupStrategy) assess(state *storage.GroupIncident, canTrigger bool) string {
	for _, p := range s.plans {
		completed := !p.completedAt.Before(*state.OpenedAt)
		if (!completed && p.plan.ObservationAt.Before(*state.OpenedAt)) || (p.DownstreamID != 0 && p.DownstreamID != state.DownstreamID) {
			continue
		}
		i := slices.IndexFunc(p.Groups, func(d groupDecision) bool { return d.Group == state.GroupName })
		if i < 0 {
			continue
		}
		d := p.Groups[i]
		for _, action := range p.actions {
			if !routingAffects(action, state.GroupName) || (action.ReasonCode != "health_failover" && d.Kind != "failover") {
				continue
			}
			switch action.Status {
			case "failed", "compensated", "conflicted", "rejected":
				state.PlanID = p.plan.ID
				return "execution_failed"
			case "applied":
				if action.ExecutedAt != nil && action.ExecutedAt.After(*state.OpenedAt) &&
					slices.Contains([]string{"applied", "partially_applied", "applied_with_blocks"}, p.plan.Status) {
					state.PlanID, state.AppliedAt = p.plan.ID, action.ExecutedAt
					return ""
				}
			}
			state.PlanID = p.plan.ID
			if action.BlockedReason != "" || !action.AutoEligible {
				return "confirmation_required"
			}
			switch p.plan.Status {
			case "failed", "compensated", "conflicted", "rejected":
				return "plan_failed"
			}
			if completed {
				return "execution_unconfirmed"
			}
			// Eligibility describes the action, not whether the executor
			// is enabled. Observe mode also generates eligible actions.
			return s.automationFailure(*state.OpenedAt)
		}
		if d.Blocked || d.Kind == "blocked" || completed {
			state.PlanID = p.plan.ID
			if d.Blocked || d.Kind == "blocked" {
				return "blocked"
			}
			return "no_action"
		}
	}
	if reason := s.automationFailure(*state.OpenedAt); reason != "" {
		return reason
	}
	if !canTrigger {
		return "no_signal"
	}
	return ""
}

func (s groupStrategy) automationFailure(openedAt time.Time) string {
	if !s.failedAt.Before(openedAt) {
		return "evaluation_failed"
	}
	if s.policy == nil || !s.policy.Enabled || s.policy.Mode != "execute" || !s.policy.AutoHealthFailover {
		return "disabled"
	}
	if !slices.Contains(s.policy.EventTriggers, "channel_health_changed") {
		return "trigger_disabled"
	}
	return ""
}
