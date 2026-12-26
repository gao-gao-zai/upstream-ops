package strategy

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const plannerV2Version = 21

func hasV2Groups(policy storage.StrategyPolicy) bool {
	for _, control := range policy.GroupPriceControls {
		if control.DecisionV2 {
			return true
		}
	}
	return false
}

// Mixed-mode plans keep the legacy global cooldown on legacy routes.
// V2 uses actual applied routing actions, covering partial runs too. New
// incidents skip ordinary optimization cooldowns but not a prior failover.
func (s *Service) applyV2Cooldowns(policy storage.StrategyPolicy, pending []pendingAction, now time.Time) {
	if !hasV2Groups(policy) || policy.CooldownMinutes <= 0 || s.repo == nil {
		return
	}
	duration := time.Duration(policy.CooldownMinutes) * time.Minute
	history, err := s.repo.RecentRoutingChanges(now.Add(-duration))
	last, legacyErr := s.repo.LastSuccessfulExecution()
	for i := range pending {
		action := &pending[i]
		if !action.autoEligible || action.actionType != "set_group_routing" {
			continue
		}
		reason := ""
		var until time.Time
		if action.impact["decision_v2"] != true {
			if legacyErr != nil && !errors.Is(legacyErr, gorm.ErrRecordNotFound) {
				reason = "无法核对执行冷却记录"
			} else if last != nil && last.FinishedAt != nil {
				until = last.FinishedAt.Add(duration)
			}
		} else if err != nil {
			reason = "无法核对分组路由冷却记录"
		} else {
			resources := pendingActionResources(*action, i)
			for _, prior := range history {
				if action.reason == "health_failover" && (prior.ReasonCode == "route_weight_optimization" || prior.ReasonCode == "route_cost_optimization") {
					continue
				}
				priorResources := recommendationActionResources(prior, -1)
				// Early group-routing records may have only a ScopeID and
				// channel patches, without an affected_groups projection.
				for _, group := range recommendationActionGroups(prior) {
					priorResources = append(priorResources, "group:"+group)
				}
				for _, resource := range priorResources {
					if slices.Contains(resources, resource) && prior.ExecutedAt.Add(duration).After(until) {
						until = prior.ExecutedAt.Add(duration)
					}
				}
			}
		}
		if now.Before(until) {
			reason = fmt.Sprintf("路由自动执行冷却至 %s", until.Format(time.RFC3339))
			action.impact["retry_after"] = until
		}
		if reason != "" {
			action.autoEligible = false
			action.impact["automation_block_reasons"] = []string{reason}
		}
	}
}

// Run under executeMu, before creating any standalone run or native command.
// Rebuild on current evidence, then compare complete selected bundles. This
// also rejects a price-only remainder after a linked routing proposal changed.
// Recovery of a previously submitted command uses the receipt path instead.
func (s *Service) recheckV2(plan *storage.RecommendationPlan, selected []storage.RecommendationAction, state *downstream.ControlState, automatic bool) error {
	policy, err := s.repo.Policy()
	if errors.Is(err, gorm.ErrRecordNotFound) && plan.PlannerVersion < plannerV2Version {
		return nil // Legacy plans could be created without a stored policy.
	}
	if err != nil {
		return err
	}
	if plan.PlannerVersion != plannerV2Version && !hasV2Groups(*policy) {
		return nil
	}
	version, ok := numberInt(decodeMap(plan.SummaryJSON)["policy_version"])
	if !ok || policy.Version != version || policy.ID != plan.PolicyID || !policy.Enabled ||
		policy.Mode == "observe" || automatic && policy.Mode != "execute" ||
		plan.PlannerVersion != plannerV2Version || !hasV2Groups(*policy) {
		return errors.New("V2 接管范围、策略版本或运行模式已变化，请重新评估")
	}
	if s.downstreams == nil || s.margins == nil {
		return errors.New("无法复核 V2 执行依据")
	}
	instance, err := s.downstreams.Get()
	if err != nil {
		return err
	}
	id, known := numberInt(decodeMap(plan.SummaryJSON)["downstream_id"])
	if !known || id <= 0 || uint(id) != instance.ID {
		return errors.New("V2 计划所属下游已变化，请重新评估")
	}
	if !instance.Enabled {
		return errors.New("下游实例已停用")
	}
	now := time.Now()
	facts, err := s.margins.ListFacts(instance.ID, now.Add(-24*time.Hour), now)
	if err != nil {
		return err
	}
	hour, err := s.margins.ListFacts(instance.ID, now.Add(-time.Hour), now)
	if err != nil {
		return err
	}
	signals, summary, err := s.healthSignals(instance.ID)
	if err != nil {
		return err
	}
	_, actions, _, err := s.buildPlan(*policy, state, facts, hour, signals, summary, "preflight", now)
	if err != nil {
		return err
	}
	return compareLiveBundles(selected, actions, automatic)
}

func compareLiveBundles(selected, current []storage.RecommendationAction, automatic bool) error {
	wanted := map[string]bool{}
	signature := func(a storage.RecommendationAction) string {
		return digest([]any{a.ExecutionGroup, a.ActionType, a.ScopeID, a.BeforeJSON, a.AfterJSON,
			a.ReasonCode, a.BlockedReason, decodeMap(a.ImpactJSON)["decision_revision"]})
	}
	var before, after []string
	for _, a := range selected {
		wanted[a.ExecutionGroup] = true
		before = append(before, signature(a))
	}
	for _, a := range current {
		if !wanted[a.ExecutionGroup] {
			continue
		}
		if a.ActionType == "notify_only" || automatic && (!a.AutoEligible || a.BlockedReason != "") {
			return errors.New("执行前复核未通过，健康、授权或冷却门禁已变化")
		}
		after = append(after, signature(a))
	}
	slices.Sort(before)
	slices.Sort(after)
	if len(before) == 0 || !slices.Equal(before, after) {
		return errors.New("执行前复核发现计费、健康或关联动作已变化，请重新评估")
	}
	return nil
}
