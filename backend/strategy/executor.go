package strategy

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/storage"
)

type ExecutionDetail struct {
	storage.StrategyExecutionRun
	Steps []storage.StrategyExecutionStep `json:"steps"`
}

func (s *Service) Approve(planID uint, actor string) (*PlanDetail, error) {
	plan, err := s.repo.Plan(planID)
	if err != nil {
		return nil, err
	}
	if plan.Status != "ready" && plan.Status != "approval_required" {
		return nil, errors.New("当前计划不能审批")
	}
	if time.Now().After(plan.ValidUntil) {
		_ = s.repo.UpdatePlanStatus(planID, "superseded", "计划已过期")
		return nil, errors.New("计划已过期，请重新评估")
	}
	if actor == "" {
		actor = "operator"
	}
	if err := s.repo.ApprovePlan(planID, actor, time.Now()); err != nil {
		return nil, err
	}
	s.publish(context.Background(), eventbus.Event{
		Type:          "strategy.plan.approved",
		Source:        "strategy",
		AggregateType: "strategy_plan",
		AggregateID:   fmt.Sprint(planID),
		Summary:       "策略计划已批准",
		Data:          map[string]any{"plan_id": planID, "actor": actor},
	})
	return s.Plan(planID)
}

func (s *Service) Reject(planID uint, reason string) error {
	plan, err := s.repo.Plan(planID)
	if err != nil {
		return err
	}
	if plan.Status == "executing" || plan.Status == "applied" || plan.Status == "partially_applied" || plan.Status == "applied_with_blocks" {
		return errors.New("执行中或已有动作执行的计划不能拒绝")
	}
	if reason == "" {
		reason = "人工拒绝"
	}
	if err := s.repo.UpdatePlanStatus(planID, "rejected", reason); err != nil {
		return err
	}
	s.publish(context.Background(), eventbus.Event{
		Type:          "strategy.plan.rejected",
		Source:        "strategy",
		AggregateType: "strategy_plan",
		AggregateID:   fmt.Sprint(planID),
		Severity:      eventbus.SeverityWarning,
		Summary:       "策略计划已拒绝",
		Data:          map[string]any{"plan_id": planID, "reason": reason},
	})
	return nil
}

func (s *Service) Execute(ctx context.Context, planID uint, actor string) (*ExecutionDetail, error) {
	return s.execute(ctx, planID, 0, actor, false, "", false)
}

func (s *Service) ExecuteAction(ctx context.Context, planID, actionID uint, actor string) (*ExecutionDetail, error) {
	if actionID == 0 {
		return nil, errors.New("动作 ID 无效")
	}
	return s.execute(ctx, planID, actionID, actor, false, "", false)
}

func (s *Service) ConfirmAndExecuteAction(ctx context.Context, planID, actionID uint, actor, reason string) (*ExecutionDetail, error) {
	if actionID == 0 {
		return nil, errors.New("动作 ID 无效")
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return nil, errors.New("请填写人工确认理由")
	}
	return s.execute(ctx, planID, actionID, actor, true, reason, false)
}

func (s *Service) execute(ctx context.Context, planID, actionID uint, actor string, confirmBlocked bool, confirmationReason string, automatic bool) (*ExecutionDetail, error) {
	if source, ok := s.control.(interface{ NativeDataEnabled() bool }); ok && source.NativeDataEnabled() {
		return nil, downstream.ErrNativeWriteNotReady
	}
	s.executeMu.Lock()
	defer s.executeMu.Unlock()

	plan, err := s.repo.Plan(planID)
	if err != nil {
		return nil, err
	}
	if !canExecutePlan(plan.Status) {
		return nil, errors.New("当前计划不能执行")
	}
	if time.Now().After(plan.ValidUntil) {
		status := "superseded"
		if plan.Status == "partially_applied" || plan.Status == "applied_with_blocks" {
			status = plan.Status
		}
		_ = s.repo.UpdatePlanStatus(planID, status, "剩余动作已过期，请重新评估")
		return nil, errors.New("计划已过期，请重新评估")
	}
	actions, err := s.repo.Actions(planID)
	if err != nil {
		return nil, err
	}
	if actor == "" {
		actor = "operator"
	}
	selection, err := selectExecutionActions(actions, actionID, confirmBlocked, automatic)
	if err != nil {
		return nil, err
	}
	executable := selection.actions
	hasRatioAction := false
	for _, action := range executable {
		if action.ActionType == "set_group_ratio" {
			hasRatioAction = true
			break
		}
	}
	if automatic && hasRatioAction {
		policy, policyErr := s.repo.Policy()
		if policyErr != nil {
			return nil, policyErr
		}
		summary := decodeMap(plan.SummaryJSON)
		plannedVersion, ok := numberInt(summary["policy_version"])
		if !ok || plannedVersion != policy.Version {
			_ = s.repo.UpdatePlanStatus(planID, "superseded", "策略配置已变化")
			return nil, errors.New("策略配置已变化，请重新生成建议")
		}
		if gateErr := s.validateAutomaticRatioActions(executable, *policy, time.Now()); gateErr != nil {
			return nil, gateErr
		}
	}
	if err := s.validateExecutionScenarios(planID, executable); err != nil {
		return nil, err
	}
	state, err := s.control.ReadControlState(ctx)
	if err != nil {
		return nil, err
	}
	expectedHash := plan.BaseStateHash
	if previous, previousErr := s.repo.LastAppliedRunForPlan(planID); previousErr == nil {
		expectedHash = previous.FinalStateHash
	}
	if state.Hash != expectedHash {
		_ = s.repo.UpdatePlanStatus(planID, "conflicted", "下游配置已变化")
		return nil, errors.New("下游配置已变化，请重新生成建议")
	}
	if err := s.recheckV2(plan, executable, state, automatic); err != nil {
		return nil, err
	}
	for _, confirmationAction := range selection.confirmations {
		confirmedAt := time.Now()
		if err := s.repo.ConfirmAction(confirmationAction.ID, actor, confirmationReason, confirmedAt); err != nil {
			return nil, err
		}
		s.publish(ctx, eventbus.Event{
			Type:          "strategy.action.confirmed",
			Source:        "strategy",
			AggregateType: "strategy_action",
			AggregateID:   fmt.Sprint(confirmationAction.ID),
			CorrelationID: fmt.Sprintf("strategy-plan-%d", planID),
			Severity:      eventbus.SeverityWarning,
			Summary:       "策略动作已人工确认",
			Data: map[string]any{
				"plan_id": planID, "action_id": confirmationAction.ID, "actor": actor,
				"reason": confirmationReason, "blocked_reason": confirmationAction.BlockedReason,
			},
		})
	}

	run := &storage.StrategyExecutionRun{PlanID: planID, Status: "running", StartedAt: time.Now(), InitialStateHash: state.Hash}
	if err := s.repo.CreateRun(run); err != nil {
		return nil, err
	}
	s.publish(ctx, eventbus.Event{
		Type:          "strategy.execution.started",
		Source:        "strategy",
		AggregateType: "strategy_execution",
		AggregateID:   fmt.Sprint(run.ID),
		CorrelationID: fmt.Sprintf("strategy-plan-%d", planID),
		Summary:       "策略执行已开始",
		Data:          map[string]any{"run_id": run.ID, "plan_id": planID, "actor": actor, "action_count": len(executable)},
	})
	_ = s.repo.UpdatePlanStatus(planID, "executing", "")
	applied := make([]storage.RecommendationAction, 0, len(executable))
	for _, action := range executable {
		_ = s.repo.UpdateActionExecution(action.ID, "executing", actor, &run.ID, nil)
		s.publish(ctx, eventbus.Event{
			Type:          "strategy.action.started",
			Source:        "strategy",
			AggregateType: "strategy_action",
			AggregateID:   fmt.Sprint(action.ID),
			CorrelationID: fmt.Sprintf("strategy-run-%d", run.ID),
			Summary:       "策略动作已开始",
			Data:          map[string]any{"run_id": run.ID, "plan_id": planID, "action_id": action.ID, "action_type": action.ActionType, "sequence": action.Sequence},
		})
		step, stepErr := s.executeAction(ctx, run.ID, action)
		if stepErr != nil {
			run.Status = "failed"
			run.ErrorMessage = stepErr.Error()
			now := time.Now()
			run.FinishedAt = &now
			toCompensate := append(append([]storage.RecommendationAction(nil), applied...), action)
			compensated := s.compensate(ctx, run.ID, toCompensate)
			actionStatus := "failed"
			if compensated {
				run.Status = "compensated"
				run.CompensationState = "complete"
				actionStatus = "compensated"
			} else if len(applied) > 0 {
				run.CompensationState = "failed"
			}
			for _, reverted := range toCompensate {
				_ = s.repo.UpdateActionExecution(reverted.ID, actionStatus, actor, &run.ID, nil)
			}
			_ = s.repo.SaveRun(run)
			s.syncPlanStatus(planID, run.Status, now)
			s.publish(ctx, eventbus.Event{
				Type:          "strategy.execution.failed",
				Source:        "strategy",
				AggregateType: "strategy_execution",
				AggregateID:   fmt.Sprint(run.ID),
				Severity:      eventbus.SeverityError,
				Summary:       "策略执行失败",
				Data:          map[string]any{"run_id": run.ID, "plan_id": planID, "error": stepErr.Error(), "status": run.Status},
			})
			s.publish(ctx, eventbus.Event{
				Type:          "strategy.action.failed",
				Source:        "strategy",
				AggregateType: "strategy_action",
				AggregateID:   fmt.Sprint(action.ID),
				Severity:      eventbus.SeverityError,
				Summary:       "策略动作执行失败",
				Data:          map[string]any{"run_id": run.ID, "plan_id": planID, "action_id": action.ID, "error": stepErr.Error()},
			})
			detail, _ := s.Execution(run.ID)
			return detail, fmt.Errorf("执行动作 %d 失败: %w", step.Sequence, stepErr)
		}
		executedAt := time.Now()
		_ = s.repo.UpdateActionExecution(action.ID, "applied", actor, &run.ID, &executedAt)
		applied = append(applied, action)
		s.publish(ctx, eventbus.Event{
			Type:          "strategy.action.succeeded",
			Source:        "strategy",
			AggregateType: "strategy_action",
			AggregateID:   fmt.Sprint(action.ID),
			CorrelationID: fmt.Sprintf("strategy-run-%d", run.ID),
			Summary:       "策略动作执行成功",
			Data: map[string]any{
				"run_id": run.ID, "plan_id": planID, "action_id": action.ID,
				"action_type": action.ActionType, "sequence": action.Sequence,
				"before": decodeMap(action.BeforeJSON), "after": decodeMap(action.AfterJSON), "impact": decodeMap(action.ImpactJSON),
			},
		})
		run.FinalStateHash = step.AfterHash
	}
	run.Status = "applied"
	now := time.Now()
	run.FinishedAt = &now
	if err := s.repo.SaveRun(run); err != nil {
		return nil, err
	}
	s.syncPlanStatus(planID, "partially_applied", now)
	s.publish(ctx, eventbus.Event{
		Type:          "strategy.execution.completed",
		Source:        "strategy",
		AggregateType: "strategy_execution",
		AggregateID:   fmt.Sprint(run.ID),
		CorrelationID: fmt.Sprintf("strategy-plan-%d", planID),
		Summary:       "策略执行已完成",
		Data:          map[string]any{"run_id": run.ID, "plan_id": planID, "action_count": len(applied), "status": run.Status},
	})
	return s.Execution(run.ID)
}

func (s *Service) validateAutomaticRatioActions(actions []storage.RecommendationAction, policy storage.StrategyPolicy, now time.Time) error {
	// Plans can outlive a settlement refresh. Never let an old floor-repair
	// exemption bypass a newly observed billing-unit mismatch.
	var blocked map[string]bool
	for _, action := range actions {
		if action.ActionType != "set_group_ratio" {
			continue
		}
		before, beforeOK := numberFloat(decodeMap(action.BeforeJSON)["ratio"])
		after, afterOK := numberFloat(decodeMap(action.AfterJSON)["ratio"])
		if !beforeOK || !afterOK || before <= 0 || after <= 0 {
			return fmt.Errorf("倍率动作 %d 参数无效", action.ID)
		}
		direction := "lower"
		if after > before {
			direction = "raise"
		}
		impact := decodeMap(action.ImpactJSON)
		if blocked == nil && s.downstreams != nil && s.margins != nil {
			item, err := s.downstreams.Get()
			if err != nil {
				return err
			}
			facts, err := s.margins.ListFacts(item.ID, now.Add(-24*time.Hour), now)
			if err != nil {
				return err
			}
			blocked = make(map[string]bool)
			for _, fact := range facts {
				if fact.CalculationVersion == storage.NativeNonRatioCalculation {
					blocked[strings.TrimSpace(fact.DownstreamGroup)] = true
				}
			}
		}
		if blocked[action.ScopeID] || impact["pricing_evidence_source"] == "unverified_billing_basis" {
			return fmt.Errorf("分组 %s 计费口径未核实，不能自动调价", action.ScopeID)
		}
		prefix := direction
		revenue, _ := numberFloat(impact[prefix+"_revenue"])
		coverage, _ := numberFloat(impact[prefix+"_coverage"])
		emergency, _ := impact["emergency_raise"].(bool)
		// 成本底线修复是算术结论，必须与规划阶段使用同一套豁免，否则
		// 计划阶段放行、执行阶段又按证据门禁拒绝，缺口依然无法恢复。
		costFloorBreach, _ := impact["cost_floor_breach"].(bool)
		control := storage.EffectiveStrategyPriceControlForGroup(policy, action.ScopeID)
		if (direction == "raise" && !control.AutoRaisePrice) || (direction == "lower" && !control.AutoLowerPrice) {
			return fmt.Errorf("分组 %s 未明确允许该方向的自动调价", action.ScopeID)
		}
		if direction == "raise" && !withinRaiseLimit((after-before)/before, raiseLimit(policy, control, emergency)) {
			return fmt.Errorf("分组 %s 的涨价超过单次自动涨幅上限", action.ScopeID)
		}
		if impact["pricing_evidence_source"] == "contract" {
			control = contractPricingControl(control)
		}
		control.LowerConfirmations = 1
		if costFloorBreach && direction == "raise" {
			control = costFloorRepairControl(control)
		}
		assessment := s.assessRatioAutomation(action.ScopeID, direction, before, after, storage.MarginAggregate{
			Revenue: revenue, CoverageRate: coverage,
		}, control, emergency, now)
		if !assessment.eligible {
			return fmt.Errorf("倍率动作 %d 的自动执行门禁已变化：%s", action.ID, strings.Join(assessment.reasons, "；"))
		}
	}
	return nil
}

func canExecutePlan(status string) bool {
	switch status {
	case "ready", "approved", "approval_required", "partially_applied", "applied_with_blocks", "failed", "compensated":
		return true
	default:
		return false
	}
}

func (s *Service) syncPlanStatus(planID uint, fallback string, at time.Time) {
	actions, err := s.repo.Actions(planID)
	if err != nil {
		return
	}
	actions = normalizeRecommendationActions(actions)
	total, applied, pending, blocked := 0, 0, 0, 0
	for _, action := range actions {
		if action.ActionType == "notify_only" {
			continue
		}
		total++
		if action.Status == "applied" {
			applied++
		} else if action.BlockedReason != "" && action.ConfirmedAt == nil {
			blocked++
		} else {
			pending++
		}
	}
	status := fallback
	if total > 0 && applied == total {
		status = "applied"
	} else if applied > 0 && pending == 0 && blocked > 0 {
		status = "applied_with_blocks"
	} else if applied > 0 {
		status = "partially_applied"
	}
	_ = s.repo.MarkPlanExecuted(planID, status, at)
	_ = s.repo.UpdatePlanStatus(planID, status, intrinsicPlanBlockedReason(actions))
}

func (s *Service) validateExecutionScenarios(planID uint, actions []storage.RecommendationAction) error {
	groups := map[string]struct{}{}
	for _, action := range actions {
		for _, group := range recommendationActionGroups(action) {
			groups[group] = struct{}{}
		}
	}
	if len(groups) == 0 {
		return nil
	}
	scenarios, err := s.repo.Scenarios(planID)
	if err != nil {
		return err
	}
	for _, scenario := range scenarios {
		if _, selected := groups[scenario.ScopeID]; selected && !scenario.Passed {
			return fmt.Errorf("策略组 %s 的压力场景 %s 未通过，不能执行", scenario.ScopeID, scenario.ScenarioCode)
		}
	}
	return nil
}

func (s *Service) executeAction(ctx context.Context, runID uint, action storage.RecommendationAction) (*storage.StrategyExecutionStep, error) {
	beforeState, err := s.control.ReadControlState(ctx)
	if err != nil {
		return &storage.StrategyExecutionStep{Sequence: action.Sequence}, err
	}
	step := &storage.StrategyExecutionStep{RunID: runID, ActionID: action.ID, Sequence: action.Sequence, Status: "running", BeforeHash: beforeState.Hash, BeforeJSON: action.BeforeJSON, StartedAt: time.Now()}
	if err := s.repo.CreateStep(step); err != nil {
		return step, err
	}
	if err := s.applyAction(ctx, action, beforeState.Hash, false); err != nil {
		step.Status = "failed"
		step.ErrorMessage = err.Error()
		now := time.Now()
		step.FinishedAt = &now
		_ = s.repo.SaveStep(step)
		return step, err
	}
	afterState, err := s.control.ReadControlState(ctx)
	if err == nil {
		err = verifyAction(action, afterState)
	}
	now := time.Now()
	step.FinishedAt = &now
	if err != nil {
		step.Status = "verification_failed"
		step.ErrorMessage = err.Error()
		_ = s.repo.SaveStep(step)
		return step, err
	}
	step.Status = "applied"
	step.AfterHash = afterState.Hash
	step.AfterJSON = action.AfterJSON
	if err := s.repo.SaveStep(step); err != nil {
		return step, err
	}
	return step, nil
}

func (s *Service) applyAction(ctx context.Context, action storage.RecommendationAction, expectedHash string, reverse bool) error {
	values := decodeMap(action.AfterJSON)
	if reverse {
		values = decodeMap(action.BeforeJSON)
	}
	switch action.ActionType {
	case "set_group_routing":
		changes, err := decodeRoutingChanges(values)
		if err != nil {
			return err
		}
		for _, change := range changes {
			if err := s.control.UpdateChannelControl(ctx, change); err != nil {
				return err
			}
		}
		return nil
	case "set_priority":
		id, _ := strconv.ParseInt(action.ScopeID, 10, 64)
		value, ok := numberInt(values["priority"])
		if !ok {
			return errors.New("Priority 动作参数无效")
		}
		return s.control.UpdateChannelControl(ctx, downstream.ChannelControlChange{ID: id, Priority: &value})
	case "set_weight":
		id, _ := strconv.ParseInt(action.ScopeID, 10, 64)
		value, ok := numberInt(values["weight"])
		if !ok {
			return errors.New("Weight 动作参数无效")
		}
		return s.control.UpdateChannelControl(ctx, downstream.ChannelControlChange{ID: id, Weight: &value})
	case "set_group_ratio":
		value, ok := numberFloat(values["ratio"])
		if !ok {
			return errors.New("倍率动作参数无效")
		}
		return s.control.UpdateGroupRatio(ctx, action.ScopeID, value, expectedHash)
	default:
		return fmt.Errorf("不支持的动作类型 %s", action.ActionType)
	}
}

func verifyAction(action storage.RecommendationAction, state *downstream.ControlState) error {
	return verifyActionValues(action, state, decodeMap(action.AfterJSON))
}

func verifyActionValues(action storage.RecommendationAction, state *downstream.ControlState, values map[string]any) error {
	switch action.ActionType {
	case "set_group_routing":
		changes, err := decodeRoutingChanges(values)
		if err != nil {
			return err
		}
		for _, expected := range changes {
			found := false
			for _, channel := range state.Channels {
				if channel.ID != expected.ID {
					continue
				}
				found = true
				if expected.Priority != nil && channel.Priority != *expected.Priority {
					return fmt.Errorf("渠道 %d Priority 读回验证失败", expected.ID)
				}
				if expected.Weight != nil && channel.Weight != *expected.Weight {
					return fmt.Errorf("渠道 %d Weight 读回验证失败", expected.ID)
				}
				break
			}
			if !found {
				return fmt.Errorf("下游渠道 %d 不存在", expected.ID)
			}
		}
		return nil
	case "set_priority", "set_weight":
		id, _ := strconv.ParseInt(action.ScopeID, 10, 64)
		for _, channel := range state.Channels {
			if channel.ID != id {
				continue
			}
			if action.ActionType == "set_priority" {
				expected, _ := numberInt(values["priority"])
				if channel.Priority != expected {
					return errors.New("Priority 读回验证失败")
				}
			} else {
				expected, _ := numberInt(values["weight"])
				if channel.Weight != expected {
					return errors.New("Weight 读回验证失败")
				}
			}
			return nil
		}
		return errors.New("下游渠道不存在")
	case "set_group_ratio":
		expected, valid := numberFloat(values["ratio"])
		actual, exists := state.GroupRatios[action.ScopeID]
		impact := decodeMap(action.ImpactJSON)
		precision := optimizer.DefaultRatioPrecision
		if configured, ok := numberInt(impact["ratio_precision"]); ok {
			precision = configured
		}
		matches := ratioEqualAtPrecision(actual, expected, precision)
		if action.ReasonCode == "cost_floor_breach" || impact["cost_floor_breach"] == true {
			matches = matchesFloorRatio(actual, expected)
		}
		if !valid || !exists || !matches {
			return errors.New("分组倍率读回验证失败")
		}
	}
	return nil
}

func decodeRoutingChanges(values map[string]any) ([]downstream.ChannelControlChange, error) {
	raw, ok := values["channels"].([]any)
	if !ok || len(raw) == 0 {
		return nil, errors.New("分组路由动作参数无效")
	}
	changes := make([]downstream.ChannelControlChange, 0, len(raw))
	for _, item := range raw {
		row, ok := item.(map[string]any)
		if !ok {
			return nil, errors.New("分组路由渠道参数无效")
		}
		id, ok := numberInt(row["id"])
		if !ok || id <= 0 {
			return nil, errors.New("分组路由渠道 ID 无效")
		}
		change := downstream.ChannelControlChange{ID: int64(id)}
		if value, exists := row["priority"]; exists {
			priority, valid := numberInt(value)
			if !valid {
				return nil, errors.New("分组路由 Priority 参数无效")
			}
			change.Priority = &priority
		}
		if value, exists := row["weight"]; exists {
			weight, valid := numberInt(value)
			if !valid {
				return nil, errors.New("分组路由 Weight 参数无效")
			}
			change.Weight = &weight
		}
		if change.Priority == nil && change.Weight == nil {
			return nil, errors.New("分组路由渠道没有变更字段")
		}
		changes = append(changes, change)
	}
	return changes, nil
}

func (s *Service) compensate(ctx context.Context, runID uint, actions []storage.RecommendationAction) bool {
	ok := true
	for i := len(actions) - 1; i >= 0; i-- {
		action := actions[i]
		state, err := s.control.ReadControlState(ctx)
		if err == nil {
			err = s.applyAction(ctx, action, state.Hash, true)
		}
		if err == nil {
			state, err = s.control.ReadControlState(ctx)
		}
		if err == nil {
			err = verifyActionValues(action, state, decodeMap(action.BeforeJSON))
		}
		now := time.Now()
		step := &storage.StrategyExecutionStep{RunID: runID, ActionID: action.ID, Sequence: 100000 + action.Sequence, Status: "compensated", BeforeJSON: action.AfterJSON, AfterJSON: action.BeforeJSON, StartedAt: now, FinishedAt: &now}
		if err != nil {
			step.Status = "compensation_failed"
			step.ErrorMessage = err.Error()
			ok = false
		}
		_ = s.repo.CreateStep(step)
	}
	return ok
}

func numberInt(value any) (int, bool) {
	switch typed := value.(type) {
	case float64:
		return int(typed), true
	case int:
		return typed, true
	default:
		return 0, false
	}
}

func numberFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case float64:
		return typed, true
	case int:
		return float64(typed), true
	default:
		return 0, false
	}
}

func (s *Service) ListExecutions(limit int) ([]storage.StrategyExecutionRun, error) {
	return s.repo.ListRuns(limit)
}

func (s *Service) Execution(id uint) (*ExecutionDetail, error) {
	runs, err := s.repo.ListRuns(200)
	if err != nil {
		return nil, err
	}
	for _, run := range runs {
		if run.ID == id {
			steps, stepErr := s.repo.Steps(id)
			if stepErr != nil {
				return nil, stepErr
			}
			return &ExecutionDetail{StrategyExecutionRun: run, Steps: steps}, nil
		}
	}
	return nil, errors.New("执行记录不存在")
}
