package api

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/bejix/upstream-ops/backend/strategy"
	"gorm.io/gorm"
)

// Partial readers see routing actions whose complete channel set is visible.
// Plan-wide revenue, scenarios, diagnostics and policy group maps are omitted:
// a shared plan can contain groups/channels belonging to other administrators.
type nativeStrategyReader struct {
	strategyService
	db    *gorm.DB
	scope storage.NativeReadScope
}

func (r *nativeStrategyReader) Policy() (*storage.StrategyPolicy, error) {
	p, err := r.strategyService.Policy()
	if err != nil {
		return nil, err
	}
	copy := *p
	copy.GroupTargetMargins, copy.GroupBandLows, copy.GroupBandHighs = map[string]float64{}, map[string]float64{}, map[string]float64{}
	copy.GroupPriceControls = map[string]storage.StrategyGroupPriceControl{}
	copy.ModelExclusions = map[string][]string{}
	return &copy, nil
}

func scopedStrategyPlan(plan storage.RecommendationPlan) storage.RecommendationPlan {
	plan.ExpectedMargin, plan.WorstMargin = nil, nil
	plan.SummaryJSON, plan.BlockedReason, plan.ApprovedBy = "", "", ""
	return plan
}

func (r *nativeStrategyReader) actions(id uint) ([]strategy.ActionView, error) {
	rows, err := storage.NewStrategies(r.db).Actions(id)
	if err != nil {
		return nil, err
	}
	items := []strategy.ActionView{}
	hiddenGroups := map[string]bool{}
	for _, row := range rows {
		_, _, visible := r.routingAction(row)
		if !visible && row.ExecutionGroup != "" {
			hiddenGroups[row.ExecutionGroup] = true
		}
	}
	for _, row := range rows {
		if hiddenGroups[row.ExecutionGroup] {
			continue
		}
		before, after, visible := r.routingAction(row)
		if !visible {
			continue
		}
		blocked := row.Status == "blocked" || (row.BlockedReason != "" && row.ConfirmedAt == nil)
		row.BeforeJSON, row.AfterJSON, row.ImpactJSON = "", "", ""
		row.BlockedReason, row.ConfirmationReason = "", ""
		row.ManualOverrideAllowed = false
		// Preserve the existence of a guard without exposing its diagnostic.
		if blocked {
			row.BlockedReason = "该动作有策略保护，请由全部范围管理员检查"
		}
		items = append(items, strategy.ActionView{RecommendationAction: row, Before: before, After: after, Impact: map[string]any{"scoped_view": true}})
	}
	return items, nil
}

func (r *nativeStrategyReader) routingAction(row storage.RecommendationAction) (map[string]any, map[string]any, bool) {
	type state struct {
		ID       int64   `json:"id"`
		Name     string  `json:"name,omitempty"`
		Priority *int64  `json:"priority,omitempty"`
		Weight   *uint64 `json:"weight,omitempty"`
	}
	var before, after []state
	if r.scope.DownstreamID == 0 || len(row.BeforeJSON) > 65536 || len(row.AfterJSON) > 65536 {
		return nil, nil, false
	}
	switch row.ActionType {
	case "set_group_routing":
		var b, a struct {
			Channels []state `json:"channels"`
		}
		if json.Unmarshal([]byte(row.BeforeJSON), &b) != nil || json.Unmarshal([]byte(row.AfterJSON), &a) != nil {
			return nil, nil, false
		}
		before, after = b.Channels, a.Channels
	case "set_priority", "set_weight":
		id, err := strconv.ParseInt(row.ScopeID, 10, 64)
		var b, a state
		if err != nil || strconv.FormatInt(id, 10) != row.ScopeID || json.Unmarshal([]byte(row.BeforeJSON), &b) != nil || json.Unmarshal([]byte(row.AfterJSON), &a) != nil || (b.ID != 0 && b.ID != id) || (a.ID != 0 && a.ID != id) {
			return nil, nil, false
		}
		b.ID, a.ID = id, id
		before, after = []state{b}, []state{a}
	default:
		return nil, nil, false
	}
	if len(before) == 0 || len(before) != len(after) || len(after) > 100 {
		return nil, nil, false
	}
	seen := map[int64]bool{}
	for _, ch := range before {
		if ch.ID <= 0 || seen[ch.ID] || !slices.Contains(r.scope.GatewayIDs, ch.ID) {
			return nil, nil, false
		}
		seen[ch.ID] = true
	}
	for _, ch := range after {
		if !seen[ch.ID] {
			return nil, nil, false
		}
		delete(seen, ch.ID)
	}
	return map[string]any{"channels": before}, map[string]any{"channels": after}, len(seen) == 0
}

func (r *nativeStrategyReader) Plan(id uint) (*strategy.PlanDetail, error) {
	plan, err := storage.NewStrategies(r.db).Plan(id)
	if err != nil {
		return nil, err
	}
	items, err := r.actions(id)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	return &strategy.PlanDetail{RecommendationPlan: scopedStrategyPlan(*plan), Summary: map[string]any{"scoped_view": true}, Actions: items, Scenarios: []strategy.ScenarioView{}}, nil
}

func (r *nativeStrategyReader) ListPlans(limit int) ([]strategy.RecommendationPlanSummary, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	items := []strategy.RecommendationPlanSummary{}
	// Read in bounded batches, applying scope before the response limit. Fail
	// explicitly at the scan boundary instead of presenting incomplete results.
	for offset := 0; offset < 10000; offset += 100 {
		var rows []storage.RecommendationPlan
		err := r.db.Where("EXISTS (SELECT 1 FROM recommendation_actions a WHERE a.plan_id = recommendation_plans.id AND a.action_type IN ?)", []string{"set_group_routing", "set_priority", "set_weight"}).Order("created_at DESC, id DESC").Limit(100).Offset(offset).Find(&rows).Error
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			actions, err := r.actions(row.ID)
			if err != nil {
				return nil, err
			}
			if len(actions) == 0 {
				continue
			}
			summary := strategy.RecommendationPlanSummary{RecommendationPlan: scopedStrategyPlan(row), ActionCount: len(actions)}
			for _, action := range actions {
				if action.Status == "blocked" || action.BlockedReason != "" {
					summary.BlockedCount++
				} else if action.Status != "applied" {
					summary.ExecutableCount++
				}
			}
			items = append(items, summary)
			if len(items) == limit {
				return items, nil
			}
		}
		if len(rows) < 100 {
			return items, nil
		}
	}
	return nil, errors.New("策略记录超过本次范围读取上限，请缩小记录范围或使用全部渠道权限")
}

func (r *nativeStrategyReader) Overview() (*strategy.Overview, error) {
	policy, err := r.Policy()
	if err != nil {
		return nil, err
	}
	plans, err := r.ListPlans(50)
	if err != nil {
		return nil, err
	}
	result := &strategy.Overview{Policy: policy}
	if control, ok := r.strategyService.(interface{ NativeRoutingReady() bool }); ok {
		result.NativeRoutingReady = control.NativeRoutingReady()
	}
	if len(plans) > 0 {
		result.LatestPlan, err = r.Plan(plans[0].ID)
	}
	for _, plan := range plans {
		if plan.Status == "approval_required" || plan.Status == "approved" {
			result.PendingApprovals++
		}
	}
	return result, err
}

func (r *nativeStrategyReader) Execution(id uint) (*strategy.ExecutionDetail, error) {
	value, err := r.strategyService.Execution(id)
	if err != nil {
		return nil, err
	}
	plan, err := r.Plan(value.PlanID)
	if err != nil {
		return nil, err
	}
	copy := *value
	copy.ErrorMessage = ""
	copy.Steps = []storage.StrategyExecutionStep{}
	for _, step := range value.Steps {
		if !slices.ContainsFunc(plan.Actions, func(a strategy.ActionView) bool { return a.ID == step.ActionID }) {
			continue
		}
		step.ErrorMessage, step.BeforeJSON, step.AfterJSON = "", "", ""
		copy.Steps = append(copy.Steps, step)
	}
	if len(copy.Steps) == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	if len(copy.Steps) != len(value.Steps) {
		copy.Status = "partial_view"
	}
	return &copy, nil
}

func (r *nativeStrategyReader) ListExecutions(limit int) ([]storage.StrategyExecutionRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	items := []storage.StrategyExecutionRun{}
	for offset := 0; offset < 10000; offset += 100 {
		var rows []storage.StrategyExecutionRun
		if err := r.db.Order("started_at DESC, id DESC").Limit(100).Offset(offset).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			view, err := r.Execution(row.ID)
			if errors.Is(err, gorm.ErrRecordNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			items = append(items, view.StrategyExecutionRun)
			if len(items) == limit {
				return items, nil
			}
		}
		if len(rows) < 100 {
			return items, nil
		}
	}
	return nil, errors.New("策略记录超过本次范围读取上限")
}

// Grant preparation must include the complete linked command. There is no
// option to silently drop an out-of-scope channel from an atomic strategy.
func nativeRoutingScopeAllows(ids []int, body string) bool {
	var command nativedata.ControlCommand
	if json.Unmarshal([]byte(body), &command) != nil || command.GroupRatios != nil || len(command.Channels) == 0 {
		return false
	}
	for _, ch := range command.Channels {
		if ch.ID <= 0 || !slices.ContainsFunc(ids, func(id int) bool { return int64(id) == ch.ID }) {
			return false
		}
	}
	return true
}
