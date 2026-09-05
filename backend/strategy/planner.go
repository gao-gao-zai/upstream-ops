package strategy

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

type candidateInfo struct {
	channel          downstream.RemoteChannel
	costRate         float64
	costBase         float64
	supportedModels  map[string]struct{}
	modelCostBases   map[string]float64
	modelConfidences map[string]string
	confidence       string
	currentPrimary   bool
	healthState      storage.HealthState
	healthReason     string
	healthRank       int
	healthWeight     float64
	healthMaxShare   float64
	healthRisk       int
	healthAuto       bool
	healthBlocked    string
}

// channelModelPolicy 汇总策略对渠道模型声明的处理方式：
//   - ignoreAll：忽略所有下游渠道的模型声明。所有需求模型都按
//     “NewAPI 托管”处理（路由按健康/成本/权重分配），成本置信度
//     门禁不再因渠道声明了某模型但缺少该模型数据而阻断动作。
//   - exclusions：渠道级模型排除表，ignoreAll 为真时冗余。
type channelModelPolicy struct {
	ignoreAll  bool
	exclusions map[int64]map[string]struct{}
}

type groupCandidateResult struct {
	candidates              []candidateInfo
	healthExcluded          int
	enabledChannels         int
	boundChannels           int
	costedChannels          int
	capabilityMissingModels []string
	staticMissingModels     []string
	eligibleMissingModels   []string
}

type controlProposal struct {
	group  string
	value  int
	passed bool
}

type pendingAction struct {
	actionType            string
	risk                  int
	scopeType             string
	scopeID               string
	executionGroup        string
	affectedGroups        []string
	affectedChannels      []int64
	reason                string
	before                map[string]any
	after                 map[string]any
	impact                map[string]any
	autoEligible          bool
	blockedReason         string
	manualOverrideAllowed bool
}

func (s *Service) buildPlan(policy storage.StrategyPolicy, state *downstream.ControlState, facts24, facts1 []storage.MarginFact, healthSignals map[int64]channelHealth, health healthSummary, trigger string, now time.Time) (*storage.RecommendationPlan, []storage.RecommendationAction, []storage.StrategyScenarioResult, error) {
	groups24 := groupFacts(facts24)
	groups1 := groupFacts(facts1)
	channelsByID := make(map[int64]downstream.RemoteChannel, len(state.Channels))
	for _, channel := range state.Channels {
		channelsByID[channel.ID] = channel
	}

	priorityProposals := map[int64][]controlProposal{}
	weightProposals := map[int64][]controlProposal{}
	routingGroups := map[string]routingGroupTransition{}
	ratioRaises := []pendingAction{}
	ratioLowers := []pendingAction{}
	notices := []pendingAction{}
	scenarioRows := []storage.StrategyScenarioResult{}
	groupSummaries := []map[string]any{}
	channelModels := channelModelPolicy{ignoreAll: policy.IgnoreChannelModels, exclusions: strategyModelExclusionSets(policy.ModelExclusions)}
	weightedMargin, weightedRevenue := 0.0, 0.0
	totalRevenue, modeledRevenue := 0.0, 0.0
	scenarioCoverageComplete := true
	var worstMargin *float64
	planConfidence := "high"

	for _, group := range mapKeysSorted(groups24) {
		targetMargin, bandLow, bandHigh := storage.StrategyMarginBandForGroup(policy, group)
		_, controlLow, controlHigh := storage.StrategyPriceControlBandForGroup(policy, group)
		priceControl := storage.EffectiveStrategyPriceControlForGroup(policy, group)
		rows24 := groups24[group]
		raiseRows := marginFactsWithin(rows24, now, priceControl.RaiseWindowMinutes)
		lowerRows := marginFactsWithin(rows24, now, priceControl.LowerWindowMinutes)
		stableRows := marginFactsWithin(rows24, now, priceControl.LowerStableWindowMinutes)
		if priceControl.RaiseWindowMinutes == 60 {
			raiseRows = groups1[group]
		}
		if priceControl.LowerWindowMinutes == 60 {
			lowerRows = groups1[group]
		}
		if priceControl.LowerStableWindowMinutes == 60 {
			stableRows = groups1[group]
		}
		raiseAggregate := storage.AggregateMargins(raiseRows)
		lowerAggregate := storage.AggregateMargins(lowerRows)
		stableAggregate := storage.AggregateMargins(stableRows)
		aggregate24 := storage.AggregateMargins(rows24)
		aggregate1 := storage.AggregateMargins(groups1[group])
		currentMargin := aggregate24.ExpectedMarginRate
		if aggregate24.GrossMarginRate != nil {
			currentMargin = aggregate24.GrossMarginRate
		}
		if currentMargin == nil || aggregate24.Revenue <= 0 {
			continue
		}
		confidence := qualityConfidence(aggregate24)
		if confidence == "low" {
			planConfidence = "low"
		} else if confidence == "medium" && planConfidence == "high" {
			planConfidence = "medium"
		}
		currentRatio := state.GroupRatios[group]
		if currentRatio <= 0 {
			currentRatio = 1
		}
		// Margin facts can outlive a downstream group after its last channel is
		// removed or renamed. Such historical-only groups have no routing state
		// that this planner can safely change or diagnose.
		if !hasCurrentChannelForGroup(state.Channels, group) {
			continue
		}
		totalRevenue += aggregate24.Revenue
		requiredModels := modelsFromFacts(rows24)
		currentMaxPriority := maxPriorityForGroup(state.Channels, group)
		raiseMargin := preferredAggregateMargin(raiseAggregate)
		lowerWindowMargin := lowerAggregate.GrossMarginRate
		stableMargin := stableAggregate.GrossMarginRate
		raiseEvidence := raiseMargin != nil && *raiseMargin < controlLow
		lowerEvidence := lowerWindowMargin != nil && stableMargin != nil && *lowerWindowMargin > controlHigh && *stableMargin > targetMargin
		pricingRows := rows24
		if raiseEvidence && len(raiseRows) > 0 {
			pricingRows = raiseRows
		} else if lowerEvidence && len(lowerRows) > 0 {
			pricingRows = lowerRows
		}
		candidateResult := s.candidateResultForGroup(group, currentRatio, currentMaxPriority, requiredModels, state.Channels, pricingRows, healthSignals, channelModels)
		candidates := candidateResult.candidates
		if len(candidates) == 0 {
			reason, blocked := candidateBlockedReason(candidateResult)
			impact := map[string]any{
				"current_margin":            *currentMargin,
				"required_models":           sortedModelKeys(requiredModels),
				"missing_models":            candidateResult.eligibleMissingModels,
				"capability_missing_models": candidateResult.capabilityMissingModels,
				"static_missing_models":     candidateResult.staticMissingModels,
				"enabled_channel_count":     candidateResult.enabledChannels,
				"bound_channel_count":       candidateResult.boundChannels,
				"costed_channel_count":      candidateResult.costedChannels,
				"health_excluded":           candidateResult.healthExcluded,
			}
			notices = append(notices, pendingAction{actionType: "notify_only", scopeType: "group", scopeID: group, affectedGroups: []string{group}, reason: reason, blockedReason: blocked, impact: impact})
			groupSummaries = append(groupSummaries, map[string]any{
				"group": group, "confidence": confidence, "current_margin": *currentMargin,
				"target_margin": targetMargin, "band_low": bandLow, "band_high": bandHigh,
				"price_control_mode": policy.PriceControlMode, "target_deadband": priceControl.TargetDeadband,
				"control_low": controlLow, "control_high": controlHigh,
				"current_ratio": currentRatio, "blocked": true, "blocked_reason": blocked,
				"required_models": sortedModelKeys(requiredModels), "missing_models": candidateResult.eligibleMissingModels,
			})
			weightedMargin += aggregate24.Revenue * *currentMargin
			weightedRevenue += aggregate24.Revenue
			scenarioCoverageComplete = false
			continue
		}

		minimumCount := policy.MinPrimaryChannels
		if policy.MaxPrimaryShare > 0 {
			needed := int(math.Ceil(1 / policy.MaxPrimaryShare))
			if needed > minimumCount {
				minimumCount = needed
			}
		}
		if minimumCount > len(candidates) {
			minimumCount = len(candidates)
		}
		if minimumCount < 1 {
			minimumCount = 1
		}
		selectedCandidates := selectCoveringCandidates(candidates, requiredModels, minimumCount, policy.EnforceModelCoverage)
		selectedRaw := make([]optimizer.Candidate, 0, len(selectedCandidates))
		candidateByID := map[int64]candidateInfo{}
		for _, candidate := range candidates {
			candidateByID[candidate.channel.ID] = candidate
		}
		for _, candidate := range selectedCandidates {
			selectedRaw = append(selectedRaw, optimizer.Candidate{ID: candidate.channel.ID, CostRate: candidate.costRate, CurrentPrimary: candidate.currentPrimary, HealthRank: candidate.healthRank, ScoreWeight: candidate.healthWeight, MaxShare: candidate.healthMaxShare})
		}
		allocation := optimizer.Allocate(selectedRaw, policy.MaxPrimaryShare)
		routes, modelRoutes, routesByModel := modelAwareRoutes(selectedCandidates, allocation.Weights, rows24, requiredModels)
		weightedCostBase := routeWeightedCost(routes)
		selectedIDs := map[int64]struct{}{}
		for _, selected := range selectedRaw {
			selectedIDs[selected.ID] = struct{}{}
		}
		modeledRevenue += aggregate24.Revenue

		healthAutoEligible := true
		healthRisk := 1
		healthBlockedReason := ""
		modelDataBlockedReason := ""
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			healthAutoEligible = healthAutoEligible && candidate.healthAuto
			if candidate.healthRisk > healthRisk {
				healthRisk = candidate.healthRisk
			}
			if candidate.healthBlocked != "" && healthBlockedReason == "" {
				healthBlockedReason = candidate.healthBlocked
			}
		}
		if dataBlock := modelCostConfidenceBlock(selectedCandidates, requiredModels, policy.AutoMinCostConfidence); dataBlock != "" {
			modelDataBlockedReason = dataBlock
			healthAutoEligible = false
			if healthRisk < 3 {
				healthRisk = 3
			}
		}
		currentRouteResults := simulator.Evaluate(routes, currentRatio, policy.HardFloor, policy.MaxPrimaryShare)
		currentRouteMargin := currentRouteResults[0].Margin
		pricingMargin := targetMargin
		if raiseEvidence && currentRouteMargin != nil && *currentRouteMargin < controlLow {
			pricingMargin = *currentRouteMargin
		} else if lowerEvidence && currentRouteMargin != nil && *currentRouteMargin > controlHigh {
			pricingMargin = *currentRouteMargin
		}
		allowLower := lowerEvidence && qualityConfidence(lowerAggregate) == "high" && currentRouteMargin != nil && *currentRouteMargin > controlHigh
		emergencyRaise := priceControl.EmergencyRaiseEnabled && raiseMargin != nil && *raiseMargin <= priceControl.EmergencyMargin &&
			currentRouteMargin != nil && *currentRouteMargin < controlLow
		maxRaisePct := policy.MaxRaisePct
		if emergencyRaise && priceControl.EmergencyMaxRaisePct > maxRaisePct {
			maxRaisePct = priceControl.EmergencyMaxRaisePct
		}
		gain := policy.PriceGain
		if emergencyRaise {
			gain = 1
		}
		ratioPrecision := optimizer.NormalizeRatioPrecision(policy.RatioPrecision)
		rawProposedRatio := optimizer.ProposeRatioRaw(optimizer.PriceInput{
			CurrentRatio: currentRatio, CurrentMargin: pricingMargin, WeightedCost: weightedCostBase,
			TargetMargin: targetMargin, BandLow: controlLow, BandHigh: controlHigh,
			Gain: gain, MaxRaisePct: maxRaisePct, MaxLowerPct: policy.MaxLowerPct, AllowLower: allowLower,
		})
		minimumRatio := currentRatio * (1 - policy.MaxLowerPct)
		maximumRatio := currentRatio * (1 + maxRaisePct)
		proposedRatio, results := selectModelSafeRatioCandidate(rawProposedRatio, currentRatio, minimumRatio, maximumRatio, ratioPrecision, routes, routesByModel, policy.HardFloor, policy.MaxPrimaryShare, targetMargin)
		ratioMovePct := 0.0
		if currentRatio > 0 {
			ratioMovePct = math.Abs(proposedRatio-currentRatio) / currentRatio
		}
		if !emergencyRaise && ratioMovePct+1e-12 < priceControl.MinRatioChangePct {
			proposedRatio = currentRatio
			results = simulator.Evaluate(routes, currentRatio, policy.HardFloor, policy.MaxPrimaryShare)
			ratioMovePct = 0
		}
		rawResults := simulator.Evaluate(routes, rawProposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
		rawProposedMargin := rawResults[0].Margin
		rawWorstMargin := simulator.WorstMargin(rawResults)
		groupWorst := simulator.WorstMargin(results)
		modelScenarios, modelWorst, modelsPassed := evaluateModelScenarios(routesByModel, proposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
		rawModelWorst := modelRoutesWorstMargin(routesByModel, rawProposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
		groupWorst = lowerMargin(groupWorst, modelWorst)
		rawWorstMargin = lowerMargin(rawWorstMargin, rawModelWorst)
		passed := modelsPassed
		for _, result := range results {
			if !result.Passed {
				passed = false
			}
			resultJSON, marshalErr := jsonString(result.Detail)
			if marshalErr != nil {
				return nil, nil, nil, marshalErr
			}
			row := storage.StrategyScenarioResult{ScenarioCode: result.Code, ScopeID: group, Passed: result.Passed, Revenue: result.Revenue, Cost: result.Cost, Margin: result.Margin, ResultJSON: resultJSON}
			scenarioRows = append(scenarioRows, row)
		}
		currentPrimary := []routingEndpoint{}
		for _, channel := range state.Channels {
			if channel.Status != 1 || !contains(channel.Groups, group) || !channelIsPrimary(channel, currentMaxPriority) {
				continue
			}
			signal := channelHealthSignal(healthSignals, channel.ID)
			currentPrimary = append(currentPrimary, routingEndpoint{
				ID: channel.ID, Name: channel.Name, HealthState: signal.state, HealthReason: signal.reason,
			})
		}
		proposedPrimary := make([]routingEndpoint, 0, len(selectedRaw))
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			proposedPrimary = append(proposedPrimary, routingEndpoint{
				ID: selected.ID, Name: candidate.channel.Name,
				HealthState: candidate.healthState, HealthReason: candidate.healthReason,
			})
		}
		routingGroups[group] = routingGroupTransition{
			Group: group, CurrentPrimary: currentPrimary, ProposedPrimary: proposedPrimary,
			ScenariosPassed: passed, DataBlockedReason: modelDataBlockedReason,
		}
		if groupWorst != nil && (worstMargin == nil || *groupWorst < *worstMargin) {
			value := *groupWorst
			worstMargin = &value
		}
		normalMargin := results[0].Margin
		if normalMargin != nil {
			weightedMargin += aggregate24.Revenue * *normalMargin
			weightedRevenue += aggregate24.Revenue
		}

		impact := map[string]any{
			"group": group, "current_margin": *currentMargin, "proposed_margin": normalMargin, "worst_margin": groupWorst,
			"target_margin": targetMargin, "band_low": bandLow, "band_high": bandHigh,
			"price_control_mode": policy.PriceControlMode, "target_deadband": priceControl.TargetDeadband,
			"control_low": controlLow, "control_high": controlHigh,
			"raise_window_minutes": priceControl.RaiseWindowMinutes, "lower_window_minutes": priceControl.LowerWindowMinutes,
			"lower_stable_window_minutes": priceControl.LowerStableWindowMinutes,
			"raise_margin":                floatValue(raiseMargin), "raise_revenue": raiseAggregate.Revenue, "raise_coverage": raiseAggregate.CoverageRate,
			"lower_margin": floatValue(lowerWindowMargin), "lower_revenue": lowerAggregate.Revenue, "lower_coverage": lowerAggregate.CoverageRate,
			"stable_margin": floatValue(stableMargin), "ratio_move_pct": ratioMovePct, "emergency_raise": emergencyRaise,
			"model_routes":         modelRoutes,
			"model_scenarios":      modelScenarios,
			"model_data_warning":   modelDataBlockedReason,
			"current_route_margin": currentRouteMargin,
			"current_ratio":        currentRatio, "raw_proposed_ratio": rawProposedRatio, "proposed_ratio": proposedRatio,
			"ratio_precision": ratioPrecision, "ratio_rounding_delta": proposedRatio - rawProposedRatio,
			"raw_proposed_margin": rawProposedMargin, "raw_worst_margin": rawWorstMargin,
			"ratio_margin_delta":         pointerDelta(normalMargin, rawProposedMargin),
			"ratio_quantization_blocked": math.Abs(rawProposedRatio-currentRatio) > 1e-9 && ratioEqualAtPrecision(proposedRatio, currentRatio, ratioPrecision),
			"weight_error":               allocation.Error, "health_auto_eligible": healthAutoEligible,
		}
		blockReason := healthBlockedReason
		manualOverrideAllowed := healthBlockedReason != ""
		if !passed {
			blockReason = "基础压力场景低于利润硬底线"
			manualOverrideAllowed = false
		} else if modelDataBlockedReason != "" && proposedRatio < currentRatio {
			blockReason = modelDataBlockedReason
			manualOverrideAllowed = true
		}
		for _, selected := range selectedRaw {
			priorityProposals[selected.ID] = append(priorityProposals[selected.ID], controlProposal{group: group, value: currentMaxPriority, passed: passed})
			weightProposals[selected.ID] = append(weightProposals[selected.ID], controlProposal{group: group, value: allocation.Weights[selected.ID], passed: passed})
		}
		for _, channel := range state.Channels {
			if channel.Status != 1 || !contains(channel.Groups, group) || !channelIsPrimary(channel, currentMaxPriority) {
				continue
			}
			if _, selected := selectedIDs[channel.ID]; selected {
				continue
			}
			priorityProposals[channel.ID] = append(priorityProposals[channel.ID], controlProposal{group: group, value: currentMaxPriority - 1, passed: passed})
		}
		if !ratioEqualAtPrecision(proposedRatio, currentRatio, ratioPrecision) {
			direction := "lower"
			evidence := lowerAggregate
			if proposedRatio > currentRatio {
				direction = "raise"
				evidence = raiseAggregate
			}
			assessment := s.assessRatioAutomation(group, direction, currentRatio, proposedRatio, evidence, priceControl, emergencyRaise, now)
			if direction == "raise" && !priceControl.AutoRaisePrice {
				assessment.reasons = append(assessment.reasons, "该分组未启用自动涨价")
				assessment.eligible = false
			}
			if direction == "lower" && !priceControl.AutoLowerPrice {
				assessment.reasons = append(assessment.reasons, "该分组未启用自动降价")
				assessment.eligible = false
			}
			impact["automation_block_reasons"] = assessment.reasons
			impact["daily_direction_pct"] = assessment.dailyDirectionPct
			impact["consecutive_direction_count"] = assessment.consecutiveDirectionCount
			impact["direction_confirmation_count"] = assessment.confirmationCount
			reason := "margin_band_control"
			if policy.PriceControlMode == "target" {
				reason = "margin_target_control"
			}
			if emergencyRaise && direction == "raise" {
				reason = "emergency_raise"
			}
			risk := 2
			if emergencyRaise {
				risk = 4
			}
			if healthRisk > risk {
				risk = healthRisk
			}
			action := pendingAction{
				actionType: "set_group_ratio", risk: risk,
				scopeType: "group", scopeID: group, reason: reason,
				affectedGroups: []string{group},
				before:         map[string]any{"ratio": currentRatio}, after: map[string]any{"ratio": proposedRatio},
				impact: impact, blockedReason: blockReason, manualOverrideAllowed: manualOverrideAllowed,
			}
			if proposedRatio > currentRatio {
				action.autoEligible = priceControl.AutoRaisePrice && passed && healthAutoEligible && assessment.eligible
				ratioRaises = append(ratioRaises, action)
			} else {
				action.risk = 3
				action.autoEligible = priceControl.AutoLowerPrice && passed && allowLower && healthAutoEligible && assessment.eligible
				if !allowLower {
					action.blockedReason = fmt.Sprintf("自动降价需要 %d 分钟利润高于调价上边界、%d 分钟利润高于中心目标，且当前路由利润高于调价上边界", priceControl.LowerWindowMinutes, priceControl.LowerStableWindowMinutes)
					action.manualOverrideAllowed = false
				}
				ratioLowers = append(ratioLowers, action)
			}
		}

		channelViews := []map[string]any{}
		overallShares := routeSharesByChannel(routes)
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			channelViews = append(channelViews, map[string]any{
				"id": selected.ID, "name": candidate.channel.Name, "cost_rate": candidate.costRate,
				"share": overallShares[selected.ID], "target_share": allocation.Shares[selected.ID], "weight": allocation.Weights[selected.ID],
				"supported_models": sortedModelKeys(candidate.supportedModels),
				"confidence":       candidate.confidence, "health_state": candidate.healthState, "health_reason": candidate.healthReason,
				"health_weight": candidate.healthWeight, "health_max_share": candidate.healthMaxShare,
			})
		}
		exclusionViews := []map[string]any{}
		if !channelModels.ignoreAll {
			for _, channel := range state.Channels {
				excluded := channelModels.exclusions[channel.ID]
				if len(excluded) == 0 || !contains(channel.Groups, group) {
					continue
				}
				exclusionViews = append(exclusionViews, map[string]any{
					"id": channel.ID, "name": channel.Name, "models": sortedModelKeys(excluded),
				})
			}
		}
		groupSummaries = append(groupSummaries, map[string]any{
			"group": group, "confidence": confidence, "current_margin": *currentMargin, "hour_margin": floatValue(aggregate1.GrossMarginRate),
			"target_margin": targetMargin, "band_low": bandLow, "band_high": bandHigh,
			"price_control_mode": policy.PriceControlMode, "target_deadband": priceControl.TargetDeadband,
			"control_low": controlLow, "control_high": controlHigh,
			"required_models": sortedModelKeys(requiredModels), "model_routes": modelRoutes, "model_scenarios": modelScenarios,
			"newapi_managed_models": candidateResult.eligibleMissingModels,
			"ignore_channel_models": channelModels.ignoreAll,
			"model_exclusions":      exclusionViews,
			"current_route_margin":  currentRouteMargin,
			"raw_proposed_margin":   rawProposedMargin, "proposed_margin": normalMargin, "worst_margin": groupWorst,
			"current_ratio": currentRatio, "raw_proposed_ratio": rawProposedRatio, "proposed_ratio": proposedRatio,
			"ratio_precision": ratioPrecision, "ratio_rounding_delta": proposedRatio - rawProposedRatio,
			"ratio_margin_delta":         pointerDelta(normalMargin, rawProposedMargin),
			"ratio_quantization_blocked": math.Abs(rawProposedRatio-currentRatio) > 1e-9 && ratioEqualAtPrecision(proposedRatio, currentRatio, ratioPrecision),
			"passed":                     passed, "health_auto_eligible": healthAutoEligible, "channels": channelViews,
		})
	}

	routingActions := s.routingActions(policy, channelsByID, priorityProposals, weightProposals, healthSignals, routingGroups)
	pending := append([]pendingAction{}, ratioRaises...)
	pending = append(pending, routingActions...)
	pending = append(pending, ratioLowers...)
	pending = append(pending, notices...)
	pending = assignPendingExecutionGroups(pending)
	actions := make([]storage.RecommendationAction, 0, len(pending))
	executable, blocked := 0, 0
	for index, action := range pending {
		status := "pending"
		if action.actionType == "notify_only" || action.blockedReason != "" {
			status = "blocked"
		}
		beforeJSON, marshalErr := jsonString(action.before)
		if marshalErr != nil {
			return nil, nil, nil, marshalErr
		}
		afterJSON, marshalErr := jsonString(action.after)
		if marshalErr != nil {
			return nil, nil, nil, marshalErr
		}
		impactJSON, marshalErr := jsonString(action.impact)
		if marshalErr != nil {
			return nil, nil, nil, marshalErr
		}
		row := storage.RecommendationAction{
			Sequence: index + 1, ExecutionGroup: action.executionGroup, ActionType: action.actionType, Status: status,
			RiskLevel: action.risk, ScopeType: action.scopeType, ScopeID: action.scopeID,
			ReasonCode: action.reason, BeforeJSON: beforeJSON, AfterJSON: afterJSON,
			ImpactJSON: impactJSON, AutoEligible: action.autoEligible,
			BlockedReason: action.blockedReason, ManualOverrideAllowed: action.manualOverrideAllowed,
		}
		actions = append(actions, row)
		if row.ActionType != "notify_only" && row.BlockedReason == "" {
			executable++
		} else {
			blocked++
		}
	}

	status := "ready"
	if executable == 0 && len(actions) == 0 {
		status = "no_change"
	} else if executable == 0 {
		status = "blocked"
	} else if policy.Mode == "observe" {
		status = "observed"
	} else if policy.Mode == "execute" && !allAutoEligible(actions) {
		status = "approval_required"
	}
	var expectedMargin *float64
	if weightedRevenue > 0 {
		value := weightedMargin / weightedRevenue
		expectedMargin = &value
	}
	modeledRevenueCoverage := 1.0
	if totalRevenue > 0 {
		modeledRevenueCoverage = modeledRevenue / totalRevenue
	}
	if !scenarioCoverageComplete {
		worstMargin = nil
	}
	summary := map[string]any{
		"groups": groupSummaries, "action_count": len(actions), "executable_count": executable, "blocked_count": blocked,
		"modeled_revenue": modeledRevenue, "total_revenue": totalRevenue, "modeled_revenue_coverage": modeledRevenueCoverage,
		"scenario_coverage_complete": scenarioCoverageComplete,
		"policy_version":             policy.Version,
		"health_signals_used":        health.used,
		"health_summary":             map[string]any{"configured": health.configured, "healthy": health.healthy, "degraded": health.degraded, "half_open": health.halfOpen, "open": health.open, "unknown": health.unknown, "manual_off": health.manualOff},
	}
	inputDigest := digest(map[string]any{"state": state.Hash, "policy_version": policy.Version, "planner_version": plannerVersion, "facts24": facts24, "facts1": facts1, "health": healthSignals})
	planDigest := digest(map[string]any{"input": inputDigest, "actions": actions, "scenarios": scenarioRows})
	blockedReason := ""
	if blocked > 0 {
		blockedReason = fmt.Sprintf("%d 个动作被门禁阻止", blocked)
	}
	summaryJSON, marshalErr := jsonString(summary)
	if marshalErr != nil {
		return nil, nil, nil, marshalErr
	}
	plan := &storage.RecommendationPlan{PolicyID: policy.ID, Status: status, Trigger: trigger, PlannerVersion: plannerVersion, ObservationAt: now, ValidUntil: now.Add(30 * time.Minute), BaseStateHash: state.Hash, InputDigest: inputDigest, PlanDigest: planDigest, ExpectedMargin: expectedMargin, WorstMargin: worstMargin, Confidence: planConfidence, SummaryJSON: summaryJSON, BlockedReason: blockedReason}
	return plan, actions, scenarioRows, nil
}

type ratioAutomationAssessment struct {
	eligible                  bool
	reasons                   []string
	dailyDirectionPct         float64
	consecutiveDirectionCount int
	confirmationCount         int
}

func (s *Service) assessRatioAutomation(group, direction string, currentRatio, proposedRatio float64, evidence storage.MarginAggregate, control storage.EffectiveStrategyPriceControl, emergency bool, now time.Time) ratioAutomationAssessment {
	result := ratioAutomationAssessment{eligible: true, confirmationCount: 1}
	if evidence.Revenue+1e-9 < control.MinRevenue {
		result.reasons = append(result.reasons, fmt.Sprintf("窗口收入 %.4f 低于最低有效收入 %.4f", evidence.Revenue, control.MinRevenue))
	}
	minimumCoverage := control.RaiseMinCoverage
	if direction == "lower" {
		minimumCoverage = control.LowerMinCoverage
	}
	if evidence.CoverageRate+1e-9 < minimumCoverage {
		result.reasons = append(result.reasons, fmt.Sprintf("成本覆盖率 %.2f%% 低于门槛 %.2f%%", evidence.CoverageRate*100, minimumCoverage*100))
	}
	if s.repo == nil {
		if direction == "lower" && control.LowerConfirmations > 1 {
			result.reasons = append(result.reasons, "无法读取降价确认历史")
		}
		result.eligible = len(result.reasons) == 0
		return result
	}

	history, err := s.repo.SuccessfulRatioActions(group, now.AddDate(-1, 0, 0), now.Add(time.Second), 2000)
	if err != nil {
		result.reasons = append(result.reasons, "无法读取倍率执行历史")
		result.eligible = false
		return result
	}
	utcNow := now.UTC()
	dayStart := time.Date(utcNow.Year(), utcNow.Month(), utcNow.Day(), 0, 0, 0, 0, time.UTC)
	var lastRaiseAt, lastLowerAt *time.Time
	streakOpen := true
	for _, item := range history {
		historyDirection, movePct, ok := ratioHistoryDirection(item)
		if !ok || item.ExecutedAt == nil {
			continue
		}
		if item.ExecutedAt.UTC().Before(dayStart) == false && historyDirection == direction {
			result.dailyDirectionPct += movePct
		}
		if lastRaiseAt == nil && historyDirection == "raise" {
			value := *item.ExecutedAt
			lastRaiseAt = &value
		}
		if lastLowerAt == nil && historyDirection == "lower" {
			value := *item.ExecutedAt
			lastLowerAt = &value
		}
		if streakOpen {
			if historyDirection == direction {
				result.consecutiveDirectionCount++
			} else {
				streakOpen = false
			}
		}
	}

	movePct := 0.0
	if currentRatio > 0 {
		movePct = math.Abs(proposedRatio-currentRatio) / currentRatio
	}
	if !emergency {
		if direction == "raise" {
			if lastRaiseAt != nil && now.Sub(*lastRaiseAt) < time.Duration(control.RaiseCooldownMinutes)*time.Minute {
				result.reasons = append(result.reasons, "涨价冷却尚未结束")
			}
			if lastLowerAt != nil && now.Sub(*lastLowerAt) < time.Duration(control.LowerToRaiseLockMinutes)*time.Minute {
				result.reasons = append(result.reasons, "降价后的反向涨价锁定尚未结束")
			}
			if control.DailyMaxRaisePct > 0 && result.dailyDirectionPct+movePct > control.DailyMaxRaisePct+1e-9 {
				result.reasons = append(result.reasons, "本次涨价将超过 UTC 单日累计涨幅上限")
			}
			if control.MaxConsecutiveRaises > 0 && result.consecutiveDirectionCount >= control.MaxConsecutiveRaises {
				result.reasons = append(result.reasons, "连续涨价次数已达到上限")
			}
		} else {
			if lastLowerAt != nil && now.Sub(*lastLowerAt) < time.Duration(control.LowerCooldownMinutes)*time.Minute {
				result.reasons = append(result.reasons, "降价冷却尚未结束")
			}
			if lastRaiseAt != nil && now.Sub(*lastRaiseAt) < time.Duration(control.RaiseToLowerLockMinutes)*time.Minute {
				result.reasons = append(result.reasons, "涨价后的反向降价锁定尚未结束")
			}
			if control.DailyMaxLowerPct > 0 && result.dailyDirectionPct+movePct > control.DailyMaxLowerPct+1e-9 {
				result.reasons = append(result.reasons, "本次降价将超过 UTC 单日累计降幅上限")
			}
			if control.MaxConsecutiveLowers > 0 && result.consecutiveDirectionCount >= control.MaxConsecutiveLowers {
				result.reasons = append(result.reasons, "连续降价次数已达到上限")
			}
		}
	}
	if direction == "lower" && control.LowerConfirmations > 1 {
		recommendations, queryErr := s.repo.RecentRatioRecommendations(group, now, control.LowerConfirmations-1)
		if queryErr != nil {
			result.reasons = append(result.reasons, "无法读取降价确认历史")
		} else {
			cutoff := now.Add(-time.Duration(control.LowerStableWindowMinutes) * time.Minute)
			for _, item := range recommendations {
				historyDirection, _, ok := ratioHistoryDirection(item)
				if !ok || historyDirection != "lower" || item.ObservationAt.Before(cutoff) {
					break
				}
				result.confirmationCount++
			}
			if result.confirmationCount < control.LowerConfirmations {
				result.reasons = append(result.reasons, fmt.Sprintf("降价连续确认 %d/%d", result.confirmationCount, control.LowerConfirmations))
			}
		}
	}
	result.eligible = len(result.reasons) == 0
	return result
}

func ratioHistoryDirection(item storage.RatioActionHistory) (string, float64, bool) {
	before, beforeOK := numberFloat(decodeMap(item.BeforeJSON)["ratio"])
	after, afterOK := numberFloat(decodeMap(item.AfterJSON)["ratio"])
	if !beforeOK || !afterOK || before <= 0 || math.Abs(after-before) <= 1e-12 {
		return "", 0, false
	}
	if after > before {
		return "raise", (after - before) / before, true
	}
	return "lower", (before - after) / before, true
}

func preferredAggregateMargin(aggregate storage.MarginAggregate) *float64 {
	if aggregate.GrossMarginRate != nil {
		return aggregate.GrossMarginRate
	}
	return aggregate.ExpectedMarginRate
}

func marginFactsWithin(facts []storage.MarginFact, now time.Time, minutes int) []storage.MarginFact {
	if minutes <= 0 {
		return nil
	}
	cutoff := now.Add(-time.Duration(minutes) * time.Minute)
	result := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		observedAt := fact.BucketEnd
		if observedAt.IsZero() {
			observedAt = fact.UpdatedAt
		}
		if observedAt.IsZero() || !observedAt.Before(cutoff) {
			result = append(result, fact)
		}
	}
	return result
}

func groupFacts(facts []storage.MarginFact) map[string][]storage.MarginFact {
	out := map[string][]storage.MarginFact{}
	for _, fact := range facts {
		group := strings.TrimSpace(fact.DownstreamGroup)
		if group != "" {
			out[group] = append(out[group], fact)
		}
	}
	return out
}

func selectRatioCandidate(raw, current, minimum, maximum float64, precision int, routes []simulator.Route, hardFloor, maxPrimaryShare float64, targetMargins ...float64) (float64, []simulator.Result) {
	return selectRatioCandidateWithEvaluator(raw, current, minimum, maximum, precision, func(ratio float64) ([]simulator.Result, bool) {
		results := simulator.Evaluate(routes, ratio, hardFloor, maxPrimaryShare)
		return results, scenarioResultsPassed(results)
	}, targetMargins...)
}

func selectModelSafeRatioCandidate(raw, current, minimum, maximum float64, precision int, routes []simulator.Route, routesByModel map[string][]simulator.Route, hardFloor, maxPrimaryShare, targetMargin float64) (float64, []simulator.Result) {
	return selectRatioCandidateWithEvaluator(raw, current, minimum, maximum, precision, func(ratio float64) ([]simulator.Result, bool) {
		results := simulator.Evaluate(routes, ratio, hardFloor, maxPrimaryShare)
		if !scenarioResultsPassed(results) {
			return results, false
		}
		for _, modelRoutes := range routesByModel {
			if !scenarioResultsPassed(simulator.Evaluate(modelRoutes, ratio, hardFloor, maxPrimaryShare)) {
				return results, false
			}
		}
		return results, true
	}, targetMargin)
}

func selectRatioCandidateWithEvaluator(raw, current, minimum, maximum float64, precision int, evaluate func(float64) ([]simulator.Result, bool), targetMargins ...float64) (float64, []simulator.Result) {
	targeted := len(targetMargins) > 0 && !math.IsNaN(targetMargins[0]) && !math.IsInf(targetMargins[0], 0)
	if math.Abs(raw-current) < 1e-9 || (!targeted && ratioEqualAtPrecision(raw, current, precision)) {
		results, _ := evaluate(current)
		return current, results
	}
	candidates := optimizer.RatioGridCandidates(raw, current, minimum, maximum, precision)
	if targeted {
		// The grid candidates are already limited to the values around the
		// gain-limited proposal. Pick the safe one whose simulated normal
		// margin is closest to the configured target instead of the one that
		// happens to be closest to the raw ratio.
		bestDistance := math.Inf(1)
		bestMoveDistance := math.Inf(1)
		var bestRatio float64
		var bestResults []simulator.Result
		if ratioEqualAtPrecision(raw, current, precision) {
			results, passed := evaluate(current)
			if passed && len(results) > 0 && results[0].Margin != nil {
				bestDistance = math.Abs(*results[0].Margin - targetMargins[0])
				bestMoveDistance = math.Abs(current - raw)
				bestRatio, bestResults = current, results
			}
		}
		for _, candidate := range candidates {
			results, passed := evaluate(candidate)
			if !passed || len(results) == 0 || results[0].Margin == nil {
				continue
			}
			distance := math.Abs(*results[0].Margin - targetMargins[0])
			moveDistance := math.Abs(candidate - raw)
			if distance < bestDistance-1e-12 ||
				(math.Abs(distance-bestDistance) <= 1e-12 && moveDistance < bestMoveDistance-1e-12) {
				bestDistance, bestMoveDistance = distance, moveDistance
				bestRatio, bestResults = candidate, results
			}
		}
		if bestResults != nil {
			return bestRatio, bestResults
		}
	} else {
		for _, candidate := range candidates {
			results, passed := evaluate(candidate)
			if passed {
				return candidate, results
			}
		}
	}

	precision = optimizer.NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	low := int64(math.Ceil(raw*scale - 1e-9))
	minimumGrid := int64(math.Ceil(minimum*scale - 1e-9))
	maximumGrid := int64(math.Floor(maximum*scale + 1e-9))
	if low < minimumGrid {
		low = minimumGrid
	}
	if raw > current {
		firstRaise := int64(math.Floor(current*scale+1e-9)) + 1
		if low < firstRaise {
			low = firstRaise
		}
	} else {
		lastLower := int64(math.Ceil(current*scale-1e-9)) - 1
		if maximumGrid > lastLower {
			maximumGrid = lastLower
		}
	}

	high := maximumGrid
	var selectedResults []simulator.Result
	for low <= high {
		middle := low + (high-low)/2
		candidate := float64(middle) / scale
		results, passed := evaluate(candidate)
		if passed {
			selectedResults = results
			high = middle - 1
		} else {
			low = middle + 1
		}
	}
	if selectedResults != nil {
		return float64(low) / scale, selectedResults
	}
	results, _ := evaluate(current)
	return current, results
}

func scenarioResultsPassed(results []simulator.Result) bool {
	for _, result := range results {
		if !result.Passed {
			return false
		}
	}
	return true
}

func ratioEqualAtPrecision(left, right float64, precision int) bool {
	precision = optimizer.NormalizeRatioPrecision(precision)
	return math.Abs(left-right) < 0.5/math.Pow10(precision)
}

func pointerDelta(left, right *float64) any {
	if left == nil || right == nil {
		return nil
	}
	return *left - *right
}

func modelsFromFacts(facts []storage.MarginFact) map[string]struct{} {
	out := map[string]struct{}{}
	for _, fact := range facts {
		if model := strings.TrimSpace(fact.ModelName); model != "" {
			out[model] = struct{}{}
		}
	}
	return out
}

func maxPriorityForGroup(channels []downstream.RemoteChannel, group string) int {
	maxPriority, found := 0, false
	for _, channel := range channels {
		if channel.Status != 1 || !contains(channel.Groups, group) || channel.Binding == nil {
			continue
		}
		if !found || channel.Priority > maxPriority {
			maxPriority, found = channel.Priority, true
		}
	}
	return maxPriority
}

func hasCurrentChannelForGroup(channels []downstream.RemoteChannel, group string) bool {
	for _, channel := range channels {
		if contains(channel.Groups, group) {
			return true
		}
	}
	return false
}

func (s *Service) candidatesForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy) ([]candidateInfo, int) {
	result := s.candidateResultForGroup(group, currentRatio, maxPriority, requiredModels, channels, facts, healthSignals, models)
	return result.candidates, result.healthExcluded
}

func (s *Service) candidateResultForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy) groupCandidateResult {
	factsByChannel := map[int64][]storage.MarginFact{}
	factsByChannelModel := map[int64]map[string][]storage.MarginFact{}
	for _, fact := range facts {
		factsByChannel[fact.DownstreamChannelID] = append(factsByChannel[fact.DownstreamChannelID], fact)
		model := strings.TrimSpace(fact.ModelName)
		if model == "" {
			continue
		}
		if factsByChannelModel[fact.DownstreamChannelID] == nil {
			factsByChannelModel[fact.DownstreamChannelID] = map[string][]storage.MarginFact{}
		}
		factsByChannelModel[fact.DownstreamChannelID][model] = append(factsByChannelModel[fact.DownstreamChannelID][model], fact)
	}
	result := groupCandidateResult{}
	staticCandidates := []candidateInfo{}
	capabilityCandidates := []candidateInfo{}
	base := []candidateInfo{}
	for _, channel := range channels {
		if channel.Status != 1 || !contains(channel.Groups, group) {
			continue
		}
		result.enabledChannels++
		if channel.Binding == nil {
			continue
		}
		result.boundChannels++
		supportedModels := supportedRequiredModels(channel, requiredModels)
		// 模型声明处理：ignoreAll 时忽略全部渠道的模型声明；否则应用
		// 渠道级排除表。被忽略/排除的模型不参与该渠道的成本置信度
		// 门禁、路由覆盖和权重计算。
		if models.ignoreAll {
			supportedModels = map[string]struct{}{}
		} else if excluded := models.exclusions[channel.ID]; len(excluded) > 0 {
			for model := range supportedModels {
				if _, drop := excluded[model]; drop {
					delete(supportedModels, model)
				}
			}
		}
		capabilityCandidates = append(capabilityCandidates, candidateInfo{supportedModels: cloneModelSet(supportedModels)})
		costRate, confidence, ok := s.channelCostRate(channel, currentRatio, factsByChannel[channel.ID])
		if !ok || costRate <= 0 {
			continue
		}
		result.costedChannels++
		modelCostBases := map[string]float64{}
		modelConfidences := map[string]string{}
		for model := range supportedModels {
			modelRate, modelConfidence, modelOK := s.channelCostRate(channel, currentRatio, factsByChannelModel[channel.ID][model])
			if !modelOK || modelRate <= 0 {
				modelCostBases[model] = costRate * currentRatio
				modelConfidences[model] = confidence
				continue
			}
			modelCostBases[model] = modelRate * currentRatio
			modelConfidences[model] = modelConfidence
		}
		signal := channelHealthSignal(healthSignals, channel.ID)
		candidate := candidateInfo{
			channel: channel, costRate: costRate, costBase: costRate * currentRatio,
			supportedModels: supportedModels, modelCostBases: modelCostBases, modelConfidences: modelConfidences,
			confidence: confidence, currentPrimary: channel.Priority == maxPriority,
			healthState: signal.state, healthReason: signal.reason,
		}
		staticCandidates = append(staticCandidates, candidate)
		switch signal.state {
		case storage.HealthStateHealthy:
			candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 3, 1, 1, true
		case storage.HealthStateDegraded:
			candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 2, 0.35, 3, false
			candidate.healthMaxShare = 0.35
		case storage.HealthStateHalfOpen:
			candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 1, 0.15, 3, false
			candidate.healthMaxShare = 0.20
		case storage.HealthStateUnknown:
			candidate.healthRank, candidate.healthWeight, candidate.healthRisk, candidate.healthAuto = 0, 0.05, 3, false
			candidate.healthMaxShare = 0.10
			candidate.healthBlocked = "存在健康状态未知渠道，策略需要人工确认"
		case storage.HealthStateOpen, storage.HealthStateManualOff:
			result.healthExcluded++
			continue
		default:
			result.healthExcluded++
			continue
		}
		base = append(base, candidate)
	}
	hasStable := false
	hasHalfOpen := false
	stableModels := map[string]struct{}{}
	for _, candidate := range base {
		switch candidate.healthState {
		case storage.HealthStateHealthy, storage.HealthStateDegraded:
			hasStable = true
			for model := range candidate.supportedModels {
				stableModels[model] = struct{}{}
			}
		case storage.HealthStateHalfOpen:
			hasHalfOpen = true
		}
	}
	for _, candidate := range base {
		if candidate.healthState == storage.HealthStateUnknown && hasStable && !coversModelOutside(candidate, stableModels) {
			continue
		}
		if candidate.healthState == storage.HealthStateHalfOpen && !hasStable {
			continue
		}
		result.candidates = append(result.candidates, candidate)
	}
	if len(result.candidates) == 0 && !hasStable && !hasHalfOpen {
		result.candidates = base
	}
	result.capabilityMissingModels = missingModelCoverage(capabilityCandidates, requiredModels)
	result.staticMissingModels = missingModelCoverage(staticCandidates, requiredModels)
	result.eligibleMissingModels = missingModelCoverage(result.candidates, requiredModels)
	return result
}

func coversModelOutside(candidate candidateInfo, covered map[string]struct{}) bool {
	for model := range candidate.supportedModels {
		if _, ok := covered[model]; !ok {
			return true
		}
	}
	return false
}

func supportedRequiredModels(channel downstream.RemoteChannel, required map[string]struct{}) map[string]struct{} {
	supported := map[string]struct{}{}
	models := parseModels(channel.Models)
	for model := range required {
		if _, ok := models[model]; ok {
			supported[model] = struct{}{}
		}
	}
	return supported
}

// strategyModelExclusionSets 把策略配置的渠道模型排除表转换为
// 渠道 ID → 被排除模型集合 的索引。键为渠道 ID 的字符串形式。
func strategyModelExclusionSets(values map[string][]string) map[int64]map[string]struct{} {
	if len(values) == 0 {
		return nil
	}
	sets := make(map[int64]map[string]struct{}, len(values))
	for rawChannel, models := range values {
		channelID, err := strconv.ParseInt(strings.TrimSpace(rawChannel), 10, 64)
		if err != nil || channelID <= 0 {
			continue
		}
		for _, model := range models {
			model = strings.TrimSpace(model)
			if model == "" {
				continue
			}
			if sets[channelID] == nil {
				sets[channelID] = map[string]struct{}{}
			}
			sets[channelID][model] = struct{}{}
		}
	}
	return sets
}

func cloneModelSet(models map[string]struct{}) map[string]struct{} {
	out := make(map[string]struct{}, len(models))
	for model := range models {
		out[model] = struct{}{}
	}
	return out
}

func missingModelCoverage(candidates []candidateInfo, required map[string]struct{}) []string {
	missing := make(map[string]struct{}, len(required))
	for model := range required {
		missing[model] = struct{}{}
	}
	for _, candidate := range candidates {
		for model := range candidate.supportedModels {
			delete(missing, model)
		}
	}
	return sortedModelKeys(missing)
}

func sortedModelKeys(models map[string]struct{}) []string {
	out := make([]string, 0, len(models))
	for model := range models {
		out = append(out, model)
	}
	sort.Strings(out)
	return out
}

func candidateBlockedReason(result groupCandidateResult) (string, string) {
	switch {
	case result.enabledChannels == 0:
		return "no_enabled_candidate", "分组内没有启用渠道"
	case result.boundChannels == 0:
		return "no_bound_candidate", "启用渠道均未绑定有效上游 Key"
	case result.costedChannels == 0:
		return "no_cost_candidate", "启用且已绑定的渠道均缺少可用成本数据"
	case result.healthExcluded > 0:
		return "no_healthy_candidate", "健康状态不允许任何渠道参与自动策略"
	default:
		return "no_cost_candidate", "没有可用于规划的渠道"
	}
}

func selectCoveringCandidates(candidates []candidateInfo, required map[string]struct{}, minimumCount int, enforceCoverage bool) []candidateInfo {
	selected := make([]candidateInfo, 0, len(candidates))
	selectedIDs := map[int64]struct{}{}
	uncovered := make(map[string]struct{}, len(required))
	for model := range required {
		uncovered[model] = struct{}{}
	}
	for enforceCoverage && len(uncovered) > 0 {
		best := -1
		bestCoverage := 0
		for index, candidate := range candidates {
			if _, ok := selectedIDs[candidate.channel.ID]; ok {
				continue
			}
			coverage := 0
			for model := range candidate.supportedModels {
				if _, ok := uncovered[model]; ok {
					coverage++
				}
			}
			if coverage == 0 {
				continue
			}
			if best < 0 || betterCoverageCandidate(candidate, candidates[best], coverage, bestCoverage) {
				best, bestCoverage = index, coverage
			}
		}
		if best < 0 {
			break
		}
		candidate := candidates[best]
		selected = append(selected, candidate)
		selectedIDs[candidate.channel.ID] = struct{}{}
		for model := range candidate.supportedModels {
			delete(uncovered, model)
		}
	}
	remaining := append([]candidateInfo(nil), candidates...)
	sort.SliceStable(remaining, func(i, j int) bool {
		return betterCoverageCandidate(remaining[i], remaining[j], 0, 0)
	})
	for _, candidate := range remaining {
		if len(selected) >= minimumCount {
			break
		}
		if _, ok := selectedIDs[candidate.channel.ID]; ok {
			continue
		}
		selected = append(selected, candidate)
		selectedIDs[candidate.channel.ID] = struct{}{}
	}
	return selected
}

func betterCoverageCandidate(left, right candidateInfo, leftCoverage, rightCoverage int) bool {
	if left.healthRank != right.healthRank {
		return left.healthRank > right.healthRank
	}
	if leftCoverage != rightCoverage {
		return leftCoverage > rightCoverage
	}
	if math.Abs(left.costRate-right.costRate) >= 1e-9 {
		return left.costRate < right.costRate
	}
	if left.currentPrimary != right.currentPrimary {
		return left.currentPrimary
	}
	return left.channel.ID < right.channel.ID
}

func modelAwareRoutes(selected []candidateInfo, weights map[int64]int, facts []storage.MarginFact, required map[string]struct{}) ([]simulator.Route, []map[string]any, map[string][]simulator.Route) {
	if len(required) == 0 {
		totalWeight := 0.0
		for _, candidate := range selected {
			totalWeight += float64(weights[candidate.channel.ID] + 10)
		}
		routes := make([]simulator.Route, 0, len(selected))
		for _, candidate := range selected {
			share := 0.0
			if totalWeight > 0 {
				share = float64(weights[candidate.channel.ID]+10) / totalWeight
			}
			routes = append(routes, simulator.Route{ChannelID: candidate.channel.ID, Share: share, CostBase: candidate.costBase})
		}
		return routes, []map[string]any{}, map[string][]simulator.Route{}
	}
	demand := map[string]float64{}
	for _, fact := range facts {
		model := strings.TrimSpace(fact.ModelName)
		if _, ok := required[model]; !ok {
			continue
		}
		value := fact.Revenue
		if value <= 0 {
			value = fact.ExpectedRevenue
		}
		if value > 0 {
			demand[model] += value
		}
	}
	totalDemand := 0.0
	for model := range required {
		totalDemand += demand[model]
	}
	if totalDemand <= 0 {
		for model := range required {
			demand[model] = 1
		}
		totalDemand = float64(len(required))
	}
	routes := []simulator.Route{}
	views := make([]map[string]any, 0, len(required))
	routesByModel := make(map[string][]simulator.Route, len(required))
	for _, model := range sortedModelKeys(required) {
		supporters := []candidateInfo{}
		totalWeight := 0.0
		for _, candidate := range selected {
			if _, ok := candidate.supportedModels[model]; !ok {
				continue
			}
			supporters = append(supporters, candidate)
			totalWeight += float64(weights[candidate.channel.ID] + 10)
		}
		managedByNewAPI := len(supporters) == 0
		if managedByNewAPI {
			for _, candidate := range selected {
				supporters = append(supporters, candidate)
				totalWeight += float64(weights[candidate.channel.ID] + 10)
			}
		}
		channelViews := make([]map[string]any, 0, len(supporters))
		for _, candidate := range supporters {
			conditionalShare := 0.0
			if totalWeight > 0 {
				conditionalShare = float64(weights[candidate.channel.ID]+10) / totalWeight
			}
			demandShare := demand[model] / totalDemand
			costBase := candidate.modelCostBases[model]
			if costBase <= 0 {
				costBase = candidate.costBase
			}
			modelConfidence := candidate.modelConfidences[model]
			if modelConfidence == "" {
				modelConfidence = candidate.confidence
			}
			modelRoute := simulator.Route{ChannelID: candidate.channel.ID, Share: conditionalShare, CostBase: costBase}
			routesByModel[model] = append(routesByModel[model], modelRoute)
			routes = append(routes, simulator.Route{ChannelID: candidate.channel.ID, Share: demandShare * conditionalShare, CostBase: costBase})
			channelViews = append(channelViews, map[string]any{
				"id": candidate.channel.ID, "name": candidate.channel.Name,
				"share": conditionalShare, "cost_base": costBase, "confidence": modelConfidence,
			})
		}
		views = append(views, map[string]any{
			"model": model, "demand_share": demand[model] / totalDemand,
			"managed_by_newapi": managedByNewAPI, "channels": channelViews,
		})
	}
	return routes, views, routesByModel
}

func routeWeightedCost(routes []simulator.Route) float64 {
	total := 0.0
	for _, route := range routes {
		total += route.Share * route.CostBase
	}
	return total
}

func modelCostConfidenceBlock(selected []candidateInfo, required map[string]struct{}, minimum string) string {
	for _, model := range sortedModelKeys(required) {
		for _, candidate := range selected {
			if _, ok := candidate.supportedModels[model]; !ok {
				continue
			}
			if !costConfidenceMeets(candidate.modelConfidences[model], minimum) {
				return fmt.Sprintf("渠道 %s 的模型 %s 成本置信度不足，策略需要人工确认", candidate.channel.Name, model)
			}
		}
	}
	return ""
}

func costConfidenceMeets(actual, minimum string) bool {
	rank := map[string]int{"low": 1, "medium": 2, "high": 3}
	actualRank, ok := rank[actual]
	minimumRank, minimumOK := rank[minimum]
	if !minimumOK {
		minimumRank = rank["high"]
	}
	return ok && actualRank >= minimumRank
}

func evaluateModelScenarios(routesByModel map[string][]simulator.Route, ratio, hardFloor, maxPrimaryShare float64) ([]map[string]any, *float64, bool) {
	views := make([]map[string]any, 0, len(routesByModel))
	passed := true
	var worst *float64
	models := make([]string, 0, len(routesByModel))
	for model := range routesByModel {
		models = append(models, model)
	}
	sort.Strings(models)
	for _, model := range models {
		results := simulator.Evaluate(routesByModel[model], ratio, hardFloor, maxPrimaryShare)
		modelPassed := scenarioResultsPassed(results)
		modelWorst := simulator.WorstMargin(results)
		worst = lowerMargin(worst, modelWorst)
		if !modelPassed {
			passed = false
		}
		var normalMargin *float64
		if len(results) > 0 {
			normalMargin = results[0].Margin
		}
		views = append(views, map[string]any{
			"model": model, "passed": modelPassed, "normal_margin": normalMargin, "worst_margin": modelWorst,
		})
	}
	return views, worst, passed
}

func modelRoutesWorstMargin(routesByModel map[string][]simulator.Route, ratio, hardFloor, maxPrimaryShare float64) *float64 {
	var worst *float64
	for _, routes := range routesByModel {
		worst = lowerMargin(worst, simulator.WorstMargin(simulator.Evaluate(routes, ratio, hardFloor, maxPrimaryShare)))
	}
	return worst
}

func lowerMargin(left, right *float64) *float64 {
	if left == nil {
		return right
	}
	if right == nil || *left <= *right {
		return left
	}
	return right
}

func routeSharesByChannel(routes []simulator.Route) map[int64]float64 {
	shares := map[int64]float64{}
	for _, route := range routes {
		shares[route.ChannelID] += route.Share
	}
	return shares
}

func channelHealthSignal(healthSignals map[int64]channelHealth, channelID int64) channelHealth {
	if healthSignals == nil {
		return channelHealth{
			state:  storage.HealthStateHealthy,
			reason: "未接入健康监控，按传统策略处理",
		}
	}
	signal, ok := healthSignals[channelID]
	if !ok || signal.state == "" {
		return channelHealth{
			state:  storage.HealthStateUnknown,
			reason: "暂无健康快照",
		}
	}
	return signal
}

func channelIsPrimary(channel downstream.RemoteChannel, maxPriority int) bool {
	return channel.Priority == maxPriority
}

func (s *Service) channelCostRate(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact) (float64, string, bool) {
	if currentRatio <= 0 {
		return 0, "low", false
	}
	currentCostBase, hasCurrentCost := s.currentChannelCostBase(channel)
	if len(facts) > 0 {
		aggregate := storage.AggregateMargins(facts)
		if hasCurrentCost {
			if variance, ok := observedCostVariance(facts); ok && aggregate.CoverageRate >= 0.5 {
				return currentCostBase * variance / currentRatio, qualityConfidence(aggregate), true
			}
			return currentCostBase / currentRatio, "estimated", true
		}
		if aggregate.Cost != nil && aggregate.Revenue > 0 && aggregate.CoverageRate >= 0.5 {
			return *aggregate.Cost / aggregate.Revenue, qualityConfidence(aggregate), true
		}
		if aggregate.ExpectedRevenue > 0 && aggregate.ExpectedCost > 0 {
			return aggregate.ExpectedCost / aggregate.ExpectedRevenue, "medium", true
		}
	}
	if hasCurrentCost {
		return currentCostBase / currentRatio, "estimated", true
	}
	return 0, "low", false
}

func (s *Service) currentChannelCostBase(channel downstream.RemoteChannel) (float64, bool) {
	binding := channel.Binding
	if binding == nil || binding.UpstreamGroupID == nil && strings.TrimSpace(binding.UpstreamKeyGroup) == "" {
		return 0, false
	}
	if ratio := storage.EffectiveUpstreamRatio(*binding, binding.UpstreamRatio); ratio > 0 {
		if s.channels != nil {
			if upstream, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
				ratio = connector.ApplyRechargeMultiplier(ratio, upstream.RechargeMultiplier, upstream.RechargeMultiplierMode)
			}
		}
		return ratio, true
	}
	if s.rates == nil {
		return 0, false
	}
	rates, err := s.rates.ListByChannel(binding.UpstreamChannelID)
	if err != nil {
		return 0, false
	}
	for _, rate := range rates {
		if !storage.RateMatchesBinding(rate, *binding) || rate.Ratio <= 0 {
			continue
		}
		cost := storage.EffectiveUpstreamRatio(*binding, rate.Ratio)
		if s.channels != nil {
			if upstream, findErr := s.channels.FindByID(binding.UpstreamChannelID); findErr == nil {
				cost = connector.ApplyRechargeMultiplier(cost, upstream.RechargeMultiplier, upstream.RechargeMultiplierMode)
			}
		}
		return cost, true
	}
	return 0, false
}

func observedCostVariance(facts []storage.MarginFact) (float64, bool) {
	actualCost := 0.0
	expectedCost := 0.0
	for _, fact := range facts {
		switch fact.Quality {
		case storage.MarginQualityExact, storage.MarginQualityEstimated, storage.MarginQualityBackfilledEstimate:
			if fact.ExpectedCost <= 0 {
				continue
			}
			actualCost += fact.Cost
			expectedCost += fact.ExpectedCost
		}
	}
	if actualCost <= 0 || expectedCost <= 0 {
		return 0, false
	}
	variance := actualCost / expectedCost
	if math.IsNaN(variance) || math.IsInf(variance, 0) || variance <= 0 {
		return 0, false
	}
	return variance, true
}

func (s *Service) routingActions(policy storage.StrategyPolicy, channels map[int64]downstream.RemoteChannel, priorities, weights map[int64][]controlProposal, healthSignals map[int64]channelHealth, routingGroups map[string]routingGroupTransition) []pendingAction {
	ids := make([]int64, 0, len(priorities)+len(weights))
	seen := map[int64]struct{}{}
	for id := range priorities {
		seen[id] = struct{}{}
	}
	for id := range weights {
		seen[id] = struct{}{}
	}
	for id := range seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := []pendingAction{}
	type channelChange struct {
		id             int64
		name           string
		groups         map[string]struct{}
		before         map[string]any
		after          map[string]any
		priorityBefore *int
		priorityAfter  *int
		weightBefore   *int
		weightAfter    *int
		passed         bool
	}
	changes := map[int64]*channelChange{}
	ensureChange := func(id int64, channel downstream.RemoteChannel) *channelChange {
		change := changes[id]
		if change == nil {
			change = &channelChange{id: id, name: channel.Name, groups: map[string]struct{}{}, before: map[string]any{"id": id, "name": channel.Name}, after: map[string]any{"id": id, "name": channel.Name}, passed: true}
			changes[id] = change
		}
		return change
	}
	for _, id := range ids {
		channel := channels[id]
		if proposals := priorities[id]; len(proposals) > 0 {
			values := make([]int, 0, len(proposals))
			groups := make([]string, 0, len(proposals))
			passed := true
			for _, proposal := range proposals {
				values = append(values, proposal.value)
				groups = append(groups, proposal.group)
				passed = passed && proposal.passed
			}
			value, consistent := uniqueInt(values)
			if !consistent {
				out = append(out, pendingAction{actionType: "notify_only", scopeType: "channel", scopeID: strconv.FormatInt(id, 10), affectedGroups: groups, affectedChannels: []int64{id}, reason: "cross_group_priority_conflict", blockedReason: "共享渠道在不同分组中需要不同 Priority", impact: map[string]any{"channel": channel.Name, "groups": groups, "proposals": values}})
			} else if value != channel.Priority {
				change := ensureChange(id, channel)
				change.before["priority"], change.after["priority"] = channel.Priority, value
				before, after := channel.Priority, value
				change.priorityBefore, change.priorityAfter = &before, &after
				change.passed = change.passed && passed
				for _, group := range groups {
					change.groups[group] = struct{}{}
				}
			}
		}
		if proposals := weights[id]; len(proposals) > 0 {
			values := make([]int, 0, len(proposals))
			groups := make([]string, 0, len(proposals))
			passed := true
			for _, proposal := range proposals {
				values = append(values, proposal.value)
				groups = append(groups, proposal.group)
				passed = passed && proposal.passed
			}
			value, consistent := uniqueInt(values)
			if !consistent {
				out = append(out, pendingAction{actionType: "notify_only", scopeType: "channel", scopeID: strconv.FormatInt(id, 10), affectedGroups: groups, affectedChannels: []int64{id}, reason: "cross_group_weight_conflict", blockedReason: "共享渠道在不同分组中需要不同 Weight", impact: map[string]any{"channel": channel.Name, "groups": groups, "proposals": values}})
			} else if value != channel.Weight {
				change := ensureChange(id, channel)
				change.before["weight"], change.after["weight"] = channel.Weight, value
				before, after := channel.Weight, value
				change.weightBefore, change.weightAfter = &before, &after
				change.passed = change.passed && passed
				for _, group := range groups {
					change.groups[group] = struct{}{}
				}
			}
		}
	}

	// Priority and Weight are global channel fields in NewAPI. Build connected
	// group components so a shared channel is never split across two actions.
	type component struct {
		groups  map[string]struct{}
		changes map[int64]*channelChange
	}
	components := []*component{}
	for _, id := range ids {
		change := changes[id]
		if change == nil {
			continue
		}
		matches := []int{}
		for index, item := range components {
			for group := range change.groups {
				if _, ok := item.groups[group]; ok {
					matches = append(matches, index)
					break
				}
			}
		}
		if len(matches) == 0 {
			item := &component{groups: map[string]struct{}{}, changes: map[int64]*channelChange{id: change}}
			for group := range change.groups {
				item.groups[group] = struct{}{}
			}
			components = append(components, item)
			continue
		}
		base := components[matches[0]]
		base.changes[id] = change
		for group := range change.groups {
			base.groups[group] = struct{}{}
		}
		for i := len(matches) - 1; i >= 1; i-- {
			otherIndex := matches[i]
			other := components[otherIndex]
			for group := range other.groups {
				base.groups[group] = struct{}{}
			}
			for channelID, value := range other.changes {
				base.changes[channelID] = value
			}
			components = append(components[:otherIndex], components[otherIndex+1:]...)
		}
	}
	for _, item := range components {
		groups := make([]string, 0, len(item.groups))
		for group := range item.groups {
			groups = append(groups, group)
		}
		sort.Strings(groups)
		channelIDs := make([]int64, 0, len(item.changes))
		for id := range item.changes {
			channelIDs = append(channelIDs, id)
		}
		sort.Slice(channelIDs, func(i, j int) bool { return channelIDs[i] < channelIDs[j] })
		before, after := make([]map[string]any, 0, len(channelIDs)), make([]map[string]any, 0, len(channelIDs))
		transition := routingTransition{}
		dataWarnings := []map[string]any{}
		for _, group := range groups {
			if value, ok := routingGroups[group]; ok {
				transition.Groups = append(transition.Groups, value)
				if value.DataBlockedReason != "" {
					dataWarnings = append(dataWarnings, map[string]any{"group": group, "reason": value.DataBlockedReason})
				}
			}
		}
		healthTransitions := make([]map[string]any, 0, len(channelIDs))
		for _, id := range channelIDs {
			change := item.changes[id]
			before, after = append(before, change.before), append(after, change.after)
			if !change.passed {
				for index := range transition.Groups {
					transition.Groups[index].ScenariosPassed = false
				}
			}
			signal := channelHealthSignal(healthSignals, id)
			transition.Channels = append(transition.Channels, routingTransitionChannel{
				PriorityBefore: change.priorityBefore,
				PriorityAfter:  change.priorityAfter,
				WeightBefore:   change.weightBefore,
				WeightAfter:    change.weightAfter,
			})
			healthTransitions = append(healthTransitions, map[string]any{
				"id": id, "name": change.name, "state": signal.state, "reason": signal.reason,
			})
		}
		authorization := authorizeRoutingTransition(policy, transition)
		out = append(out, pendingAction{
			actionType: "set_group_routing", risk: authorization.risk,
			scopeType: "group", scopeID: strings.Join(groups, ", "), reason: authorization.reason,
			affectedGroups: groups, affectedChannels: channelIDs,
			before: map[string]any{"channels": before}, after: map[string]any{"channels": after},
			impact: map[string]any{
				"groups": groups, "channel_count": len(channelIDs),
				"authorization_reason": authorization.reason, "health_transitions": healthTransitions,
				"data_warnings": dataWarnings,
			},
			autoEligible: authorization.autoEligible, blockedReason: authorization.blockedReason,
			manualOverrideAllowed: authorization.manualOverrideAllowed,
		})
	}
	return out
}
