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
	channel        downstream.RemoteChannel
	costRate       float64
	costBase       float64
	confidence     string
	currentPrimary bool
	healthState    storage.HealthState
	healthReason   string
	healthRank     int
	healthWeight   float64
	healthMaxShare float64
	healthRisk     int
	healthAuto     bool
	healthBlocked  string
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
	weightedMargin, weightedRevenue := 0.0, 0.0
	var worstMargin *float64
	planConfidence := "high"

	for _, group := range mapKeysSorted(groups24) {
		rows24 := groups24[group]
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
		requiredModels := modelsFromFacts(rows24)
		currentMaxPriority := maxPriorityForGroup(state.Channels, group)
		candidates, healthExcluded := s.candidatesForGroup(group, currentRatio, currentMaxPriority, requiredModels, state.Channels, rows24, healthSignals)
		if len(candidates) == 0 {
			reason, blocked := "no_cost_candidate", "没有同时具备绑定、模型覆盖和成本数据的启用渠道"
			if healthExcluded > 0 {
				reason, blocked = "no_healthy_candidate", "健康状态不允许任何渠道参与自动策略"
			}
			notices = append(notices, pendingAction{actionType: "notify_only", scopeType: "group", scopeID: group, reason: reason, blockedReason: blocked, impact: map[string]any{"current_margin": *currentMargin, "health_excluded": healthExcluded}})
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
		selectedRaw := make([]optimizer.Candidate, 0, len(candidates))
		candidateByID := map[int64]candidateInfo{}
		for _, candidate := range candidates {
			candidateByID[candidate.channel.ID] = candidate
			selectedRaw = append(selectedRaw, optimizer.Candidate{ID: candidate.channel.ID, CostRate: candidate.costRate, CurrentPrimary: candidate.currentPrimary, HealthRank: candidate.healthRank, ScoreWeight: candidate.healthWeight, MaxShare: candidate.healthMaxShare})
		}
		selectedRaw = optimizer.Cheapest(selectedRaw, minimumCount)
		allocation := optimizer.Allocate(selectedRaw, policy.MaxPrimaryShare)
		weightedCostBase := 0.0
		routes := make([]simulator.Route, 0, len(selectedRaw))
		selectedIDs := map[int64]struct{}{}
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			share := allocation.Shares[selected.ID]
			weightedCostBase += share * candidate.costBase
			routes = append(routes, simulator.Route{ChannelID: selected.ID, Share: share, CostBase: candidate.costBase})
			selectedIDs[selected.ID] = struct{}{}
		}

		healthAutoEligible := true
		healthRisk := 1
		healthBlockedReason := ""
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
		currentRouteResults := simulator.Evaluate(routes, currentRatio, policy.HardFloor, policy.MaxPrimaryShare)
		currentRouteMargin := currentRouteResults[0].Margin
		pricingMargin := *currentMargin
		if currentRouteMargin != nil {
			pricingMargin = *currentRouteMargin
		}
		allowLower := confidence == "high" && aggregate1.GrossMarginRate != nil && *aggregate1.GrossMarginRate > policy.BandHigh &&
			*currentMargin > policy.BandHigh && currentRouteMargin != nil && *currentRouteMargin > policy.BandHigh
		ratioPrecision := optimizer.NormalizeRatioPrecision(policy.RatioPrecision)
		rawProposedRatio := optimizer.ProposeRatioRaw(optimizer.PriceInput{
			CurrentRatio: currentRatio, CurrentMargin: pricingMargin, WeightedCost: weightedCostBase,
			TargetMargin: policy.TargetMargin, BandLow: policy.BandLow, BandHigh: policy.BandHigh,
			Gain: policy.PriceGain, MaxRaisePct: policy.MaxRaisePct, MaxLowerPct: policy.MaxLowerPct, AllowLower: allowLower,
		})
		minimumRatio := currentRatio * (1 - policy.MaxLowerPct)
		maximumRatio := currentRatio * (1 + policy.MaxRaisePct)
		proposedRatio, results := selectRatioCandidate(rawProposedRatio, currentRatio, minimumRatio, maximumRatio, ratioPrecision, routes, policy.HardFloor, policy.MaxPrimaryShare)
		rawResults := simulator.Evaluate(routes, rawProposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
		rawProposedMargin := rawResults[0].Margin
		rawWorstMargin := simulator.WorstMargin(rawResults)
		groupWorst := simulator.WorstMargin(results)
		passed := true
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
			Group: group, CurrentPrimary: currentPrimary, ProposedPrimary: proposedPrimary, ScenariosPassed: passed,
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
			risk := 2
			if healthRisk > risk {
				risk = healthRisk
			}
			action := pendingAction{
				actionType: "set_group_ratio", risk: risk,
				scopeType: "group", scopeID: group, reason: "margin_band_control",
				before: map[string]any{"ratio": currentRatio}, after: map[string]any{"ratio": proposedRatio},
				impact: impact, blockedReason: blockReason, manualOverrideAllowed: manualOverrideAllowed,
			}
			if proposedRatio > currentRatio {
				action.autoEligible = policy.AutoRaisePrice && passed && healthAutoEligible
				ratioRaises = append(ratioRaises, action)
			} else {
				action.risk = 3
				action.autoEligible = policy.AutoLowerPrice && passed && allowLower && healthAutoEligible
				if !allowLower {
					action.blockedReason = "自动降价需要 1 小时和 24 小时高质量利润同时高于上限"
					action.manualOverrideAllowed = false
				}
				ratioLowers = append(ratioLowers, action)
			}
		}

		channelViews := []map[string]any{}
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			channelViews = append(channelViews, map[string]any{"id": selected.ID, "name": candidate.channel.Name, "cost_rate": candidate.costRate, "share": allocation.Shares[selected.ID], "weight": allocation.Weights[selected.ID], "confidence": candidate.confidence, "health_state": candidate.healthState, "health_reason": candidate.healthReason, "health_weight": candidate.healthWeight, "health_max_share": candidate.healthMaxShare})
		}
		groupSummaries = append(groupSummaries, map[string]any{
			"group": group, "confidence": confidence, "current_margin": *currentMargin, "hour_margin": floatValue(aggregate1.GrossMarginRate),
			"current_route_margin": currentRouteMargin,
			"raw_proposed_margin":  rawProposedMargin, "proposed_margin": normalMargin, "worst_margin": groupWorst,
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
			Sequence: index + 1, ActionType: action.actionType, Status: status,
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
	summary := map[string]any{"groups": groupSummaries, "action_count": len(actions), "executable_count": executable, "blocked_count": blocked, "health_signals_used": health.used, "health_summary": map[string]any{"configured": health.configured, "healthy": health.healthy, "degraded": health.degraded, "half_open": health.halfOpen, "open": health.open, "unknown": health.unknown, "manual_off": health.manualOff}}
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

func selectRatioCandidate(raw, current, minimum, maximum float64, precision int, routes []simulator.Route, hardFloor, maxPrimaryShare float64) (float64, []simulator.Result) {
	if ratioEqualAtPrecision(raw, current, precision) {
		return current, simulator.Evaluate(routes, current, hardFloor, maxPrimaryShare)
	}
	candidates := optimizer.RatioGridCandidates(raw, current, minimum, maximum, precision)
	for _, candidate := range candidates {
		results := simulator.Evaluate(routes, candidate, hardFloor, maxPrimaryShare)
		if scenarioResultsPassed(results) {
			return candidate, results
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
		results := simulator.Evaluate(routes, candidate, hardFloor, maxPrimaryShare)
		if scenarioResultsPassed(results) {
			selectedResults = results
			high = middle - 1
		} else {
			low = middle + 1
		}
	}
	if selectedResults != nil {
		return float64(low) / scale, selectedResults
	}
	return current, simulator.Evaluate(routes, current, hardFloor, maxPrimaryShare)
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

func (s *Service) candidatesForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth) ([]candidateInfo, int) {
	factsByChannel := map[int64][]storage.MarginFact{}
	for _, fact := range facts {
		factsByChannel[fact.DownstreamChannelID] = append(factsByChannel[fact.DownstreamChannelID], fact)
	}
	out := []candidateInfo{}
	healthExcluded := 0
	base := []candidateInfo{}
	for _, channel := range channels {
		if channel.Status != 1 || channel.Binding == nil || !contains(channel.Groups, group) || !supportsModels(channel, requiredModels) {
			continue
		}
		costRate, confidence, ok := s.channelCostRate(channel, currentRatio, factsByChannel[channel.ID])
		if !ok || costRate <= 0 {
			continue
		}
		signal := channelHealthSignal(healthSignals, channel.ID)
		candidate := candidateInfo{channel: channel, costRate: costRate, costBase: costRate * currentRatio, confidence: confidence, currentPrimary: channel.Priority == maxPriority, healthState: signal.state, healthReason: signal.reason}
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
			healthExcluded++
			continue
		default:
			healthExcluded++
			continue
		}
		base = append(base, candidate)
	}
	hasStable := false
	hasHalfOpen := false
	for _, candidate := range base {
		switch candidate.healthState {
		case storage.HealthStateHealthy, storage.HealthStateDegraded:
			hasStable = true
		case storage.HealthStateHalfOpen:
			hasHalfOpen = true
		}
	}
	for _, candidate := range base {
		if candidate.healthState == storage.HealthStateUnknown && hasStable {
			continue
		}
		if candidate.healthState == storage.HealthStateHalfOpen && !hasStable {
			continue
		}
		out = append(out, candidate)
	}
	if len(out) == 0 && !hasStable && !hasHalfOpen {
		out = base
	}
	return out, healthExcluded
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
				out = append(out, pendingAction{actionType: "notify_only", scopeType: "channel", scopeID: strconv.FormatInt(id, 10), reason: "cross_group_priority_conflict", blockedReason: "共享渠道在不同分组中需要不同 Priority", impact: map[string]any{"channel": channel.Name, "groups": groups, "proposals": values}})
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
				out = append(out, pendingAction{actionType: "notify_only", scopeType: "channel", scopeID: strconv.FormatInt(id, 10), reason: "cross_group_weight_conflict", blockedReason: "共享渠道在不同分组中需要不同 Weight", impact: map[string]any{"channel": channel.Name, "groups": groups, "proposals": values}})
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
		for _, group := range groups {
			if value, ok := routingGroups[group]; ok {
				transition.Groups = append(transition.Groups, value)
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
			before: map[string]any{"channels": before}, after: map[string]any{"channels": after},
			impact: map[string]any{
				"groups": groups, "channel_count": len(channelIDs),
				"authorization_reason": authorization.reason, "health_transitions": healthTransitions,
			},
			autoEligible: authorization.autoEligible, blockedReason: authorization.blockedReason,
			manualOverrideAllowed: authorization.manualOverrideAllowed,
		})
	}
	return out
}
