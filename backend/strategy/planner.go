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
}

type controlProposal struct {
	group   string
	current int
	value   int
	passed  bool
	impact  map[string]any
}

type pendingAction struct {
	actionType    string
	risk          int
	scopeType     string
	scopeID       string
	reason        string
	before        map[string]any
	after         map[string]any
	impact        map[string]any
	autoEligible  bool
	blockedReason string
}

func (s *Service) buildPlan(policy storage.StrategyPolicy, state *downstream.ControlState, facts24, facts1 []storage.MarginFact, trigger string, now time.Time) (*storage.RecommendationPlan, []storage.RecommendationAction, []storage.StrategyScenarioResult, error) {
	groups24 := groupFacts(facts24)
	groups1 := groupFacts(facts1)
	channelsByID := make(map[int64]downstream.RemoteChannel, len(state.Channels))
	for _, channel := range state.Channels {
		channelsByID[channel.ID] = channel
	}

	priorityProposals := map[int64][]controlProposal{}
	weightProposals := map[int64][]controlProposal{}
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
		requiredModels := modelsFromFacts(rows24)
		currentMaxPriority := maxPriorityForGroup(state.Channels, group)
		candidates := s.candidatesForGroup(group, currentRatio, currentMaxPriority, requiredModels, state.Channels, rows24)
		if len(candidates) == 0 {
			notices = append(notices, pendingAction{actionType: "notify_only", scopeType: "group", scopeID: group, reason: "no_cost_candidate", blockedReason: "没有同时具备绑定、模型覆盖和成本数据的启用渠道", impact: map[string]any{"current_margin": *currentMargin}})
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
			selectedRaw = append(selectedRaw, optimizer.Candidate{ID: candidate.channel.ID, CostRate: candidate.costRate, CurrentPrimary: candidate.currentPrimary})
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

		allowLower := confidence == "high" && aggregate1.GrossMarginRate != nil && *aggregate1.GrossMarginRate > policy.BandHigh && *currentMargin > policy.BandHigh
		proposedRatio := optimizer.ProposeRatio(optimizer.PriceInput{
			CurrentRatio: currentRatio, CurrentMargin: *currentMargin, WeightedCost: weightedCostBase,
			TargetMargin: policy.TargetMargin, BandLow: policy.BandLow, BandHigh: policy.BandHigh,
			Gain: policy.PriceGain, MaxRaisePct: policy.MaxRaisePct, MaxLowerPct: policy.MaxLowerPct, AllowLower: allowLower,
		})
		results := simulator.Evaluate(routes, proposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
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
		if groupWorst != nil && (worstMargin == nil || *groupWorst < *worstMargin) {
			value := *groupWorst
			worstMargin = &value
		}
		normalMargin := results[0].Margin
		if normalMargin != nil {
			weightedMargin += aggregate24.Revenue * *normalMargin
			weightedRevenue += aggregate24.Revenue
		}

		impact := map[string]any{"group": group, "current_margin": *currentMargin, "proposed_margin": normalMargin, "worst_margin": groupWorst, "current_ratio": currentRatio, "proposed_ratio": proposedRatio, "weight_error": allocation.Error}
		blockReason := ""
		if !passed {
			blockReason = "基础压力场景低于利润硬底线"
		}
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			priorityProposals[selected.ID] = append(priorityProposals[selected.ID], controlProposal{group: group, current: candidate.channel.Priority, value: currentMaxPriority, passed: passed, impact: impact})
			weightProposals[selected.ID] = append(weightProposals[selected.ID], controlProposal{group: group, current: candidate.channel.Weight, value: allocation.Weights[selected.ID], passed: passed, impact: impact})
		}
		for _, candidate := range candidates {
			if candidate.currentPrimary {
				if _, selected := selectedIDs[candidate.channel.ID]; !selected {
					priorityProposals[candidate.channel.ID] = append(priorityProposals[candidate.channel.ID], controlProposal{group: group, current: candidate.channel.Priority, value: currentMaxPriority - 1, passed: passed, impact: impact})
				}
			}
		}
		if !almostEqual(proposedRatio, currentRatio) {
			action := pendingAction{actionType: "set_group_ratio", risk: 2, scopeType: "group", scopeID: group, reason: "margin_band_control", before: map[string]any{"ratio": currentRatio}, after: map[string]any{"ratio": proposedRatio}, impact: impact, blockedReason: blockReason}
			if proposedRatio > currentRatio {
				action.autoEligible = policy.AutoRaisePrice && passed
				ratioRaises = append(ratioRaises, action)
			} else {
				action.risk = 3
				action.autoEligible = policy.AutoLowerPrice && passed && allowLower
				if !allowLower {
					action.blockedReason = "自动降价需要 1 小时和 24 小时高质量利润同时高于上限"
				}
				ratioLowers = append(ratioLowers, action)
			}
		}

		channelViews := []map[string]any{}
		for _, selected := range selectedRaw {
			candidate := candidateByID[selected.ID]
			channelViews = append(channelViews, map[string]any{"id": selected.ID, "name": candidate.channel.Name, "cost_rate": candidate.costRate, "share": allocation.Shares[selected.ID], "weight": allocation.Weights[selected.ID], "confidence": candidate.confidence})
		}
		groupSummaries = append(groupSummaries, map[string]any{"group": group, "confidence": confidence, "current_margin": *currentMargin, "hour_margin": floatValue(aggregate1.GrossMarginRate), "proposed_margin": normalMargin, "worst_margin": groupWorst, "current_ratio": currentRatio, "proposed_ratio": proposedRatio, "passed": passed, "channels": channelViews})
	}

	routingActions := s.routingActions(policy, channelsByID, priorityProposals, weightProposals)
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
		row := storage.RecommendationAction{Sequence: index + 1, ActionType: action.actionType, Status: status, RiskLevel: action.risk, ScopeType: action.scopeType, ScopeID: action.scopeID, ReasonCode: action.reason, BeforeJSON: beforeJSON, AfterJSON: afterJSON, ImpactJSON: impactJSON, AutoEligible: action.autoEligible, BlockedReason: action.blockedReason}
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
	summary := map[string]any{"groups": groupSummaries, "action_count": len(actions), "executable_count": executable, "blocked_count": blocked, "health_signals_used": false}
	inputDigest := digest(map[string]any{"state": state.Hash, "policy_version": policy.Version, "planner_version": plannerVersion, "facts24": facts24, "facts1": facts1})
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

func (s *Service) candidatesForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact) []candidateInfo {
	factsByChannel := map[int64][]storage.MarginFact{}
	for _, fact := range facts {
		factsByChannel[fact.DownstreamChannelID] = append(factsByChannel[fact.DownstreamChannelID], fact)
	}
	out := []candidateInfo{}
	for _, channel := range channels {
		if channel.Status != 1 || channel.Binding == nil || !contains(channel.Groups, group) || !supportsModels(channel, requiredModels) {
			continue
		}
		costRate, confidence, ok := s.channelCostRate(channel, currentRatio, factsByChannel[channel.ID])
		if !ok || costRate <= 0 {
			continue
		}
		out = append(out, candidateInfo{channel: channel, costRate: costRate, costBase: costRate * currentRatio, confidence: confidence, currentPrimary: channel.Priority == maxPriority})
	}
	return out
}

func (s *Service) channelCostRate(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact) (float64, string, bool) {
	if len(facts) > 0 {
		aggregate := storage.AggregateMargins(facts)
		if aggregate.Cost != nil && aggregate.Revenue > 0 && aggregate.CoverageRate >= 0.5 {
			return *aggregate.Cost / aggregate.Revenue, qualityConfidence(aggregate), true
		}
		if aggregate.ExpectedRevenue > 0 && aggregate.ExpectedCost > 0 {
			return aggregate.ExpectedCost / aggregate.ExpectedRevenue, "medium", true
		}
	}
	binding := channel.Binding
	if binding == nil || binding.UpstreamGroupID == nil && strings.TrimSpace(binding.UpstreamKeyGroup) == "" || currentRatio <= 0 {
		return 0, "low", false
	}
	rates, err := s.rates.ListByChannel(binding.UpstreamChannelID)
	if err != nil {
		return 0, "low", false
	}
	for _, rate := range rates {
		if !storage.RateMatchesBinding(rate, *binding) || rate.Ratio <= 0 {
			continue
		}
		cost := storage.EffectiveUpstreamRatio(*binding, rate.Ratio)
		if upstream, findErr := s.channels.FindByID(binding.UpstreamChannelID); findErr == nil {
			cost = connector.ApplyRechargeMultiplier(cost, upstream.RechargeMultiplier, upstream.RechargeMultiplierMode)
		}
		return cost / currentRatio, "estimated", true
	}
	return 0, "low", false
}

func (s *Service) routingActions(policy storage.StrategyPolicy, channels map[int64]downstream.RemoteChannel, priorities, weights map[int64][]controlProposal) []pendingAction {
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
		id     int64
		name   string
		groups map[string]struct{}
		before map[string]any
		after  map[string]any
		risk   int
		passed bool
		auto   bool
	}
	changes := map[int64]*channelChange{}
	ensureChange := func(id int64, channel downstream.RemoteChannel) *channelChange {
		change := changes[id]
		if change == nil {
			change = &channelChange{id: id, name: channel.Name, groups: map[string]struct{}{}, before: map[string]any{"id": id, "name": channel.Name}, after: map[string]any{"id": id, "name": channel.Name}, risk: 1, passed: true, auto: true}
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
				change.risk = 2
				change.passed = change.passed && passed
				change.auto = change.auto && policy.AutoPriority && passed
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
				change.passed = change.passed && passed
				change.auto = change.auto && policy.AutoWeight && passed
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
		risk, passed, auto := 1, true, true
		for _, id := range channelIDs {
			change := item.changes[id]
			before, after = append(before, change.before), append(after, change.after)
			if change.risk > risk {
				risk = change.risk
			}
			passed, auto = passed && change.passed, auto && change.auto
		}
		blocked := ""
		if !passed {
			blocked = "关联分组的基础压力场景未通过"
		}
		out = append(out, pendingAction{actionType: "set_group_routing", risk: risk, scopeType: "group", scopeID: strings.Join(groups, ", "), reason: "route_cost_optimization", before: map[string]any{"channels": before}, after: map[string]any{"channels": after}, impact: map[string]any{"groups": groups, "channel_count": len(channelIDs)}, autoEligible: auto, blockedReason: blocked})
	}
	return out
}
