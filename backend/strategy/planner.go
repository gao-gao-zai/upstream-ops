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
	costBasis        CostBasis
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
	// Configured groups must be priced even before their first request.
	for _, channel := range state.Channels {
		if channel.Status == 1 {
			for _, group := range channel.Groups {
				if _, exists := groups24[group]; !exists {
					groups24[group] = nil
				}
			}
		}
	}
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
		// Retired groups have no current routing state to diagnose or change.
		if !hasCurrentChannelForGroup(state.Channels, group) {
			continue
		}
		totalRevenue += aggregate24.Revenue
		currentRatio, configured := state.GroupRatios[group]
		if !configured || currentRatio <= 0 || math.IsNaN(currentRatio) || math.IsInf(currentRatio, 0) {
			// Channel membership is not a pricing configuration. Never invent a
			// ratio of 1 for missing groups or convert an explicitly free group
			// into a paid group through an ordinary strategy recommendation.
			reason := "missing_group_ratio"
			blocked := fmt.Sprintf("渠道分组 %q 未配置收费倍率，请先核对分组名称（区分大小写）并重新评估", group)
			if configured {
				reason = "invalid_group_ratio"
				blocked = fmt.Sprintf("分组 %q 的收费倍率无效，不参与自动定价，请核对收费配置后重新评估", group)
				if currentRatio == 0 {
					reason = "free_group_pricing_disabled"
					blocked = fmt.Sprintf("分组 %q 为零倍率分组，保留免费配置，不参与自动调价", group)
				}
			}
			// Keep this membership visible in the diagnostic summary, outside
			// executable bundles and the confidence/scenario gates for priced
			// groups. A stale name must not turn a valid plan into an approval.
			summary := map[string]any{
				"group": group, "confidence": "low", "current_margin": nil,
				"target_margin": targetMargin, "band_low": bandLow, "band_high": bandHigh,
				"revenue": aggregate24.Revenue, "group_ratio_configured": configured,
				"blocked": true, "blocked_reason": blocked, "reason_code": reason,
			}
			if configured && currentRatio == 0 {
				summary["current_ratio"], summary["proposed_ratio"] = 0.0, 0.0
			}
			groupSummaries = append(groupSummaries, summary)
			continue
		}
		contractMargin, contractConfidence := s.contractGroupMargin(group, currentRatio, state.Channels, rows24, now)
		contractPricing := contractMargin != nil
		if contractPricing {
			currentMargin = contractMargin
		} else if aggregate24.Revenue <= 0 {
			continue
		}
		if currentMargin == nil {
			planConfidence = "low"
			scenarioCoverageComplete = false
			blocked := "实际成本与预期成本数据均不完整，无法评估分组定价"
			impact := map[string]any{"revenue": aggregate24.Revenue, "coverage_rate": aggregate24.CoverageRate, "quality": aggregate24.Quality}
			notices = append(notices, pendingAction{actionType: "notify_only", scopeType: "group", scopeID: group, affectedGroups: []string{group}, reason: "insufficient_cost_data", blockedReason: blocked, impact: impact})
			groupSummaries = append(groupSummaries, map[string]any{
				"group": group, "confidence": "low", "current_margin": nil,
				"target_margin": targetMargin, "band_low": bandLow, "band_high": bandHigh,
				"current_ratio": currentRatio, "proposed_ratio": currentRatio,
				"hour_margin": nil, "proposed_margin": nil, "worst_margin": nil,
				"ratio_precision": optimizer.NormalizeRatioPrecision(policy.RatioPrecision),
				"revenue":         aggregate24.Revenue,
				"coverage_rate":   aggregate24.CoverageRate, "quality": aggregate24.Quality,
				"blocked": true, "blocked_reason": blocked, "reason_code": "insufficient_cost_data",
			})
			continue
		}
		confidence := qualityConfidence(aggregate24)
		if contractPricing {
			confidence = contractConfidence
		}
		if confidence == "low" {
			planConfidence = "low"
		} else if confidence == "medium" && planConfidence == "high" {
			planConfidence = "medium"
		}
		// 置信度必须是真正的闸门，而不是只写进计划 JSON 的装饰字段。
		// 历史上 planConfidence 只被计算与存储、从未被任何决策读取：
		// 一个自评 confidence=low 的计划照样执行了 35% 的自动降价。
		// 这里按分组粒度阻断价格类动作的自动执行（人工仍可确认）。
		confidenceBlocksAuto := confidence == "low"
		requiredModels := modelsFromFacts(rows24)
		if contractPricing && len(requiredModels) == 0 && !channelModels.ignoreAll {
			for _, channel := range state.Channels {
				if channel.Status != 1 || !contains(channel.Groups, group) {
					continue
				}
				for _, model := range strings.Split(channel.Models, ",") {
					if model = strings.TrimSpace(model); model != "" {
						requiredModels[model] = struct{}{}
					}
				}
			}
		}
		currentMaxPriority := maxPriorityForGroup(state.Channels, group)
		raiseMargin := preferredAggregateMargin(raiseAggregate)
		lowerWindowMargin := lowerAggregate.GrossMarginRate
		stableMargin := stableAggregate.GrossMarginRate
		raiseEvidence := raiseMargin != nil && *raiseMargin < controlLow
		lowerEvidence := lowerWindowMargin != nil && stableMargin != nil && *lowerWindowMargin > controlHigh && *stableMargin > targetMargin
		if contractPricing {
			raiseEvidence = *currentMargin < controlLow
			lowerEvidence = *currentMargin > controlHigh
		}
		pricingRows := rows24
		if !contractPricing && raiseEvidence && len(raiseRows) > 0 {
			pricingRows = raiseRows
		} else if !contractPricing && lowerEvidence && len(lowerRows) > 0 {
			pricingRows = lowerRows
		}
		candidateResult := s.candidateResultForGroup(group, currentRatio, currentMaxPriority, requiredModels, state.Channels, pricingRows, healthSignals, channelModels, now)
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
		contractBasis := contractPricing
		contractAuto := contractPricing
		for _, candidate := range selectedCandidates {
			contractBasis = contractBasis && candidate.costBasis.Contract > 0
			contractAuto = contractAuto && candidate.costBasis.Contract > 0 && costConfidenceMeets(candidate.confidence, policy.AutoMinCostConfidence)
		}
		pricingMargin := targetMargin
		if raiseEvidence && currentRouteMargin != nil && *currentRouteMargin < controlLow {
			pricingMargin = *currentRouteMargin
		} else if lowerEvidence && currentRouteMargin != nil && *currentRouteMargin > controlHigh {
			pricingMargin = *currentRouteMargin
		}
		// 降价有两个必须分开的问题：是否“提出”降价，以及是否“自动执行”。
		//
		// 提出降价的依据是利润率证据（利润高于调价上边界）；自动执行则
		// 额外要求证据足够稳健。历史上这两者被一个 allowLower 合并，
		// 而它的稳健性判定只到“覆盖率/质量枚举”这一层，于是 2 行、同一
		// 小时、偏差系数与同日其余分桶相差 250 倍的样本也能自动执行 35%
		// 的降价。拆开之后：薄证据仍然会产生待人工确认的建议，但绝不
		// 自动改线上价格。
		//
		// 证据充分性必须用一个**固定的历史horizon**来衡量，而不是
		// LowerStableWindowMinutes。
		//
		// 原因是实盘配置：线上每个分组的 lower_stable_window_minutes 都是
		// 120 分钟（GrokHeavy / Grok画图2K / [自建]国模 / 国模2 全部如此），
		// 120 分钟窗口最多只含 1–2 个小时分桶，永远凑不满 6 小时的跨度要求。
		// 早先版本用稳定窗口衡量，等于把自动降价在线上静默关闭——那不是
		// 更安全，而是一个更隐蔽的 bug。
		//
		// 改用 24 小时窗口（aggregate24）：它是本实例既有的标准分析口径
		// （planConfidence 与 currentMargin 都用它），且不受分组级调价窗口
		// 覆盖的影响。语义也更准确——“这次降价是否可信”问的是历史有多
		// 厚，而不是“触发阈值有多久”。
		// 上述观测门禁仅用于依赖流水推导的成本。可独立核算的合同倍率
		// 不需要流水佐证；观测只按成本修正规则校准它，其他自动化保护保留。
		lowerProposalAllowed := lowerEvidence && currentRouteMargin != nil && *currentRouteMargin > controlHigh
		lowerAutoAllowed := lowerProposalAllowed && (contractAuto || lowerEvidenceSufficient(aggregate24))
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
		// 价格下界：最坏压力场景下利润率仍不低于硬底线的最低倍率。
		// 这把“售价不得低于成本”从一句可选校验变成候选域自身的边界——
		// 低于该值的候选解在搜索空间里根本不存在。历史上价格曾被压到
		// 上游申报倍率之下（0.12 → 0.11），根因就是缺少这道不变量。
		costFloor := simulator.RatioFloor(routes, policy.HardFloor, policy.MaxPrimaryShare)
		costFloorGrid := ceilToPrecision(costFloor, ratioPrecision)
		costFloorBreach := costFloorGrid > 0 && currentRatio+1e-9 < costFloorGrid
		rawProposedRatio := optimizer.ProposeRatioRaw(optimizer.PriceInput{
			CurrentRatio: currentRatio, CurrentMargin: pricingMargin, WeightedCost: weightedCostBase,
			TargetMargin: targetMargin, BandLow: controlLow, BandHigh: controlHigh,
			Gain: gain, MaxRaisePct: maxRaisePct, MaxLowerPct: policy.MaxLowerPct, AllowLower: lowerProposalAllowed,
		})
		minimumRatio := currentRatio * (1 - policy.MaxLowerPct)
		if costFloorGrid > minimumRatio {
			minimumRatio = costFloorGrid
		}
		maximumRatio := currentRatio * (1 + maxRaisePct)
		if costFloorGrid > maximumRatio {
			// 当前价格已低于成本底线时，把价格拉回底线优先于涨幅限额：
			// 否则不变量无法被恢复，缺口会一直存在。
			maximumRatio = costFloorGrid
		}
		proposedRatio, results := selectModelSafeRatioCandidate(rawProposedRatio, currentRatio, minimumRatio, maximumRatio, ratioPrecision, routes, routesByModel, policy.HardFloor, policy.MaxPrimaryShare, targetMargin)
		if costFloorBreach {
			// 强制涨价到成本底线。这是算术结论，不依赖利润率证据——恰恰
			// 因为成本基准偏低，利润率看起来仍然很高（这正是它此前挡住
			// 必要涨价、把渠道切换锁死的原因）。
			proposedRatio, results = costFloorRaise(routes, routesByModel, costFloorGrid, ratioPrecision, policy.HardFloor, policy.MaxPrimaryShare)
		}
		ratioMovePct := 0.0
		if currentRatio > 0 {
			ratioMovePct = math.Abs(proposedRatio-currentRatio) / currentRatio
		}
		if !emergencyRaise && !costFloorBreach && ratioMovePct+1e-12 < priceControl.MinRatioChangePct {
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
			// 成本基准与价格下界的证据链：让“这次定价依据是什么、有多可靠”
			// 可被事后复盘。过去计划只记录摘要哈希，无法回答这个问题。
			"cost_basis":         aggregateCostBasis(selectedCandidates, allocation.Weights),
			"cost_floor_ratio":   costFloorGrid,
			"cost_floor_breach":  costFloorBreach,
			"weighted_cost_base": weightedCostBase,
		}
		impact["pricing_evidence_source"] = "usage"
		if contractBasis {
			impact["pricing_evidence_source"] = "contract"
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
			assessmentControl := priceControl
			if contractAuto {
				assessmentControl = contractPricingControl(assessmentControl)
			}
			if costFloorBreach && direction == "raise" {
				assessmentControl = costFloorRepairControl(priceControl)
			}
			assessment := s.assessRatioAutomation(group, direction, currentRatio, proposedRatio, evidence, assessmentControl, emergencyRaise, now)
			if direction == "raise" && !priceControl.AutoRaisePrice {
				assessment.reasons = append(assessment.reasons, "该分组未启用自动涨价")
				assessment.eligible = false
			}
			if direction == "lower" && !priceControl.AutoLowerPrice {
				assessment.reasons = append(assessment.reasons, "该分组未启用自动降价")
				assessment.eligible = false
			}
			if confidenceBlocksAuto && !(costFloorBreach && direction == "raise") {
				// 数据置信度不足时不自动改价。成本底线修复除外：那是算术
				// 结论，且不修会让价格持续低于成本。
				assessment.reasons = append(assessment.reasons, fmt.Sprintf("分组 %s 的数据置信度为 low，价格自动调整需要人工确认", group))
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
			if costFloorBreach && direction == "raise" {
				// 价格低于成本底线时的涨价是算术结论，不是利润率证据的
				// 推论。给它独立的 reason_code，让审计能区分“为了更赚钱
				// 而涨价”和“为了不低于成本而涨价”。
				reason = "cost_floor_breach"
			}
			risk := 2
			if emergencyRaise {
				risk = 4
			}
			if costFloorBreach && direction == "raise" && risk < 3 {
				risk = 3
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
				if costFloorBreach {
					// 成本底线缺口属于必须修复的状态：即使场景或自动化
					// 门禁因“利润率看起来很高”而拒绝涨价，也要标记为可
					// 人工覆盖，否则缺口无法被恢复（这正是渠道故障时
					// 换不上渠道的死锁成因之一）。
					action.manualOverrideAllowed = true
					if action.blockedReason == "" && !action.autoEligible {
						action.blockedReason = fmt.Sprintf("当前价格 %.4f 低于成本底线 %.4f，需要涨价修复", currentRatio, costFloorGrid)
					}
				}
				ratioRaises = append(ratioRaises, action)
			} else {
				action.risk = 3
				action.autoEligible = priceControl.AutoLowerPrice && passed && lowerAutoAllowed && healthAutoEligible && assessment.eligible
				switch {
				case !lowerProposalAllowed:
					// 连方向性证据都没有（利润并未高于调价上边界）：不提出
					// 降价，也不允许人工绕过。
					action.blockedReason = fmt.Sprintf("自动降价需要 %d 分钟利润高于调价上边界、%d 分钟利润高于中心目标，且当前路由利润高于调价上边界", priceControl.LowerWindowMinutes, priceControl.LowerStableWindowMinutes)
					action.manualOverrideAllowed = false
				case !lowerAutoAllowed:
					// 方向成立但证据薄弱：保留建议，交人工确认，绝不自动
					// 执行。这既避免薄证据自动压价，又不会把人工也封死。
					action.blockedReason = fmt.Sprintf("降价证据不足（24 小时窗口样本 %d 条/跨度 %d 小时/稳定性 %.3f），需要人工确认", aggregate24.Samples, aggregate24.Buckets, finiteOrZero(aggregate24.Dispersion))
					action.manualOverrideAllowed = true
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
			"pricing_evidence_source": impact["pricing_evidence_source"],
			"group":                   group, "confidence": confidence, "current_margin": *currentMargin, "hour_margin": floatValue(aggregate1.GrossMarginRate),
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

// costFloorRepairControl 把“证据类门禁”从成本底线修复路径上摘掉。
//
// 成本底线缺口是用**合同成本基准**（binding.UpstreamRatio）算出来的算术
// 结论，不依赖利润率样本；而 min_revenue / *_min_coverage 衡量的是“这批
// 观测值够不够可信”，属于证据类门禁。把证据门禁套在算术结论上会产生一个
// 自相矛盾的结果：
//
//	价格低于成本 → 必须涨价修复 → 但涨价窗口收入太少 → 证据门禁拒绝涨价
//	→ 价格永远停在成本之下。
//
// 实盘正是这个形状：Pro 组 30 分钟涨价窗口收入 0.786，而按新默认
// min_revenue=1.0 会被直接拒绝——修一个由合同成本推出的缺口，却被
// “这半小时流水不够”挡住。这与置信度门禁必须给成本底线开豁免
// （见下方 confidenceBlocksAuto 分支）是同一个道理。
//
// 注意只放开收入与覆盖率，不放开冷却、单日累计幅度、连续次数与反向
// 锁定：那些衡量的是“现在动价安不安全”，对算术修复同样有效。
func costFloorRepairControl(control storage.EffectiveStrategyPriceControl) storage.EffectiveStrategyPriceControl {
	control.MinRevenue = 0
	control.RaiseMinCoverage = 0
	return control
}

// Contract pricing does not require sales or usage coverage. Execution history,
// confirmation counts, cooldowns and daily limits still apply unchanged.
func contractPricingControl(control storage.EffectiveStrategyPriceControl) storage.EffectiveStrategyPriceControl {
	control.MinRevenue = 0
	control.RaiseMinCoverage = 0
	control.LowerMinCoverage = 0
	return control
}

// Require a known contract for every current primary, including unbound
// channels. Omitting an expensive or unknown primary would overstate margin.
func (s *Service) contractGroupMargin(group string, ratio float64, channels []downstream.RemoteChannel, facts []storage.MarginFact, now time.Time) (*float64, string) {
	primary, found := 0, false
	for _, channel := range channels {
		if channel.Status == 1 && contains(channel.Groups, group) && (!found || channel.Priority > primary) {
			primary, found = channel.Priority, true
		}
	}
	total, cost := 0.0, 0.0
	confidence := "high"
	for _, channel := range channels {
		if channel.Status != 1 || !contains(channel.Groups, group) || channel.Priority != primary {
			continue
		}
		rows := []storage.MarginFact{}
		for _, fact := range facts {
			if fact.DownstreamChannelID == channel.ID {
				rows = append(rows, fact)
			}
		}
		basis, ok := s.channelCostBasisAt(channel, ratio, rows, now)
		if !ok || basis.Contract <= 0 || basis.Value <= 0 || math.IsNaN(basis.Value) || math.IsInf(basis.Value, 0) {
			return nil, "low"
		}
		if confidenceRank(basis.Confidence) < confidenceRank(confidence) {
			confidence = basis.Confidence
		}
		weight := float64(channel.Weight) + 10
		if weight <= 0 || math.IsInf(weight, 0) {
			return nil, "low"
		}
		total += weight
		cost += weight * basis.Value
	}
	if total <= 0 || ratio <= 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
		return nil, "low"
	}
	margin := 1 - cost/total/ratio
	if math.IsNaN(margin) || math.IsInf(margin, 0) {
		return nil, "low"
	}
	return &margin, confidence
}

func (s *Service) assessRatioAutomation(group, direction string, currentRatio, proposedRatio float64, evidence storage.MarginAggregate, control storage.EffectiveStrategyPriceControl, emergency bool, now time.Time) ratioAutomationAssessment {
	result := ratioAutomationAssessment{eligible: true, confirmationCount: 1}
	// min_revenue 只约束**降价**方向。
	//
	// 降价是永久且全体用户可见的，薄证据造成的降价不会自动收回，因此需要
	// “这个窗口到底有多少真实流水”这道门槛。涨价方向则不同：它同时受冷却、
	// 单日累计幅度、连续次数、最大涨幅与成本底线不变量的多重约束，判错还会
	// 在下一轮被自动纠正——用收入去卡它，收益远小于代价。
	//
	// 代价是实测出来的：收入是一个**分组尺度**量，不是**证据强度**量，同一道
	// 阈值无法同时服务两个方向。Pro 组正常小时流水约 0.36、GrokHeavy 约 0.84，
	// 而 12169 那次事故的降价证据流水是 0.64——能挡住事故的阈值（≥1.0）必然
	// 把这两个分组的正常涨价一起冻死，而它们恰恰是当前低于目标利润率、最需要
	// 涨价的分组。这正是“证据门禁反向冻结安全方向”的同一个 bug 类，与
	// costFloorRepairControl 针对成本底线修复开豁免是同一个道理。
	//
	// 降价侧的严格性由方向正确的、与尺度无关的门禁承担：
	// lower_min_coverage、lower_confirmations、lowerEvidenceSufficient
	// （样本数 / 小时跨度 / 成本加权离散度）。
	if direction == "lower" && evidence.Revenue+1e-9 < control.MinRevenue {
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
	streakRatio := currentRatio
	streakAt := now
	streakReset := time.Duration(control.ConsecutiveResetMinutes) * time.Minute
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
				before, _ := numberFloat(decodeMap(item.BeforeJSON)["ratio"])
				after, _ := numberFloat(decodeMap(item.AfterJSON)["ratio"])
				// Direct/manual price changes are absent from the Ops action log.
				// Compare the intervening price movement in chronological order:
				// historical after -> newer before (or the current live ratio).
				// Only a real reversal ends this streak; an unrecorded move in
				// the same direction must not erase its existing safety count.
				tolerance := 1e-12 * max(1, math.Abs(streakRatio), math.Abs(after))
				reversed := (direction == "lower" && streakRatio-after > tolerance) ||
					(direction == "raise" && after-streakRatio > tolerance)
				// A quiet period ends the streak: once the newer reference point
				// (now, then each newer same-direction action) is at least the
				// configured reset time after this action, older moves no longer
				// count. Cooldowns, daily budgets and locks still use full history.
				expired := streakReset > 0 && streakAt.Sub(*item.ExecutedAt) >= streakReset
				if expired {
					streakOpen = false
				} else if reversed && streakRatio > 0 && after > 0 &&
					!math.IsNaN(streakRatio) && !math.IsInf(streakRatio, 0) && !math.IsInf(after, 0) {
					streakOpen = false
				} else {
					result.consecutiveDirectionCount++
					streakRatio = before
					streakAt = *item.ExecutedAt
				}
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
		// 目标可达时选“利润率最接近 target”的候选；目标不可达时必须改用
		// “离当前位置最近的一步”。
		//
		// 这一步是必需的：当所有候选都落在 target 的同一侧（例如成本被
		// 低估、任何价格都远高于目标利润率），“最接近目标”等价于“取最低
		// 价”，于是每一轮都会挑被允许的最深一刀，形成自动压价棘轮。
		// 正确的保守行为是：目标不可达就不要朝边界猛冲。
		type scored struct {
			ratio    float64
			results  []simulator.Result
			distance float64
		}
		achievable := false
		pool := make([]scored, 0, len(candidates)+1)
		collect := func(candidate float64) {
			results, passed := evaluate(candidate)
			if !passed || len(results) == 0 || results[0].Margin == nil {
				return
			}
			margin := *results[0].Margin
			distance := math.Abs(margin - targetMargins[0])
			// 候选跨越 target 时（一侧低于、一侧高于）说明目标可达。
			if margin <= targetMargins[0]+1e-12 {
				achievable = true
			}
			pool = append(pool, scored{ratio: candidate, results: results, distance: distance})
		}
		if ratioEqualAtPrecision(raw, current, precision) {
			collect(current)
		}
		for _, candidate := range candidates {
			collect(candidate)
		}
		// 只有当至少一个候选达到或低于 target 时，目标才算可达；否则
		// 说明成本被低估、利润率整体偏高，此时按最小步移动。
		if len(pool) > 0 {
			best := pool[0]
			for _, item := range pool[1:] {
				if achievable {
					moveDistance := math.Abs(item.ratio - raw)
					bestMove := math.Abs(best.ratio - raw)
					if item.distance < best.distance-1e-12 ||
						(math.Abs(item.distance-best.distance) <= 1e-12 && moveDistance < bestMove-1e-12) {
						best = item
					}
					continue
				}
				// 目标不可达：取离 current 最近的一步，绝不允许贴边界。
				if math.Abs(item.ratio-current) < math.Abs(best.ratio-current)-1e-12 {
					best = item
				}
			}
			return best.ratio, best.results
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

// ceilToPrecision 把下界向上取整到可表示的倍率精度。必须向上取整：
// 向下取整会让价格落在成本底线之下，正是要避免的方向。
func ceilToPrecision(value float64, precision int) float64 {
	if value <= 0 {
		return 0
	}
	precision = optimizer.NormalizeRatioPrecision(precision)
	scale := math.Pow10(precision)
	return math.Ceil(value*scale-1e-9) / scale
}

// costFloorRaise 在“当前价格低于成本底线”时，求把价格拉回底线的最小
// 可表示值，并同时满足模型级场景门禁。
//
// 优先取差值最小（即涨价最保守）的候选；只有在底层场景允许时才会采用
// 更高的价格。这样既恢复了不变量，又不会借机过度涨价。
func costFloorRaise(routes []simulator.Route, routesByModel map[string][]simulator.Route, floorRatio float64, precision int, hardFloor, maxPrimaryShare float64) (float64, []simulator.Result) {
	scale := math.Pow10(optimizer.NormalizeRatioPrecision(precision))
	passes := func(ratio float64) ([]simulator.Result, bool) {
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
	}
	// 从底线起向上逐格搜索，找到第一个通过全部场景的价格。网格有界，
	// 因此不会无限扩张。
	start := int64(math.Ceil(floorRatio*scale - 1e-9))
	for step := int64(0); step <= 64; step++ {
		candidate := float64(start+step) / scale
		if results, ok := passes(candidate); ok {
			return candidate, results
		}
	}
	// 所有邻近网格都无法通过场景门禁时，仍然返回底线价格：此时保持
	// 低于成本是更坏的选择，并交由上层门禁标记为需人工确认。
	results := simulator.Evaluate(routes, float64(start)/scale, hardFloor, maxPrimaryShare)
	return float64(start) / scale, results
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

func (s *Service) candidatesForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy, now time.Time) ([]candidateInfo, int) {
	result := s.candidateResultForGroup(group, currentRatio, maxPriority, requiredModels, channels, facts, healthSignals, models, now)
	return result.candidates, result.healthExcluded
}

func (s *Service) candidateResultForGroup(group string, currentRatio float64, maxPriority int, requiredModels map[string]struct{}, channels []downstream.RemoteChannel, facts []storage.MarginFact, healthSignals map[int64]channelHealth, models channelModelPolicy, now time.Time) groupCandidateResult {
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
		costBasis, basisOK := s.channelCostBasisAt(channel, currentRatio, factsByChannel[channel.ID], now)
		if !basisOK || costBasis.Value <= 0 {
			continue
		}
		costRate := costBasis.Value / currentRatio
		confidence := costBasis.Confidence
		result.costedChannels++
		modelCostBases := map[string]float64{}
		modelConfidences := map[string]string{}
		for model := range supportedModels {
			modelBasis, modelOK := s.channelCostBasisAt(channel, currentRatio, factsByChannelModel[channel.ID][model], now)
			if !modelOK || modelBasis.Value <= 0 {
				modelCostBases[model] = costBasis.Value
				modelConfidences[model] = confidence
				continue
			}
			modelCostBases[model] = modelBasis.Value
			modelConfidences[model] = modelBasis.Confidence
		}
		signal := channelHealthSignal(healthSignals, channel.ID)
		candidate := candidateInfo{
			channel: channel, costRate: costRate, costBase: costBasis.Value, costBasis: costBasis,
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

// channelCostRate 返回渠道的成本率（下游倍率口径）及其置信度。
//
// 成本基准的来源优先级：
//  1. 上游申报倍率（合同成本）—— 定价基准。
//  2. 观测修正 —— 只有在样本量、时间跨度、收入、效应量与离散度全部
//     达标时才被接受，且单次幅度受限、带有效期。
//  3. 纯观测推断 —— 仅在完全没有合同成本时使用，共用同一套门禁。
//
// 返回值 costRate 是“成本 / 当前倍率”，因此 costBase = costRate × ratio。
func (s *Service) channelCostRate(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact) (float64, string, bool) {
	return s.channelCostRateAt(channel, currentRatio, facts, time.Now())
}

func (s *Service) channelCostRateAt(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact, now time.Time) (float64, string, bool) {
	basis, ok := s.channelCostBasisAt(channel, currentRatio, facts, now)
	if !ok || basis.Value <= 0 || currentRatio <= 0 {
		return 0, "low", false
	}
	return basis.Value / currentRatio, basis.Confidence, true
}

// channelCostBasisAt 计算渠道的定价成本基准。这是定价链路的唯一入口，
// 取代了过去 `currentCostBase * variance` 的裸乘法。
func (s *Service) channelCostBasisAt(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact, now time.Time) (CostBasis, bool) {
	contract, hasContract := s.currentChannelCostBase(channel)
	if hasContract && contract > 0 {
		// 有合同成本时，观测只能申请一次受门禁约束的修正。
		//
		// 只有修正路径额外要求分桶已结算且结束满 costBasisSettleLag：最近
		// 的分桶可能只回传了一部分上游用量，把“尚未到账”误读成“成本很
		// 低”。置信度评级仍基于全部分桶——它不改变成本数字，只影响门禁
		// 松紧，且改动会让大量既有判定语义漂移。
		//
		// 合同基准本身不依赖观测，因此没有合格分桶时依然可定价。
		contractBasis := contractCostBasis(contract)
		contractBasis.Confidence = gradeContractBasis(facts)
		aged := settledFactRows(facts, now)
		if amended, ok := deriveCostBasisAmendment(contract, aged, now); ok {
			return amended, true
		}
		return contractBasis, true
	}
	// 无合同成本：观测是唯一信号，沿用原有的覆盖率门禁。
	if observed, ok := deriveObservedCostBase(facts, currentRatio, now); ok {
		return observed, true
	}
	return CostBasis{}, false
}

func (s *Service) currentChannelCostBase(channel downstream.RemoteChannel) (float64, bool) {
	binding := channel.Binding
	if binding == nil || binding.UpstreamGroupID == nil && strings.TrimSpace(binding.UpstreamKeyGroup) == "" {
		return 0, false
	}
	if ratio := storage.EffectiveUpstreamRatio(*binding, binding.UpstreamRatio); ratio > 0 && !math.IsNaN(ratio) && !math.IsInf(ratio, 0) {
		if s.channels != nil {
			if upstream, err := s.channels.FindByID(binding.UpstreamChannelID); err == nil {
				ratio = connector.ApplyRechargeMultiplier(ratio, upstream.RechargeMultiplier, upstream.RechargeMultiplierMode)
			}
		}
		return ratio, ratio > 0 && !math.IsNaN(ratio) && !math.IsInf(ratio, 0)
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
		return cost, cost > 0 && !math.IsNaN(cost) && !math.IsInf(cost, 0)
	}
	return 0, false
}

// observedCostVariance 已由 cost_basis.go 的 deriveCostBasisAmendment 取代。
// 旧实现只跳过 ExpectedCost <= 0 的行，对样本量、时间跨度、收入与稳定性
// 没有任何要求，因此一个 2 行 / 1 小时、且偏差系数在同一天内摆动 250 倍
// 的样本可以直接驱动一次自动降价。新的门禁见 cost_basis.go。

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
