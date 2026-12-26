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
	nonRatioBilling  bool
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
	shadow                  shadowGroup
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
	return s.buildPlanWithCosts(s.currentChannelCostBase, policy, state, facts24, facts1, healthSignals, health, trigger, now)
}

func (s *Service) buildPlanWithCosts(costs contractLookup, policy storage.StrategyPolicy, state *downstream.ControlState, facts24, facts1 []storage.MarginFact, healthSignals map[int64]channelHealth, health healthSummary, trigger string, now time.Time) (*storage.RecommendationPlan, []storage.RecommendationAction, []storage.StrategyScenarioResult, error) {
	groups24 := groupFacts(facts24)
	groups1 := groupFacts(facts1)
	nonRatioModels := nonRatioBillingModels(facts24)
	// Configured groups must be priced even before their first request.
	for _, channel := range state.Channels {
		for _, group := range channel.Groups {
			if channel.Status == 1 || policy.GroupPriceControls[group].DecisionV2 {
				if _, exists := groups24[group]; !exists {
					groups24[group] = nil
				}
			}
		}
	}
	evidenceChannels := s.v2EvidenceChannels(policy, state.Channels, health.downstreamID)
	channelsByID := make(map[int64]downstream.RemoteChannel, len(evidenceChannels))
	for _, channel := range evidenceChannels {
		channelsByID[channel.ID] = channel
	}

	audits := auditCosts(facts24, channelsByID, now)
	priorityProposals := map[int64][]controlProposal{}
	weightProposals := map[int64][]controlProposal{}
	routingGroups := map[string]routingGroupTransition{}
	ratioRaises := []pendingAction{}
	ratioLowers := []pendingAction{}
	notices := []pendingAction{}
	scenarioRows := []storage.StrategyScenarioResult{}
	groupSummaries := []map[string]any{}
	shadowGroups := map[string]*shadowGroup{}
	decisions := map[string]*liveDecision{}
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
		v2 := policy.GroupPriceControls[group].DecisionV2
		nonRatioBilling := false
		for _, row := range rows24 {
			if row.CalculationVersion == storage.NativeNonRatioCalculation {
				nonRatioBilling = true
				break
			}
		}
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
			if v2 {
				summary["decision_v2"], summary["decision_kind"] = true, "blocked"
			}
			groupSummaries = append(groupSummaries, summary)
			shadowGroups[group] = skippedShadow(group, reason, state.Channels, healthSignals)
			continue
		}
		costRows := rows24
		if v2 {
			costRows = v2CostFacts(rows24, channelsByID, now)
		}
		contractMargin, contractConfidence := costs.contractGroupMargin(group, currentRatio, evidenceChannels, costRows, now)
		contractPricing := contractMargin != nil
		if v2 && !contractPricing {
			notice, view := blockedV2(group, currentRatio, "no_primary_contract", "当前主路未绑定或合同价缺失")
			notices, groupSummaries = append(notices, notice), append(groupSummaries, view)
			shadowGroups[group] = skippedShadow(group, notice.reason, state.Channels, healthSignals)
			scenarioCoverageComplete = false
			continue
		}
		if contractPricing {
			currentMargin = contractMargin
		} else if aggregate24.Revenue <= 0 {
			shadowGroups[group] = skippedShadow(group, "no_contract_or_sales", state.Channels, healthSignals)
			continue
		}
		if currentMargin == nil {
			shadowGroups[group] = skippedShadow(group, "insufficient_cost_data", state.Channels, healthSignals)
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
		requiredModels := groupDemandModels(group, rows24, state.Channels, contractPricing, channelModels.ignoreAll)
		currentMaxPriority := maxPriorityForGroup(state.Channels, group)
		raiseMargin := preferredAggregateMargin(raiseAggregate)
		lowerWindowMargin := lowerAggregate.GrossMarginRate
		stableMargin := stableAggregate.GrossMarginRate
		raiseEvidence := raiseMargin != nil && *raiseMargin < controlLow
		lowerEvidence := lowerWindowMargin != nil && stableMargin != nil && *lowerWindowMargin > controlHigh && *stableMargin > targetMargin
		if contractPricing {
			raiseEvidence = *currentMargin < controlLow
			lowerEvidence = *currentMargin > controlHigh
			if v2 {
				// Keep equality inside the band even after weighted sums.
				raiseEvidence = *currentMargin < controlLow-1e-12
				lowerEvidence = *currentMargin > controlHigh+1e-12
			}
		}
		pricingRows := costRows
		if !contractPricing && raiseEvidence && len(raiseRows) > 0 {
			pricingRows = raiseRows
		} else if !contractPricing && lowerEvidence && len(lowerRows) > 0 {
			pricingRows = lowerRows
		}
		candidateResult := costs.candidateResultForGroup(group, currentRatio, currentMaxPriority, requiredModels, evidenceChannels, pricingRows, healthSignals, channelModels, now)
		shadowGroups[group] = &candidateResult.shadow
		candidates := candidateResult.candidates
		if len(candidates) == 0 {
			candidateResult.shadow.Preview.Reason = "no_candidate"
			reason, blocked := candidateBlockedReason(candidateResult)
			if v2 {
				notice, view := blockedV2(group, currentRatio, reason, blocked)
				notices, groupSummaries = append(notices, notice), append(groupSummaries, view)
				scenarioCoverageComplete = false
				continue
			}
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
		groupBillingUnknown := nonRatioBilling
		markNonRatioCandidates(candidates, nonRatioModels, requiredModels)
		selectedCandidates := selectCoveringCandidates(candidates, requiredModels, minimumCount, policy.EnforceModelCoverage)
		var decision *liveDecision
		if v2 {
			scope := routeComparison{
				audits: audits, now: now, group: group, channels: evidenceChannels, candidates: candidates,
				selected: selectedCandidates, models: requiredModels, facts: rows24, signals: healthSignals,
				policy: policy, groupBillingUnknown: groupBillingUnknown,
			}
			var code, why string
			decision, code, why = scope.decide(shadowPriceInput{
				Current: currentRatio, Target: targetMargin, Tolerance: priceControl.TargetDeadband, Floor: policy.HardFloor,
				MaxRaise: policy.MaxRaisePct, MaxLower: policy.MaxLowerPct, Precision: optimizer.NormalizeRatioPrecision(policy.RatioPrecision),
			})
			if decision == nil {
				notice, view := blockedV2(group, currentRatio, code, why)
				notices, groupSummaries = append(notices, notice), append(groupSummaries, view)
				candidateResult.shadow.Preview.Reason = code
				scenarioCoverageComplete = false
				continue
			}
			selectedCandidates = decision.selected
		}
		selectedRaw := make([]optimizer.Candidate, 0, len(selectedCandidates))
		candidateByID := map[int64]candidateInfo{}
		for _, candidate := range candidates {
			candidateByID[candidate.channel.ID] = candidate
		}
		for _, candidate := range selectedCandidates {
			selectedRaw = append(selectedRaw, optimizer.Candidate{ID: candidate.channel.ID, CostRate: candidate.costRate, CurrentPrimary: candidate.currentPrimary, HealthRank: candidate.healthRank, ScoreWeight: candidate.healthWeight, MaxShare: candidate.healthMaxShare})
		}
		allocation := optimizer.Allocate(selectedRaw, policy.MaxPrimaryShare)
		if decision != nil {
			allocation = decision.allocation
			for _, candidate := range selectedCandidates {
				candidateByID[candidate.channel.ID] = candidate
			}
		}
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
			nonRatioBilling = nonRatioBilling || candidate.nonRatioBilling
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
		maxRaisePct := raiseLimit(policy, priceControl, emergencyRaise)
		if decision != nil {
			// A V2 plan never borrows the emergency bypass of daily limits.
			emergencyRaise, maxRaisePct = false, policy.MaxRaisePct
		}
		gain := policy.PriceGain
		if emergencyRaise {
			gain = 1
		}
		ratioPrecision := optimizer.NormalizeRatioPrecision(policy.RatioPrecision)
		shadowInput := shadowPriceInput{
			Current: currentRatio, Target: targetMargin, Tolerance: priceControl.TargetDeadband, Floor: policy.HardFloor,
			MaxRaise: maxRaisePct, MaxLower: policy.MaxLowerPct, Precision: ratioPrecision,
		}
		candidateResult.shadow.price(shadowInput, selectedCandidates, routes, routesByModel, policy.MaxPrimaryShare, contractBasis,
			healthAutoEligible && healthSignals != nil && !confidenceBlocksAuto)
		candidateResult.shadow.compareRoutes(shadowInput, routeComparison{
			audits: audits, now: now,
			group: group, channels: state.Channels, candidates: candidates, selected: selectedCandidates,
			models: requiredModels, facts: rows24, signals: healthSignals, policy: policy,
			groupBillingUnknown: groupBillingUnknown, originalBillingUnknown: nonRatioBilling,
		})
		// 价格下界：最坏压力场景下利润率仍不低于硬底线的最低倍率。
		// 这把“售价不得低于成本”从一句可选校验变成候选域自身的边界——
		// 低于该值的候选解在搜索空间里根本不存在。历史上价格曾被压到
		// 上游申报倍率之下（0.12 → 0.11），根因就是缺少这道不变量。
		costFloor := simulator.RatioFloor(routes, policy.HardFloor, policy.MaxPrimaryShare)
		costFloorGrid := ceilToPrecision(costFloor, ratioPrecision)
		costFloorBreach := currentRatio < costFloorGrid && !matchesFloorRatio(currentRatio, costFloorGrid)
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
		if decision != nil {
			quote := decision.price(shadowInput, routes, routesByModel, policy.MaxPrimaryShare,
				raiseEvidence && currentRouteMargin != nil && *currentRouteMargin < controlLow, lowerProposalAllowed)
			if quote.Ratio <= 0 {
				notice, view := blockedV2(group, currentRatio, quote.Reason, "重新核算后没有通过全部压力检查的价格档位")
				notices, groupSummaries = append(notices, notice), append(groupSummaries, view)
				scenarioCoverageComplete = false
				modeledRevenue -= aggregate24.Revenue
				continue
			}
			costFloorGrid = quote.Minimum
			costFloorBreach = currentRatio < costFloorGrid && !matchesFloorRatio(currentRatio, costFloorGrid)
			proposedRatio, rawProposedRatio = quote.Ratio, quote.Ratio
			results = simulator.Evaluate(routes, proposedRatio, policy.HardFloor, policy.MaxPrimaryShare)
		}
		ratioMovePct := 0.0
		if currentRatio > 0 {
			ratioMovePct = math.Abs(proposedRatio-currentRatio) / currentRatio
		}
		// Resolve no-ops before recording scenarios so they always describe
		// the price that will be in effect. A floor repair must survive both
		// ordinary half-tick suppression and the minimum move threshold.
		sameTick := ratioEqualAtPrecision(proposedRatio, currentRatio, ratioPrecision)
		tooSmall := !emergencyRaise && ratioMovePct+1e-12 < priceControl.MinRatioChangePct
		if !costFloorBreach && proposedRatio != currentRatio && (sameTick || tooSmall) {
			proposedRatio = currentRatio
			results = simulator.Evaluate(routes, currentRatio, policy.HardFloor, policy.MaxPrimaryShare)
			ratioMovePct = 0
		}
		ratioChanged := proposedRatio != currentRatio
		if decision != nil {
			if ratioChanged && decision.kind == "hold" {
				decision.kind = "price"
			}
			decisions[group] = decision
			results = append(results, decision.scenario(proposedRatio, policy.HardFloor))
		}
		quantizationBlocked := !ratioChanged && math.Abs(rawProposedRatio-currentRatio) > 1e-9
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
			"ratio_quantization_blocked": quantizationBlocked,
			"weight_error":               allocation.Error, "health_auto_eligible": healthAutoEligible,
			// 成本基准与价格下界的证据链：让“这次定价依据是什么、有多可靠”
			// 可被事后复盘。过去计划只记录摘要哈希，无法回答这个问题。
			"cost_basis":         aggregateCostBasis(selectedCandidates, allocation.Weights),
			"cost_floor_ratio":   costFloorGrid,
			"cost_floor_breach":  costFloorBreach,
			"weighted_cost_base": weightedCostBase,
		}
		if decision != nil {
			decision.annotate(impact)
		}
		impact["pricing_evidence_source"] = "usage"
		if contractBasis {
			impact["pricing_evidence_source"] = "contract"
		}
		if nonRatioBilling {
			impact["pricing_evidence_source"] = "unverified_billing_basis"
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
		if ratioChanged {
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
			if nonRatioBilling {
				assessment.eligible = false
				assessment.reasons = append(assessment.reasons, "存在非按量或计费口径未知的请求，需先核对上游单价")
			}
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
			// The host's single-raise limit applies to automation only. Keep
			// existing evidence, health and scenario blocks independent of it.
			overRaiseLimit := direction == "raise" && !withinRaiseLimit(ratioMovePct, maxRaisePct)
			if overRaiseLimit {
				assessment.reasons = append(assessment.reasons, fmt.Sprintf("涨幅 %.4f%% 超过单次自动涨幅上限 %.4f%%，需要人工确认", ratioMovePct*100, maxRaisePct*100))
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
				raiseGatesPassed := priceControl.AutoRaisePrice && passed && healthAutoEligible && assessment.eligible
				action.autoEligible = raiseGatesPassed && !overRaiseLimit
				if costFloorBreach {
					// 成本底线缺口属于必须修复的状态：即使场景或自动化
					// 门禁因“利润率看起来很高”而拒绝涨价，也要标记为可
					// 人工覆盖，否则缺口无法被恢复（这正是渠道故障时
					// 换不上渠道的死锁成因之一）。
					action.manualOverrideAllowed = true
					if action.blockedReason == "" && !raiseGatesPassed {
						action.blockedReason = fmt.Sprintf("当前价格 %g 低于成本底线 %g，需要涨价修复", currentRatio, costFloorGrid)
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
		groupSummary := map[string]any{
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
			"ratio_quantization_blocked": quantizationBlocked,
			"passed":                     passed, "health_auto_eligible": healthAutoEligible, "channels": channelViews,
		}
		if decision != nil {
			decision.annotate(groupSummary)
		}
		if !ratioChanged && !modelsPassed && scenarioResultsPassed(results) {
			// A passing aggregate is not authority to raise the price for a
			// single model. Keep the actual model failure visible even when
			// there is no linked routing action to carry its block reason.
			groupSummary["blocked"] = true
			groupSummary["reason_code"] = "scenario_failed"
			groupSummary["blocked_reason"] = "当前倍率下有模型未通过压力场景，不能自动调整关联路由"
		}
		groupSummaries = append(groupSummaries, groupSummary)
	}

	routingActions := s.routingActions(policy, channelsByID, priorityProposals, weightProposals, healthSignals, routingGroups)
	for i := range routingActions {
		action := &routingActions[i]
		if len(action.affectedGroups) == 1 {
			if d := decisions[action.affectedGroups[0]]; d != nil {
				d.annotate(action.impact)
				if !action.autoEligible && action.blockedReason == "" {
					action.impact["automation_block_reasons"] = []string{"当前路由动作未获得策略自动授权"}
				}
				if s.control != nil && !s.NativeRoutingReady() && len(action.affectedChannels) > 1 {
					action.autoEligible, action.manualOverrideAllowed = false, false
					action.blockedReason = "当前网关无法原子提交多渠道切换，逐条写入可能短暂越过占比或冗余限制"
				}
			}
		}
		// Global fields on a shared standby can also be changed by a
		// legacy group's proposal. Block the entire connected bundle.
		for _, id := range action.affectedChannels {
			ch := channelsByID[id]
			for _, group := range ch.Groups {
				if len(ch.Groups) > 1 && policy.GroupPriceControls[group].DecisionV2 {
					action.autoEligible, action.manualOverrideAllowed = false, false
					action.blockedReason = "共享渠道变更影响 V2 分组，需联合核对全部关联组"
					action.reason = "shared_channel"
					action.affectedGroups = uniqueSortedStrings(append(action.affectedGroups, ch.Groups...))
				}
			}
		}
	}
	pending := append([]pendingAction{}, ratioRaises...)
	pending = append(pending, routingActions...)
	pending = append(pending, ratioLowers...)
	pending = append(pending, notices...)
	pending = assignPendingExecutionGroups(pending)
	s.applyV2Cooldowns(policy, pending, now)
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
	version := plannerVersion
	if hasV2Groups(policy) {
		version = plannerV2Version
		summary["decision_v2"] = true
		summary["downstream_id"] = health.downstreamID
	}
	inputDigest := digest(map[string]any{"state": state.Hash, "policy_version": policy.Version, "planner_version": version, "facts24": facts24, "facts1": facts1, "health": healthSignals})
	if version == plannerV2Version {
		// The health map uses private fields. Bind the V2 result explicitly
		// so no-action plans cannot hide a later hold or blocked reason.
		inputDigest = digest([]any{inputDigest, health.downstreamID, groupSummaries})
	}
	planDigest := digest(map[string]any{"input": inputDigest, "actions": actions, "scenarios": scenarioRows})
	blockedReason := ""
	if blocked > 0 {
		blockedReason = fmt.Sprintf("%d 个动作被门禁阻止", blocked)
	}
	summaryJSON, marshalErr := jsonString(summary)
	if marshalErr != nil {
		return nil, nil, nil, marshalErr
	}
	summaryJSON = appendShadow(summaryJSON, summary, shadowGroups, routingActions, s.repo.PlanDiagnosticBudget(len(summaryJSON)), audits)
	plan := &storage.RecommendationPlan{PolicyID: policy.ID, Status: status, Trigger: trigger, PlannerVersion: version, ObservationAt: now, ValidUntil: now.Add(30 * time.Minute), BaseStateHash: state.Hash, InputDigest: inputDigest, PlanDigest: planDigest, ExpectedMargin: expectedMargin, WorstMargin: worstMargin, Confidence: planConfidence, SummaryJSON: summaryJSON, BlockedReason: blockedReason}
	return plan, actions, scenarioRows, nil
}

type ratioAutomationAssessment struct {
	eligible                  bool
	reasons                   []string
	dailyDirectionPct         float64
	consecutiveDirectionCount int
	confirmationCount         int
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
	return contractLookup(s.currentChannelCostBase).channelCostBasisAt(channel, currentRatio, facts, now)
}

func (lookup contractLookup) channelCostBasisAt(channel downstream.RemoteChannel, currentRatio float64, facts []storage.MarginFact, now time.Time) (CostBasis, bool) {
	contract, hasContract := lookup(channel)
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

// Record the contracts read by the deployed planner. Advice can then
// regrade independently filtered facts without accessing the database.
type contractLookup func(downstream.RemoteChannel) (float64, bool)

func nonRatioBillingModels(facts24 []storage.MarginFact) map[int64]map[string]bool {
	// A standby may have served the same model only in a different group.
	// No prior traffic is required for a contract quote, but do not ignore
	// an observed unit mismatch on that same channel and model.
	nonRatioModels := map[int64]map[string]bool{}
	for _, row := range facts24 {
		if row.CalculationVersion == storage.NativeNonRatioCalculation {
			id := row.DownstreamChannelID
			if nonRatioModels[id] == nil {
				nonRatioModels[id] = map[string]bool{}
			}
			nonRatioModels[id][strings.TrimSpace(row.ModelName)] = true
		}
	}
	return nonRatioModels
}

func groupDemandModels(group string, rows24 []storage.MarginFact, channels []downstream.RemoteChannel, contractPricing, ignoreAll bool) map[string]struct{} {
	requiredModels := modelsFromFacts(rows24)
	if contractPricing && len(requiredModels) == 0 && !ignoreAll {
		for _, channel := range channels {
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
	return requiredModels
}

func markNonRatioCandidates(candidates []candidateInfo, nonRatioModels map[int64]map[string]bool, requiredModels map[string]struct{}) {
	for i := range candidates {
		c := &candidates[i]
		for model := range nonRatioModels[c.channel.ID] {
			if _, required := requiredModels[model]; required || model == "" || len(requiredModels) == 0 {
				c.nonRatioBilling = true
				break
			}
		}
	}
}
