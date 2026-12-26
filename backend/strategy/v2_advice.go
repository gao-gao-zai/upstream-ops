package strategy

import (
	"encoding/json"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

// These display-only values are never embedded in plans, events or grants.
// In particular a blocked group has no fallback proposal.
type V2Advice struct {
	Status         string          `json:"status"`
	ObservedAt     time.Time       `json:"observed_at"`
	ValidUntil     time.Time       `json:"valid_until"`
	PolicyVersion  int             `json:"policy_version"`
	DownstreamID   uint            `json:"downstream_id"`
	PlanID         uint            `json:"plan_id"`
	AfterExecution bool            `json:"execution_since_observation,omitempty"`
	Groups         []V2GroupAdvice `json:"groups,omitempty"`
	Omitted        int             `json:"omitted_groups,omitempty"`
}

type V2GroupAdvice struct {
	Group          string      `json:"group"`
	LiveV2         bool        `json:"live_v2,omitempty"`
	Kind           string      `json:"decision_kind"`
	Reason         string      `json:"reason_code,omitempty"`
	Explanation    string      `json:"blocked_reason,omitempty"`
	CurrentRatio   *float64    `json:"current_ratio,omitempty"`
	CurrentMargin  *float64    `json:"current_margin,omitempty"`
	CurrentPrimary []int64     `json:"current_primary,omitempty"`
	ModelCheck     bool        `json:"model_check"`
	Proposal       *V2Proposal `json:"proposal,omitempty"`
}

type V2Proposal struct {
	Channels [2]int64   `json:"channels"`
	Weights  [2]int     `json:"weights"`
	Share    [2]float64 `json:"first_share_range"`
	Ratio    float64    `json:"ratio"`
	Minimum  float64    `json:"minimum_ratio"`
	Margin   float64    `json:"proposed_margin"`
	Worst    float64    `json:"worst_margin"`
	Checked  int        `json:"pairs_checked"`
	Complete bool       `json:"search_complete"`
}

type observedContracts map[int64]float64

func (m observedContracts) record(read contractLookup) contractLookup {
	return func(ch downstream.RemoteChannel) (float64, bool) {
		value, ok := read(ch)
		if m != nil {
			// A quote changing during one evaluation is not a reliable
			// basis for advice. Never alter the price returned to the planner.
			if old, seen := m[ch.ID]; !ok || seen && old != value {
				m[ch.ID] = 0
			} else {
				m[ch.ID] = value
			}
		}
		return value, ok
	}
}

func (m observedContracts) lookup(ch downstream.RemoteChannel) (float64, bool) {
	v := m[ch.ID]
	return v, v > 0 && !math.IsInf(v, 0)
}

type adviceInputs struct {
	policy    storage.StrategyPolicy
	channels  []downstream.RemoteChannel
	ratios    map[string]float64
	facts     []storage.MarginFact
	signals   map[int64]channelHealth
	contracts observedContracts
	native    bool
}

const (
	maxAdviceGroups = 128
	maxAdviceBytes  = 128 << 10
)

func (in adviceInputs) solve(result *V2Advice) {
	channels := evidenceChannelsFor(in.channels, result.DownstreamID, in.native, func(string) bool { return true })
	byID := make(map[int64]downstream.RemoteChannel, len(channels))
	byGroup := map[string][]downstream.RemoteChannel{}
	for _, ch := range channels {
		if _, duplicate := byID[ch.ID]; duplicate || ch.ID <= 0 {
			result.Status = "unavailable"
			return
		}
		byID[ch.ID] = ch
		for _, group := range ch.Groups {
			byGroup[group] = append(byGroup[group], ch)
		}
	}
	// Audit allocations across ALL groups before filtering cost evidence.
	audits := auditCosts(in.facts, byID, result.ObservedAt)
	nonRatio := nonRatioBillingModels(in.facts)
	rows := groupFacts(in.facts)
	modelPolicy := channelModelPolicy{ignoreAll: in.policy.IgnoreChannelModels, exclusions: strategyModelExclusionSets(in.policy.ModelExclusions)}
	result.Status = "ready"
	budget := maxAdviceBytes - 1024
	for i, group := range slices.Sorted(maps.Keys(byGroup)) {
		if i >= maxAdviceGroups {
			break
		}
		if len(group) > 1024 {
			continue
		}
		scope := routeComparison{
			policy: in.policy, now: result.ObservedAt, group: group, channels: byGroup[group],
			facts: rows[group], signals: in.signals, audits: audits,
		}
		row := in.advise(scope, byID, nonRatio, modelPolicy)
		raw, err := json.Marshal(row)
		if err != nil || len(raw)+1 > budget {
			continue
		}
		budget -= len(raw) + 1
		result.Groups = append(result.Groups, row)
	}
	result.Omitted = len(byGroup) - len(result.Groups)
}

func (in adviceInputs) advise(scope routeComparison, byID map[int64]downstream.RemoteChannel, nonRatio map[int64]map[string]bool, models channelModelPolicy) V2GroupAdvice {
	group, p := scope.group, scope.policy
	row := V2GroupAdvice{Group: group, LiveV2: p.GroupPriceControls[group].DecisionV2}
	block := func(code, why string) V2GroupAdvice {
		row.Kind, row.Reason, row.Explanation = "blocked", code, why
		return row
	}
	// The gateway sees all enabled members, including an unbound top
	// route that the legacy optimizer deliberately skips.
	priority := 0
	for _, ch := range scope.channels {
		if ch.Status != 1 {
			continue
		}
		if len(row.CurrentPrimary) == 0 || ch.Priority > priority {
			priority = ch.Priority
			row.CurrentPrimary = row.CurrentPrimary[:0]
		}
		if ch.Priority == priority {
			row.CurrentPrimary = append(row.CurrentPrimary, ch.ID)
		}
	}
	slices.Sort(row.CurrentPrimary)
	ratio, configured := in.ratios[group]
	if !configured {
		return block("missing_group_ratio", "未配置收费倍率，请核对分组名称")
	}
	if ratio < 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		return block("invalid_group_ratio", "收费倍率无效")
	}
	row.CurrentRatio = &ratio
	if ratio == 0 {
		return block("free_group_pricing_disabled", "保留免费分组，不提供调价建议")
	}
	if len(row.CurrentPrimary) == 0 {
		return block("no_enabled_candidate", "分组内没有启用渠道")
	}
	if len(row.CurrentPrimary) > 2 {
		return block("preserve_redundancy", "现有主路超过两条，保留原有冗余")
	}
	for _, id := range row.CurrentPrimary {
		if byID[id].Binding == nil {
			return block("no_primary_contract", "实际主路存在未绑定渠道，无法核对合同价")
		}
	}
	costs := contractLookup(in.contracts.lookup)
	facts := v2CostFacts(scope.facts, byID, scope.now)
	row.CurrentMargin, _ = costs.contractGroupMargin(group, ratio, scope.channels, facts, scope.now)
	if row.CurrentMargin == nil {
		return block("no_primary_contract", "主路缺少稳定、可核对的合同价")
	}
	scope.models = groupDemandModels(group, scope.facts, scope.channels, true, models.ignoreAll)
	row.ModelCheck = !models.ignoreAll && len(scope.models) != 0
	if len(scope.models) > 2048 || len(scope.models)*len(scope.channels) > 32768 {
		return block("capacity_limit", "模型与渠道组合超出本轮建议计算上限")
	}
	for _, f := range scope.facts {
		if f.CalculationVersion == storage.NativeNonRatioCalculation {
			scope.groupBillingUnknown = true
			break
		}
	}
	candidates := costs.candidateResultForGroup(group, ratio, priority, scope.models, scope.channels, facts, scope.signals, models, scope.now)
	if len(candidates.candidates) == 0 {
		return block(candidateBlockedReason(candidates))
	}
	scope.candidates = candidates.candidates
	markNonRatioCandidates(scope.candidates, nonRatio, scope.models)
	target, low, high := storage.StrategyPriceControlBandForGroup(p, group)
	control := storage.EffectiveStrategyPriceControlForGroup(p, group)
	price := shadowPriceInput{
		Current: ratio, Target: target, Tolerance: control.TargetDeadband, Floor: p.HardFloor,
		MaxRaise: p.MaxRaisePct, MaxLower: p.MaxLowerPct, Precision: optimizer.NormalizeRatioPrecision(p.RatioPrecision),
	}
	decision, code, why := scope.decide(price)
	if decision == nil {
		return block(code, why)
	}
	routes, _, byModel := modelAwareRoutes(decision.selected, decision.allocation.Weights, scope.facts, scope.models)
	current := simulator.Evaluate(routes, ratio, p.HardFloor, p.MaxPrimaryShare)[0].Margin
	quote := decision.price(price, routes, byModel, p.MaxPrimaryShare,
		*row.CurrentMargin < low-1e-12 && current != nil && *current < low,
		*row.CurrentMargin > high+1e-12 && current != nil && *current > high)
	if quote.Ratio <= 0 {
		return block(quote.Reason, "重新核算后没有通过全部压力检查的价格档位")
	}
	proposed := quote.Ratio
	breach := ratio < quote.Minimum && !matchesFloorRatio(ratio, quote.Minimum)
	if !breach && (ratioEqualAtPrecision(proposed, ratio, price.Precision) || math.Abs(proposed-ratio)/ratio+1e-12 < control.MinRatioChangePct) {
		proposed = ratio
	}
	results := simulator.Evaluate(routes, proposed, p.HardFloor, p.MaxPrimaryShare)
	results = append(results, decision.scenario(proposed, p.HardFloor))
	_, modelWorst, passed := evaluateModelScenarios(byModel, proposed, p.HardFloor, p.MaxPrimaryShare)
	worst := lowerMargin(simulator.WorstMargin(results), modelWorst)
	if !passed || !scenarioResultsPassed(results) || results[0].Margin == nil || worst == nil {
		return block("scenario_failed", "整体、单模型或单路接管压力检查未通过")
	}
	row.Kind = decision.kind
	if row.Kind == "hold" && proposed != ratio {
		row.Kind = "price"
	}
	row.Proposal = &V2Proposal{
		Channels: decision.choice.Channels, Weights: decision.choice.Weights, Share: decision.choice.Share,
		Ratio: proposed, Minimum: quote.Minimum, Margin: *results[0].Margin, Worst: *worst,
		Checked: decision.checked, Complete: decision.complete,
	}
	return row
}
