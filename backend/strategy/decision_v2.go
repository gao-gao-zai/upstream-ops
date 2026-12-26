package strategy

import (
	"fmt"
	"maps"
	"math"
	"time"

	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/simulator"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	v2MinimumSaving       = .01
	v2RecoveryObservation = 5 * time.Minute
)

// This value exists only while building a plan. Shadow output can be
// truncated, stale or absent, so it is never used to construct an action.
type liveDecision struct {
	kind       string
	choice     pairChoice
	selected   []candidateInfo
	allocation optimizer.Allocation
	checked    int
	complete   bool
}

func (s routeComparison) decide(in shadowPriceInput) (*liveDecision, string, string) {
	primary, reason := s.primaries()
	if reason != "" {
		return nil, reason, "V2 只接管本组独用且已绑定的一至两条主路，当前主路范围不符合要求"
	}
	if s.groupBillingUnknown {
		return nil, "unverified_billing_basis", "本组存在非按量或口径未知的计费记录"
	}
	// A failed primary may be absent from candidates. Its ownership must
	// still be verified before lowering its priority or using its baseline.
	for _, ch := range s.channels {
		if _, active := primary[ch.ID]; active && ch.NativeBinding {
			if basis, _ := auditBinding(ch, s.now); basis == "" {
				return nil, "unverified_contract", "当前主路与原生密钥归属或合同不一致，无法核对路由基线"
			}
		}
	}
	if s.policy.MinPrimaryChannels > 2 || s.policy.MaxPrimaryShare <= .5 {
		return nil, "preserve_redundancy", "两条主路无法在两种网关选路方式下同时满足冗余和占比要求"
	}
	incident := false
	keep := map[int64]bool{}
	for id, weight := range primary {
		signal := s.signals[id]
		if !signal.fresh || signal.state != signal.rawState || weight < 0 || weight > 1000000 {
			return nil, "unverified_primary", "主路健康信号过期、待确认、存在豁免或权重无效"
		}
		switch signal.rawState {
		case storage.HealthStateHealthy:
			keep[id] = true
		case storage.HealthStateDegraded, storage.HealthStateOpen:
			incident = true
		default:
			return nil, "unconfirmed_incident", "主路健康状态尚未确认，保留当前路由"
		}
	}

	// A simulation may accept an uncorroborated contract. Execution must
	// additionally satisfy the configured confidence and billing gates.
	pool := make([]candidateInfo, 0, len(s.candidates))
	byID := make(map[int64]candidateInfo)
	waiting := false
	for _, c := range s.candidates {
		id := c.channel.ID
		if !s.fresh(id) || !c.healthAuto {
			continue
		}
		if _, active := primary[id]; !active {
			since := s.signals[id].stateSince
			if since.IsZero() || since.Add(v2RecoveryObservation).After(s.now) {
				waiting = true
				continue
			}
		}
		code, why := s.liveCandidateBlock(c)
		if code != "" {
			if keep[id] {
				return nil, code, why
			}
			continue
		}
		// Keep the stricter of legacy observed amendments and contract
		// prices. Do not let low observed charges authorize a price cut.
		c.costBase = max(c.costBase, c.costBasis.Contract)
		c.costRate = c.costBase / in.Current
		c.modelCostBases = maps.Clone(c.modelCostBases)
		for model, cost := range c.modelCostBases {
			c.modelCostBases[model] = max(cost, c.costBasis.Contract)
		}
		pool = append(pool, c)
		byID[id] = c
	}
	for id := range keep {
		if _, ok := byID[id]; !ok {
			return nil, "unknown_primary_cost", "健康主路缺少可比较的合同或模型成本，无法建立当前基线"
		}
	}
	s.live, s.candidates = true, pool
	var choices []pairChoice
	var baseline *pairChoice
	search := s.searchPairs(in, func(c pairChoice) {
		if incident {
			for id := range keep {
				if id != c.Channels[0] && id != c.Channels[1] {
					return // Never displace a healthy primary during failover.
				}
			}
		} else if c.Added > 1 {
			return
		}
		if c.Added == 0 && c.weightChanges == 0 {
			baseline = &c
		}
		choices = append(choices, c)
	})
	if len(choices) == 0 {
		switch {
		case !search.Complete:
			return nil, "search_incomplete", "双路搜索预算已用完，已检查范围内没有安全方案"
		case search.Reason == "no_safe_tick":
			return nil, "no_safe_tick", "允许涨幅内没有能覆盖最坏接管成本和压力场景的售价"
		case search.Reason == "share_limit":
			return nil, "share_limit", "缓存和数据库选路无法同时满足主路份额上限"
		case waiting:
			return nil, "recovery_observation", "备用尚未连续健康满五分钟，等待恢复观察"
		default:
			return nil, "no_safe_pair", "缺少两条不同账户、独用、健康且成本与模型覆盖可信的可接管路线"
		}
	}

	// Compare the candidate's most expensive gateway path with the
	// incumbent's cheapest. A saving smaller than 1% does not merit churn.
	// A broken share limit or a lower mandatory raise is a safety repair.
	best := baseline
	for i := range choices {
		c := &choices[i]
		if incident {
			if c.better(best, in.Tolerance, true) {
				best = c
			}
			continue
		}
		if baseline != nil && c.Ratio >= baseline.Ratio && c.Normal > baseline.normalLow*(1-v2MinimumSaving)+1e-12 {
			continue
		}
		if best == nil || c.Ratio < best.Ratio || c.Ratio == best.Ratio &&
			(c.Normal < best.Normal-1e-12 || math.Abs(c.Normal-best.Normal) <= 1e-12 && c.better(best, in.Tolerance, true)) {
			best = c
		}
	}
	if best == nil {
		return nil, "no_safe_pair", "没有符合变更门槛的安全方案"
	}
	d := &liveDecision{kind: "hold", choice: *best, checked: search.Checked, complete: search.Complete}
	switch {
	case incident:
		d.kind = "failover"
	case best.Added > 0:
		d.kind = "recovery"
	case best.weightChanges > 0:
		d.kind = "rebalance"
	}
	d.allocation = optimizer.Allocation{Weights: map[int64]int{}, Shares: map[int64]float64{}}
	for i, id := range best.Channels {
		c := byID[id]
		d.selected = append(d.selected, c)
		d.allocation.Weights[id] = best.Weights[i]
		d.allocation.Shares[id] = .5
		if total := best.Weights[0] + best.Weights[1]; total > 0 {
			d.allocation.Shares[id] = float64(best.Weights[i]) / float64(total)
		}
	}
	return d, "", ""
}

func (s routeComparison) liveCandidateBlock(c candidateInfo) (string, string) {
	ch := c.channel
	if c.nonRatioBilling {
		return "unverified_billing_basis", "渠道存在非按量或口径未知的同模型计费记录"
	}
	if a := s.audits[ch.ID]; a != nil && a.Review != "" {
		return "billing_review", "当前密钥账单条数或扣费异常，等待核对"
	}
	if ch.NativeBinding {
		basis, cost := auditBinding(ch, s.now)
		if basis == "" || cost != c.costBasis.Contract {
			return "unverified_contract", "当前原生密钥、分组报价或充值折算缺少唯一有效的合同依据"
		}
	}
	trusted := func(level string) bool {
		return costConfidenceMeets(level, "medium") && costConfidenceMeets(level, s.policy.AutoMinCostConfidence)
	}
	if c.costBasis.Contract <= 0 || !trusted(c.confidence) {
		return "uncertain_cost", "合同成本缺失或未达到自动执行所需的置信度"
	}
	if !s.policy.IgnoreChannelModels {
		for model := range s.models {
			if _, ok := c.supportedModels[model]; !ok || !trusted(c.modelConfidences[model]) {
				return "uncertain_model_cost", "主路未完整覆盖需求模型或模型成本置信度不足"
			}
		}
	}
	return "", ""
}

// Price the chosen allocation from scratch. The original stress tests still
// run, supplemented with the worst gateway and full-takeover envelope.
func (d *liveDecision) price(in shadowPriceInput, routes []simulator.Route, byModel map[string][]simulator.Route, cap float64, raise, lower bool) shadowQuote {
	_, stress, takeover := shadowCosts(routes, byModel, cap)
	in.NormalCost = d.choice.Normal
	in.StressCost = max(d.choice.Worst, stress)
	in.TakeoverCost = takeover
	in.Incident = d.kind == "failover" || !raise && !lower
	if !lower {
		in.MaxLower = 0
	}
	if !raise && d.choice.Ratio <= in.Current {
		in.MaxRaise = 0
	}
	return (&shadowWindow{}).quote(in)
}

func (d *liveDecision) scenario(ratio, floor float64) simulator.Result {
	margin := 1 - d.choice.Worst/ratio
	return simulator.Result{Code: "v2_takeover_and_gateway", Revenue: ratio, Cost: d.choice.Worst, Margin: &margin,
		Passed: margin+1e-12 >= floor, Detail: map[string]any{
			"channels": d.choice.Channels, "first_share_range": d.choice.Share, "normal_cost_upper": d.choice.Normal,
		}}
}

func (d *liveDecision) annotate(view map[string]any) {
	view["decision_v2"], view["decision_kind"] = true, d.kind
	view["first_share_range"], view["normal_cost_upper"] = d.choice.Share, d.choice.Normal
	view["pairs_checked"], view["search_complete"] = d.checked, d.complete
	// Configuration hashes do not cover supplier ownership or contract
	// pricing. Bind both here, without exposing individual key identifiers.
	revision := []any{d.kind, d.choice}
	for _, c := range d.selected {
		b := c.channel.Binding
		revision = append(revision, b.DownstreamID, b.UpstreamChannelID, b.UpstreamKeyID, b.UpstreamKeyGroup,
			c.costBasis.Contract, c.costBase, c.confidence, c.modelCostBases, c.modelConfidences)
		if c.channel.NativeBinding {
			revision = append(revision, c.channel.NativeAssociations[0].AuditBasis())
		}
	}
	view["decision_revision"] = digest(revision)
}

func blockedV2(group string, ratio float64, code, reason string) (pendingAction, map[string]any) {
	reason = fmt.Sprintf("分组 %s 的 V2 决策已暂停，%s", group, reason)
	view := map[string]any{"group": group, "decision_v2": true, "decision_kind": "blocked", "reason_code": code,
		"blocked": true, "blocked_reason": reason, "current_ratio": ratio, "proposed_ratio": ratio}
	return pendingAction{actionType: "notify_only", scopeType: "group", scopeID: group, affectedGroups: []string{group},
		reason: code, blockedReason: reason, impact: maps.Clone(view)}, view
}
