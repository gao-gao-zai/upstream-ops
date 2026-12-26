package strategy

import (
	"math"
	"sort"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// CostBasis 是定价所使用的成本基准及其证据链。
//
// 设计原则：把三个性质完全不同的经济量分开。
//
//  1. 合同成本（contract）—— 上游申报的倍率，稳定、可验证、供应商声明。
//  2. 已实现单位成本（observed）—— Σcost/Σexpected，噪声大、随流量结构漂移。
//  3. 下一单位边际成本 —— 取决于未来流量结构，无法直接观测。
//
// 过去这三者被合并成一个 float64（contract × variance），等于用 (2) 去
// 逼近 (3)，再直接拿去改线上价格。后果是：观测到一次便宜就把价格永久
// 降下去，而便宜本身往往是暂时的流量结构产物。
//
// 现在的规则是：**以合同成本为定价基准**，观测只能“申请”一次有门槛、
// 有上限、有期限的修正；修正一旦过期即回落到合同成本。
type CostBasis struct {
	// Value 是实际用于定价的成本基准（下游倍率口径）。
	Value float64
	// Contract 是上游申报的合同成本，用于审计与回落。
	Contract float64
	// Source 为 "contract" 或 "observed_amended"。
	Source string
	// Confidence 为 high / medium / low。
	Confidence string
	// Samples 是纳入统计的分桶行数，Hours 是跨越的不同小时数。
	Samples int
	Hours   int
	// Variance 是已实现成本 / 预期成本；仅在 Source 为 observed_amended
	// 时才有意义。
	Variance float64
	// Dispersion 是分桶间偏差系数的离散度（变异系数），越小越稳定。
	Dispersion float64
	// ValidUntil 是修正的有效期；零值表示无期限（即合同基准）。
	ValidUntil time.Time
}

// 观测修正的门禁参数。
//
// 方向不对称是关键：variance < 1（观测比合同便宜）意味着“降价”，降价是
// 永久的、全体用户可见的、且极难回收；variance > 1（观测比合同贵）意味着
// “涨价”，涨价是安全方向。因此对降价方向要求明显更高的证据门槛。
const (
	// 降价方向（variance < 1）
	amendLowerMinSamples    = 8
	amendLowerMinHours      = 6
	amendLowerMinRevenue    = 5.0
	amendLowerMaxDispersion = 0.50

	// 涨价方向（variance > 1）
	amendRaiseMinSamples    = 4
	amendRaiseMinHours      = 3
	amendRaiseMinRevenue    = 2.0
	amendRaiseMaxDispersion = 0.75

	// 无论方向都必须满足：偏离合同成本的程度足够大，否则不值得修正。
	amendMinEffect = 0.15
	// 单次修正相对合同成本的最大幅度，防止一次性大幅漂移。
	amendMaxStepPct = 0.10
	// 修正有效期；过期自动回落到合同成本。
	amendTTL = 24 * time.Hour

	// costBasisSettleLag 是成本基准只采信“已经结束足够久”的分桶的滞后量。
	//
	// 上游用量回传有延迟，最近的分桶往往只到账了一部分记录。实测某次自动
	// 降价决策时，决策窗口内只有 2 行数据；同一个窗口在数据补齐后有 11 行，
	// 且历史值还被 reconcile 任务重算过。用尚未稳定的分桶做定价，等于把
	// “暂时只看到一部分成本”误读成“成本很低”。
	costBasisSettleLag = storage.MarginAuditLag
)

// settledFactRows 过滤出可用于成本基准的分桶：已标记结算、且分桶结束
// 时间已超过 settleLag。缺失 BucketEnd 的记录按不可信处理。
func settledFactRows(facts []storage.MarginFact, now time.Time) []storage.MarginFact {
	cutoff := now.Add(-costBasisSettleLag)
	out := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		if fact.SettlementStatus != "settled" {
			continue
		}
		endedAt := fact.BucketEnd
		if endedAt.IsZero() {
			endedAt = fact.UpdatedAt
		}
		if endedAt.IsZero() || endedAt.After(cutoff) {
			continue
		}
		out = append(out, fact)
	}
	return out
}

func pricedQuality(quality storage.MarginQuality) bool {
	switch quality {
	case storage.MarginQualityExact, storage.MarginQualityEstimated, storage.MarginQualityBackfilledEstimate:
		return true
	default:
		return false
	}
}

// bucketStats 汇总“可用于定价”的观测：只统计质量可定价、且预期成本为正
// 的行。
type bucketStats struct {
	actual   float64
	expected float64
	revenue  float64
	samples  int
	hours    map[int64]struct{}
	// byBucket 保存每个分桶的 实际成本/预期成本，用于计算离散度。
	byBucket map[int64]*[2]float64
}

func collectBucketStats(facts []storage.MarginFact) bucketStats {
	stats := bucketStats{hours: map[int64]struct{}{}, byBucket: map[int64]*[2]float64{}}
	for _, fact := range facts {
		if !fact.CanCalibrateRate() || !pricedQuality(fact.Quality) || fact.ExpectedCost <= 0 {
			continue
		}
		// 排除“有预期成本、但已实现成本为 0”的行。
		//
		// 这类行不是“成本极低”，而是**成本尚未回传**：上游用量记录有延迟，
		// 收入先落账、成本后到。实盘数据里这种行占比很高——例如 Plus 组
		// 24 小时内 exact 质量 72 行中有 15 行成本为 0，占该组收入 34%。
		//
		// 它们的 variance 恒为 0，会把分桶方差整体往下拽，让分组看起来
		// 异常便宜，从而伪造出“可以降价”的证据。这正是 0.17→0.11 那次
		// 事故里 variance=0.2143 的同类成因，只是量级更大。
		if fact.Cost <= 0 && fact.Revenue > 0 {
			continue
		}
		stats.actual += fact.Cost
		stats.expected += fact.ExpectedCost
		stats.revenue += fact.Revenue
		stats.samples++
		key := fact.BucketStart.Unix() / 3600
		stats.hours[key] = struct{}{}
		entry := stats.byBucket[key]
		if entry == nil {
			entry = &[2]float64{}
			stats.byBucket[key] = entry
		}
		entry[0] += fact.Cost
		entry[1] += fact.ExpectedCost
	}
	return stats
}

// dispersion 返回分桶间偏差系数的变异系数。
//
// 这是本文件最重要的稳定性指标。上游倍率错配（模型级倍率差异）会让
// “已实现成本/预期成本”随流量在模型间的迁移而剧烈摆动，例如实测某个
// 渠道在同一天内单桶偏差系数从 0.027 摆到 6.83。这种量是流量结构产物，
// 不是成本水平，天生不能作为定价输入——离散度门禁就是为了把这类样本
// 挡在定价之外。
//
// 按预期成本加权是关键。未加权的算法会被经济上可忽略的极小分桶主导，
// 实盘实测（24 小时窗口）：
//
//	GrokHeavy   未加权 1.679 → 加权 0.339   （主分桶方差均在 0.79–1.12）
//	[自建]国模   未加权 0.867 → 加权 0.348
//	GPT画图2K   未加权 1.697 → 加权 0.818
//
// GrokHeavy 的未加权值几乎全部来自两个噪音桶（收入 0.0034 却方差 13.26、
// 收入 0.0166 却方差 2.91）。按金额加权后，指标回答的才是“我们的钱主要
// 花在什么成本水平上”，而不是“有没有出现过极端的小额分桶”。
func (s bucketStats) dispersion() float64 {
	if len(s.byBucket) < 2 {
		return math.Inf(1)
	}
	values := make([]float64, 0, len(s.byBucket))
	weights := make([]float64, 0, len(s.byBucket))
	totalWeight := 0.0
	for _, entry := range s.byBucket {
		if entry[1] <= 0 {
			continue
		}
		values = append(values, entry[0]/entry[1])
		weights = append(weights, entry[1])
		totalWeight += entry[1]
	}
	if len(values) < 2 || totalWeight <= 0 {
		return math.Inf(1)
	}
	mean := 0.0
	for index, value := range values {
		mean += weights[index] / totalWeight * value
	}
	if mean <= 0 {
		return math.Inf(1)
	}
	variance := 0.0
	for index, value := range values {
		delta := value - mean
		variance += weights[index] / totalWeight * delta * delta
	}
	return math.Sqrt(variance) / mean
}

// bucketVarianceRange 返回分桶偏差系数的 min/max，仅用于证据链展示。
func (s bucketStats) bucketVarianceRange() (float64, float64) {
	if len(s.byBucket) == 0 {
		return 0, 0
	}
	values := make([]float64, 0, len(s.byBucket))
	for _, entry := range s.byBucket {
		if entry[1] <= 0 {
			continue
		}
		values = append(values, entry[0]/entry[1])
	}
	if len(values) == 0 {
		return 0, 0
	}
	sort.Float64s(values)
	return values[0], values[len(values)-1]
}

// contractCostBasis 返回以合同成本为基准、不做任何观测修正的成本基准。
func contractCostBasis(contract float64) CostBasis {
	return CostBasis{
		Value: contract, Contract: contract,
		Source: "contract", Confidence: "high",
	}
}

// gradeContractBasis 评估“合同成本”被观测佐证的程度。
//
// 置信度应当反映“这个数字是否被验证过”，而不是“它来自哪里”。但仍然要
// 区分两种不同的失败：
//
//   - 存在观测、且观测与合同一致（偏差在 amendMinEffect 以内）→ high：
//     合同数字被实际支出确认了。确认比“样本多”更容易达成，因此不要求
//     大样本量。
//   - 存在观测但明显不一致 → medium：我们明知有差异却因证据不足而拒绝
//     修正，此时价格建立在一个无法确认的申报值上，不应给高置信度。
//   - 完全没有可用观测 → medium：已声明但未验证。
//
// 这一点很关键：如果无条件把合同成本标为 high，会顺带放宽
// modelCostConfidenceBlock 的门禁，让更多自动降价变得可用——那正是本次
// 修复要抑制的方向。
func gradeContractBasis(facts []storage.MarginFact) string {
	stats := collectBucketStats(facts)
	if stats.actual <= 0 || stats.expected <= 0 {
		return "medium"
	}
	variance := stats.actual / stats.expected
	if math.Abs(variance-1) > amendMinEffect {
		// 观测与合同明显不符：我们拒绝据此改价，但也不能声称已确认。
		return "medium"
	}
	// 分桶间不一致时，聚合层面的“一致”可能只是互相抵消的结果。
	if len(stats.byBucket) >= 2 {
		dispersion := stats.dispersion()
		if math.IsInf(dispersion, 0) || dispersion > amendLowerMaxDispersion {
			return "medium"
		}
	}
	return "high"
}

// finiteOrZero 把 NaN/±Inf 归一为 0。
// 这些值会进入计划 JSON，非有限浮点无法序列化（会导致整个计划写入失败），
// 因此所有对外暴露的统计量都必须先过这道归一。
func finiteOrZero(value float64) float64 {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return 0
	}
	return value
}

// observedCoverageMin 是“纯观测定价”所需的最低成本覆盖率。这一路径沿用
// 既有语义：当完全没有合同成本时，直接以 观测成本/收入 作为成本基准。
// 它是唯一没有合同数据可回落的分支，因此保留原有门禁强度，不与“修正
// 合同成本”共用更严格的门槛。
const observedCoverageMin = 0.5

// deriveObservedCostBase 在完全没有合同成本时，用观测推断成本基准。
//
// 与 deriveCostBasisAmendment 的区别很重要：修正路径是在“已经有一个可靠
// 的合同数字”之上再乘一个噪声系数，风险最高，因此门禁最严；而这里没有
// 任何合同数字可用，观测是唯一信号，门禁沿用原有的覆盖率判定。
// Value 折算为下游倍率口径（已覆盖成本 / 同批已覆盖收入 × 当前倍率）。
func deriveObservedCostBase(facts []storage.MarginFact, currentRatio float64, now time.Time) (CostBasis, bool) {
	if currentRatio <= 0 {
		return CostBasis{}, false
	}
	// 只采信已标记结算的分桶。未结算的分桶往往只回传了一部分上游用量，
	// 把“尚未到账”读成“成本很低”会直接造成降价——这与修正路径是同一条
	// 不变量。
	//
	// 这里刻意**不**套用 costBasisSettleLag：纯观测路径用的是整窗口的
	// 聚合成本率（成本/收入），单个新鲜分桶的杠杆远小于修正路径里逐分桶
	// 的方差；而滞后量会把“已结算但刚结束”的分桶整体排除，从而改变
	// qualityConfidence，连带影响与定价无关的模型成本置信度门禁和健康
	// 切换授权（实测会让 4 个路由/健康用例的授权顺序改变）。
	settled := make([]storage.MarginFact, 0, len(facts))
	for _, fact := range facts {
		if fact.SettlementStatus == "settled" {
			settled = append(settled, fact)
		}
	}
	aggregate := storage.AggregateMargins(settled)
	if aggregate.Cost != nil && aggregate.Revenue > 0 && aggregate.CoverageRate >= observedCoverageMin {
		// Cost only includes priced facts. Counting the remaining revenue
		// here would silently assign zero cost to every uncovered request.
		coveredRevenue := aggregate.Revenue * aggregate.CoverageRate
		value := (*aggregate.Cost / coveredRevenue) * currentRatio
		if value <= 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return CostBasis{}, false
		}
		stats := collectBucketStats(settled)
		return CostBasis{
			Value: value, Source: "observed_only",
			Confidence: qualityConfidence(aggregate),
			Samples:    stats.samples, Hours: len(stats.hours),
			Dispersion: stats.dispersion(),
		}, true
	}
	// 覆盖率不足时，按同一批已结算分桶的预期成本估算，置信度为 medium。
	// 未结算的分桶不参与当前渠道或模型的成本计算。
	if aggregate.ExpectedRevenue > 0 && aggregate.ExpectedCost > 0 {
		value := (aggregate.ExpectedCost / aggregate.ExpectedRevenue) * currentRatio
		if value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0) {
			return CostBasis{Value: value, Source: "observed_only_expected", Confidence: "medium"}, true
		}
	}
	return CostBasis{}, false
}

// aggregateCostBasis 汇总一组候选渠道的成本基准证据，用于计划审计。
// 取权重最大的渠道作为代表，并给出全体中的最低置信度，使“这次定价
// 依据是什么、有多可靠”可以被事后复盘。
func aggregateCostBasis(selected []candidateInfo, weights map[int64]int) map[string]any {
	if len(selected) == 0 {
		return nil
	}
	var dominant candidateInfo
	bestWeight := -1
	confidence := "high"
	sources := map[string]struct{}{}
	samples, hours := 0, 0
	for _, candidate := range selected {
		weight := weights[candidate.channel.ID] + 10
		if weight > bestWeight {
			bestWeight, dominant = weight, candidate
		}
		if rank := confidenceRank(candidate.costBasis.Confidence); rank < confidenceRank(confidence) {
			confidence = candidate.costBasis.Confidence
		}
		if candidate.costBasis.Source != "" {
			sources[candidate.costBasis.Source] = struct{}{}
		}
		if candidate.costBasis.Samples > samples {
			samples = candidate.costBasis.Samples
		}
		if candidate.costBasis.Hours > hours {
			hours = candidate.costBasis.Hours
		}
	}
	view := costBasisEvidence(dominant.costBasis)
	view["channels"] = len(selected)
	view["sources"] = sortedModelKeys(sources)
	view["worst_confidence"] = confidence
	view["max_samples"] = samples
	view["max_hours"] = hours
	return view
}

func confidenceRank(value string) int {
	switch value {
	case "high":
		return 3
	case "medium":
		return 2
	case "low":
		return 1
	default:
		return 0
	}
}

// deriveCostBasisAmendment 决定观测是否足以修正合同成本。
//
// 返回 ok=false 表示“证据不足，保持合同成本”，此时调用方必须使用合同
// 基准。这个函数是本次修复的核心闸门：它让“2 行、1 小时、偏差系数在
// 同一天摆动 250 倍”的样本无法再驱动一次自动降价。
func deriveCostBasisAmendment(contract float64, facts []storage.MarginFact, now time.Time) (CostBasis, bool) {
	if contract <= 0 {
		return CostBasis{}, false
	}
	stats := collectBucketStats(facts)
	variance := 0.0
	if stats.expected > 0 {
		variance = stats.actual / stats.expected
	}
	if stats.actual <= 0 || stats.expected <= 0 || variance <= 0 {
		return CostBasis{}, false
	}
	if math.IsNaN(variance) || math.IsInf(variance, 0) {
		return CostBasis{}, false
	}

	// 方向不对称门禁：降价方向（variance < 1）要求更高证据门槛。
	minSamples, minHours, minRevenue, maxDispersion := amendRaiseMinSamples, amendRaiseMinHours, amendRaiseMinRevenue, amendRaiseMaxDispersion
	if variance < 1 {
		minSamples, minHours, minRevenue, maxDispersion = amendLowerMinSamples, amendLowerMinHours, amendLowerMinRevenue, amendLowerMaxDispersion
	}
	if stats.samples < minSamples || len(stats.hours) < minHours || stats.revenue < minRevenue {
		return CostBasis{}, false
	}
	if math.Abs(variance-1) < amendMinEffect {
		return CostBasis{}, false
	}
	dispersion := stats.dispersion()
	if math.IsInf(dispersion, 0) || dispersion > maxDispersion {
		return CostBasis{}, false
	}

	value := contract * variance
	lower := contract * (1 - amendMaxStepPct)
	upper := contract * (1 + amendMaxStepPct)
	if value < lower {
		value = lower
	}
	if value > upper {
		value = upper
	}
	return CostBasis{
		Value: value, Contract: contract, Source: "observed_amended",
		Confidence: amendmentConfidence(stats, dispersion),
		Samples:    stats.samples, Hours: len(stats.hours),
		Variance: variance, Dispersion: dispersion,
		ValidUntil: now.Add(amendTTL),
	}, true
}

func amendmentConfidence(stats bucketStats, dispersion float64) string {
	// 修正基准永远不可能达到 high：它毕竟来自观测而非合同声明。
	// medium 要求样本与稳定性都显著高于门槛。
	if stats.samples >= amendLowerMinSamples*2 && len(stats.hours) >= amendLowerMinHours*2 && dispersion <= amendLowerMaxDispersion/2 {
		return "medium"
	}
	return "low"
}

// costBasisEvidence 生成用于计划审计的 JSON 结构，让“这次定价依据是什么”
// 可被事后复盘。过去 plan 只记录 InputDigest/BaseStateHash，无法回答这个
// 问题，这正是成本基准缺陷得以长期潜伏的原因之一。
func costBasisEvidence(basis CostBasis) map[string]any {
	out := map[string]any{
		"source":      basis.Source,
		"value":       basis.Value,
		"contract":    basis.Contract,
		"confidence":  basis.Confidence,
		"samples":     basis.Samples,
		"hours":       basis.Hours,
		"dispersion":  finiteOrZero(basis.Dispersion),
		"variance":    finiteOrZero(basis.Variance),
		"amend_limit": amendMaxStepPct,
	}
	if !basis.ValidUntil.IsZero() {
		out["valid_until"] = basis.ValidUntil.Format(time.RFC3339)
	}
	return out
}
