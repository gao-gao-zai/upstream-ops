package strategy

import (
	"fmt"
	"math"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// The native grant covers the largest configured raise. An individual action
// may use the emergency allowance only when the emergency gate actually fired.
func raiseLimit(policy storage.StrategyPolicy, control storage.EffectiveStrategyPriceControl, emergency bool) float64 {
	if emergency && control.EmergencyRaiseEnabled {
		return math.Max(policy.MaxRaisePct, control.EmergencyMaxRaisePct)
	}
	return policy.MaxRaisePct
}

// Match the host's per-command percentage tolerance. A zero limit grants no
// raises, including moves smaller than that tolerance.
func withinRaiseLimit(move, limit float64) bool {
	return limit > 0 && move <= limit+1e-9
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
// （见 buildPlan 的 confidenceBlocksAuto 分支）是同一个道理。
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

// Both the planner and the executor use these gates. Preserve the order of
// evidence, execution limits and confirmations in the reported reasons.
func (s *Service) assessRatioAutomation(group, direction string, currentRatio, proposedRatio float64, evidence storage.MarginAggregate, control storage.EffectiveStrategyPriceControl, emergency bool, now time.Time) ratioAutomationAssessment {
	result := ratioAutomationAssessment{
		confirmationCount: 1,
		reasons:           ratioEvidenceReasons(direction, evidence, control),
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

	summary := summarizeRatioExecutions(history, direction, currentRatio, now, control.ConsecutiveResetMinutes)
	result.dailyDirectionPct = summary.dailyDirectionPct
	result.consecutiveDirectionCount = summary.consecutiveDirectionCount
	if !emergency {
		movePct := 0.0
		if currentRatio > 0 {
			movePct = math.Abs(proposedRatio-currentRatio) / currentRatio
		}
		result.reasons = append(result.reasons, summary.limitReasons(direction, movePct, control, now)...)
	}
	if direction == "lower" && control.LowerConfirmations > 1 {
		recommendations, err := s.repo.RecentRatioRecommendations(group, now, control.LowerConfirmations-1)
		if err != nil {
			result.reasons = append(result.reasons, "无法读取降价确认历史")
		} else {
			result.checkLowerConfirmations(recommendations, control, now)
		}
	}
	result.eligible = len(result.reasons) == 0
	return result
}

func ratioEvidenceReasons(direction string, evidence storage.MarginAggregate, control storage.EffectiveStrategyPriceControl) []string {
	var reasons []string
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
		reasons = append(reasons, fmt.Sprintf("窗口收入 %.4f 低于最低有效收入 %.4f", evidence.Revenue, control.MinRevenue))
	}
	minimumCoverage := control.RaiseMinCoverage
	if direction == "lower" {
		minimumCoverage = control.LowerMinCoverage
	}
	if evidence.CoverageRate+1e-9 < minimumCoverage {
		reasons = append(reasons, fmt.Sprintf("成本覆盖率 %.2f%% 低于门槛 %.2f%%", evidence.CoverageRate*100, minimumCoverage*100))
	}
	return reasons
}

type ratioExecutionSummary struct {
	lastRaiseAt, lastLowerAt  *time.Time
	dailyDirectionPct         float64
	consecutiveDirectionCount int
}

// SuccessfulRatioActions returns newest first. A closed streak does not stop
// older actions contributing to the UTC budget or the opposite-direction lock.
func summarizeRatioExecutions(history []storage.RatioActionHistory, direction string, currentRatio float64, now time.Time, resetMinutes int) ratioExecutionSummary {
	var summary ratioExecutionSummary
	utcNow := now.UTC()
	dayStart := time.Date(utcNow.Year(), utcNow.Month(), utcNow.Day(), 0, 0, 0, 0, time.UTC)
	streakOpen := true
	streakRatio, streakAt := currentRatio, now
	reset := time.Duration(resetMinutes) * time.Minute
	for _, item := range history {
		change, ok := decodeRatioChange(item)
		if !ok || item.ExecutedAt == nil {
			continue
		}
		at := *item.ExecutedAt
		if !at.UTC().Before(dayStart) && change.direction == direction {
			summary.dailyDirectionPct += change.movePct
		}
		if summary.lastRaiseAt == nil && change.direction == "raise" {
			summary.lastRaiseAt = item.ExecutedAt
		}
		if summary.lastLowerAt == nil && change.direction == "lower" {
			summary.lastLowerAt = item.ExecutedAt
		}
		if !streakOpen {
			continue
		}
		if change.direction != direction || (reset > 0 && streakAt.Sub(at) >= reset) || change.reversedBy(streakRatio) {
			streakOpen = false
			continue
		}
		summary.consecutiveDirectionCount++
		streakRatio, streakAt = change.before, at
	}
	return summary
}

func (history ratioExecutionSummary) limitReasons(direction string, movePct float64, control storage.EffectiveStrategyPriceControl, now time.Time) []string {
	var reasons []string
	if direction == "raise" {
		if history.lastRaiseAt != nil && now.Sub(*history.lastRaiseAt) < time.Duration(control.RaiseCooldownMinutes)*time.Minute {
			reasons = append(reasons, "涨价冷却尚未结束")
		}
		if history.lastLowerAt != nil && now.Sub(*history.lastLowerAt) < time.Duration(control.LowerToRaiseLockMinutes)*time.Minute {
			reasons = append(reasons, "降价后的反向涨价锁定尚未结束")
		}
		if control.DailyMaxRaisePct > 0 && history.dailyDirectionPct+movePct > control.DailyMaxRaisePct+1e-9 {
			reasons = append(reasons, "本次涨价将超过 UTC 单日累计涨幅上限")
		}
		if control.MaxConsecutiveRaises > 0 && history.consecutiveDirectionCount >= control.MaxConsecutiveRaises {
			reasons = append(reasons, "连续涨价次数已达到上限")
		}
	} else {
		if history.lastLowerAt != nil && now.Sub(*history.lastLowerAt) < time.Duration(control.LowerCooldownMinutes)*time.Minute {
			reasons = append(reasons, "降价冷却尚未结束")
		}
		if history.lastRaiseAt != nil && now.Sub(*history.lastRaiseAt) < time.Duration(control.RaiseToLowerLockMinutes)*time.Minute {
			reasons = append(reasons, "涨价后的反向降价锁定尚未结束")
		}
		if control.DailyMaxLowerPct > 0 && history.dailyDirectionPct+movePct > control.DailyMaxLowerPct+1e-9 {
			reasons = append(reasons, "本次降价将超过 UTC 单日累计降幅上限")
		}
		if control.MaxConsecutiveLowers > 0 && history.consecutiveDirectionCount >= control.MaxConsecutiveLowers {
			reasons = append(reasons, "连续降价次数已达到上限")
		}
	}
	return reasons
}

func (result *ratioAutomationAssessment) checkLowerConfirmations(recommendations []storage.RatioActionHistory, control storage.EffectiveStrategyPriceControl, now time.Time) {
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

type ratioChange struct {
	before, after float64
	direction     string
	movePct       float64
}

func decodeRatioChange(item storage.RatioActionHistory) (ratioChange, bool) {
	before, beforeOK := numberFloat(decodeMap(item.BeforeJSON)["ratio"])
	after, afterOK := numberFloat(decodeMap(item.AfterJSON)["ratio"])
	if !beforeOK || !afterOK || before <= 0 || after == before {
		return ratioChange{}, false
	}
	if after > before {
		return ratioChange{before: before, after: after, direction: "raise", movePct: (after - before) / before}, true
	}
	return ratioChange{before: before, after: after, direction: "lower", movePct: (before - after) / before}, true
}

func ratioHistoryDirection(item storage.RatioActionHistory) (string, float64, bool) {
	change, ok := decodeRatioChange(item)
	// Suppress noise in recommendations so a tiny move cannot confirm a
	// lower price. Executed changes still count for cooldown and limits.
	if !ok || math.Abs(change.after-change.before) <= 1e-12 {
		return "", 0, false
	}
	return change.direction, change.movePct, true
}

// A manual adjustment outside the action log ends a streak only if it
// reversed the move between this action and the newer price (or live ratio).
func (change ratioChange) reversedBy(newerRatio float64) bool {
	after := change.after
	tolerance := 1e-12 * max(1, math.Abs(newerRatio), math.Abs(after))
	reversed := (change.direction == "lower" && newerRatio-after > tolerance) ||
		(change.direction == "raise" && after-newerRatio > tolerance)
	return reversed && newerRatio > 0 && after > 0 &&
		!math.IsNaN(newerRatio) && !math.IsInf(newerRatio, 0) && !math.IsInf(after, 0)
}
