package health

import (
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	ttftDegradation      = "首字延迟 P95 达到降级阈值"
	minTTFTSamples       = 5
	minSlowSamples       = 2
	minTTFTHold          = 120
	probeTTFTDegradation = "主动探测连续首字延迟过高"
	passiveGraceSeconds  = 600
)

func evaluateTarget(target storage.HealthTarget, observations []storage.HealthObservation, previous *storage.HealthSnapshot, start, now time.Time) storage.HealthSnapshot {
	policy := target.EffectiveThresholds
	if policy.EvaluationWindowSeconds <= 0 {
		legacy := storage.HealthSettings{
			StaleAfterSeconds: target.StaleAfterSeconds, AvailabilityDegraded: target.AvailabilityDegraded,
			AvailabilityOpen: target.AvailabilityOpen, TTFTDegradedMS: target.TTFTDegradedMS,
		}
		policy = storage.HealthThresholdPolicyFromLegacy(legacy)
	}
	return evaluateTargetWithPolicy(target, observations, previous, start, now, policy)
}

type healthDecision struct {
	state     storage.HealthState
	reason    string
	immediate bool
}

func evaluateTargetWithPolicy(target storage.HealthTarget, observations []storage.HealthObservation, previous *storage.HealthSnapshot, start, now time.Time, policy storage.HealthThresholdPolicy) storage.HealthSnapshot {
	snapshot, _ := evaluateTargetWithEvidence(target, observations, previous, start, now, policy, target.ProbePlanID != nil)
	return snapshot
}

func evaluateTargetWithEvidence(target storage.HealthTarget, observations []storage.HealthObservation, previous *storage.HealthSnapshot, start, now time.Time, policy storage.HealthThresholdPolicy, planActive bool) (storage.HealthSnapshot, []storage.HealthObservation) {
	storage.NormalizeHealthThresholdPolicy(&policy)
	snapshot := storage.HealthSnapshot{
		TargetID: target.ID, State: storage.HealthStateUnknown, Reason: "暂无下游请求数据",
		StateSince: now, WindowStart: start, WindowEnd: now, EvaluatedAt: now,
	}
	if !target.Enabled || target.RetiredAt != nil || target.RemoteStatus != 1 {
		snapshot.State = storage.HealthStateManualOff
		snapshot.Reason = "渠道未启用或已退出当前配置"
		return snapshot, nil
	}
	previous = RecoveryBaseline(previous)
	freshAfter := now.Add(-time.Duration(policy.Unknown.StaleAfterSeconds) * time.Second)
	evidence := selectEvaluationEvidence(observations, start, freshAfter, policy)
	snapshot.DownstreamCount = evidence.downstreamCount
	snapshot.UpstreamCount = evidence.upstreamCount
	snapshot.ObservedAt = evidence.observedAt
	metrics := Metrics{}
	if len(evidence.window) > 0 {
		metrics = summarizeRelevant(evidence.window)
		applyMetrics(&snapshot, metrics)
	}

	if len(evidence.window) == 0 && len(evidence.fresh) > 0 && previous != nil &&
		previous.State != storage.HealthStateUnknown && previous.State != storage.HealthStateManualOff &&
		previous.State != storage.HealthStateOpen && previous.State != storage.HealthStateHalfOpen {
		snapshot.State = previous.State
		snapshot.StateSince = previous.StateSince
		snapshot.Reason = previous.Reason
		if strings.TrimSpace(snapshot.Reason) == "" {
			snapshot.Reason = "暂无新样本，沿用最近状态"
		}
		return clearPending(snapshot), evidence.window
	}

	decision := rawHealthDecision(evidence.window, metrics, snapshot.ObservedAt, now, policy)
	decisionRows := evidence.window
	// A sparse downstream sample must not hide a persistent slow probe stream.
	// Never mix the two distributions or supersede an availability failure.
	if planActive && decision.state == storage.HealthStateHealthy && len(evidence.windowProbes) >= slowProbeStreak {
		samples, _ := ttftCounts(evidence.window, policy.Degraded.TTFTEnterMS)
		if samples < minTTFTSamples && slowProbeSeries(evidence.windowProbes, target.ProbePlanID, freshAfter, policy.Degraded.TTFTEnterMS) {
			decision = healthDecision{state: storage.HealthStateDegraded, reason: probeTTFTDegradation}
			decisionRows = evidence.windowProbes[len(evidence.windowProbes)-slowProbeStreak:]
		}
	}
	if decision.state == storage.HealthStateUnknown && len(evidence.fresh) == 0 {
		// A passive target with the inherited five-minute expiry can receive
		// its next successful five-minute request just after the cutoff. Hold
		// only an established healthy state, never extend a fault or synthesize
		// a new sample. Explicit target overrides and probe schedules win.
		if previous != nil && previous.State == storage.HealthStateHealthy && target.ProbePlanID == nil && target.DemandProbePlanID == nil &&
			!target.AutoBackfillEnabled && target.ThresholdOverrides == nil && target.StaleAfterSecondsOverride == nil &&
			policy.Unknown.StaleAfterSeconds == 300 && len(evidence.downstreamHistory) > 0 {
			last := evidence.downstreamHistory[len(evidence.downstreamHistory)-1]
			if last.Success && !last.StartedAt.Before(now.Add(-passiveGraceSeconds*time.Second)) &&
				(len(evidence.probeHistory) == 0 || !healthEvidenceTime(evidence.probeHistory[len(evidence.probeHistory)-1]).After(last.StartedAt)) {
				snapshot.State, snapshot.StateSince = previous.State, previous.StateSince
				snapshot.ObservedAt = &last.StartedAt
				snapshot.Reason = "等待下一次下游请求，暂时沿用健康状态"
				return clearPending(snapshot), evidence.window
			}
		}
		return expireHealthEvidence(snapshot, previous, decision.reason), evidence.window
	}
	if previous != nil && (previous.State == storage.HealthStateHealthy || previous.State == storage.HealthStateDegraded) &&
		decision.state == storage.HealthStateUnknown && metrics.FailureCount > 0 && metrics.SuccessCount == 0 {
		decision = healthDecision{state: storage.HealthStateDegraded, reason: "出现失败样本，等待故障阈值确认"}
	}
	if evidence.probeOnly && decision.state == storage.HealthStateHealthy {
		decision.reason = "主动探测表现正常"
	}
	if previous == nil && latencyDecision(decision) {
		return applyHeldDecision(snapshot, snapshot, decision, max(minTTFTHold, policy.Degraded.EnterForSeconds), now), decisionRows
	}
	if previous == nil {
		snapshot.State = decision.state
		snapshot.Reason = decision.reason
		return snapshot, evidence.window
	}
	recovery := evidence.recoveryObservations()
	return applyHealthTransition(snapshot, *previous, decision, evidence.window, recovery, evidence.probeOnly, metrics, policy, now), decisionRows
}

func latencyDecision(d healthDecision) bool {
	return d.reason == ttftDegradation || d.reason == probeTTFTDegradation
}

func rawHealthDecision(observations []storage.HealthObservation, metrics Metrics, observedAt *time.Time, now time.Time, policy storage.HealthThresholdPolicy) healthDecision {
	if observedAt != nil && observedAt.Before(now.Add(-time.Duration(policy.Unknown.StaleAfterSeconds)*time.Second)) {
		return healthDecision{state: storage.HealthStateUnknown, reason: "健康数据已过期", immediate: true}
	}
	if len(observations) == 0 {
		reason := "暂无下游请求或主动探测数据"
		if observedAt != nil {
			reason = "仅有未验证上游数据，缺少主动探测"
		}
		return healthDecision{state: storage.HealthStateUnknown, reason: reason, immediate: true}
	}
	if observedAt == nil {
		return healthDecision{state: storage.HealthStateUnknown, reason: "健康数据已过期", immediate: true}
	}
	if consecutiveFailuresByClass(observations, "authentication") >= policy.Open.ConsecutiveAuthFailures {
		return healthDecision{state: storage.HealthStateOpen, reason: "连续鉴权失败达到故障阈值", immediate: true}
	}
	if consecutiveFailuresByClass(observations, "quota_exhausted") >= policy.Open.ConsecutiveQuotaFailures {
		return healthDecision{state: storage.HealthStateOpen, reason: "连续额度耗尽达到故障阈值", immediate: true}
	}
	if consecutiveFailures(observations) >= policy.Open.ConsecutiveFailures {
		return healthDecision{state: storage.HealthStateOpen, reason: "连续请求失败达到故障阈值"}
	}
	if metrics.RequestCount < policy.Unknown.MinimumSamples {
		return healthDecision{state: storage.HealthStateUnknown, reason: "有效样本数低于未知状态阈值", immediate: true}
	}
	if metrics.RequestCount >= policy.Open.MinimumSamples && metrics.ConservativeAvailability != nil &&
		*metrics.ConservativeAvailability <= policy.Open.AvailabilityEnter {
		return healthDecision{state: storage.HealthStateOpen, reason: "保守可用率达到故障阈值"}
	}
	if metrics.RequestCount >= policy.Degraded.MinimumSamples && metrics.FailureCount >= policy.Degraded.MinimumFailures &&
		metrics.Availability != nil && *metrics.Availability <= policy.Degraded.AvailabilityEnter {
		return healthDecision{state: storage.HealthStateDegraded, reason: "可用率达到降级阈值"}
	}
	if metrics.TTFTP95MS != nil && *metrics.TTFTP95MS >= policy.Degraded.TTFTEnterMS {
		if samples, slow := ttftCounts(observations, policy.Degraded.TTFTEnterMS); samples >= minTTFTSamples && slow >= minSlowSamples {
			return healthDecision{state: storage.HealthStateDegraded, reason: ttftDegradation}
		}
	}
	if metrics.FailureCount > 0 && metrics.SuccessCount == 0 {
		return healthDecision{state: storage.HealthStateUnknown, reason: "仅有失败样本，尚不足以判定渠道健康", immediate: true}
	}
	return healthDecision{state: storage.HealthStateHealthy, reason: "近期请求表现正常"}
}
