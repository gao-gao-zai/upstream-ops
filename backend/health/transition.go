package health

import (
	"fmt"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

// Versioned internal marker persisted in existing pending metadata.
const staleRecoveryReason = "stale_fault_recovery_v1"

// RecoveryBaseline retains the fault recovery gate while expired evidence is
// displayed as unknown. It does not modify the persisted snapshot.
func RecoveryBaseline(previous *storage.HealthSnapshot) *storage.HealthSnapshot {
	if previous == nil || previous.State != storage.HealthStateUnknown || previous.PendingState != storage.HealthStateOpen || previous.PendingSince == nil || previous.PendingReason != staleRecoveryReason {
		return previous
	}
	baseline := *previous
	baseline.State, baseline.StateSince = storage.HealthStateOpen, *previous.PendingSince
	baseline.PendingState, baseline.PendingSince, baseline.PendingReason = "", nil, ""
	return &baseline
}

func expireHealthEvidence(snapshot storage.HealthSnapshot, previous *storage.HealthSnapshot, reason string) storage.HealthSnapshot {
	snapshot.State, snapshot.Reason = storage.HealthStateUnknown, reason
	if previous != nil && (previous.State == storage.HealthStateOpen || previous.State == storage.HealthStateHalfOpen) {
		// Persist the circuit's recovery gate when evidence expiry changes its visible state.
		baseline := previous.StateSince
		snapshot.PendingState, snapshot.PendingSince = storage.HealthStateOpen, &baseline
		snapshot.PendingReason = staleRecoveryReason
		return snapshot
	}
	return clearPending(snapshot)
}

func waitingForRecovery(reason string) bool {
	return reason == "故障冷却中" || reason == "等待连续成功探测"
}

func applyHealthTransition(snapshot storage.HealthSnapshot, previous storage.HealthSnapshot, decision healthDecision, observations, recoveryEvidence []storage.HealthObservation, probeOnly bool, metrics Metrics, policy storage.HealthThresholdPolicy, now time.Time) (result storage.HealthSnapshot) {
	snapshot.StateSince = previous.StateSince
	defer func() {
		if result.State != previous.State {
			result.StateSince = now
		}
	}()
	switch previous.State {
	case storage.HealthStateOpen:
		if decision.state == storage.HealthStateOpen {
			snapshot.State, snapshot.Reason = storage.HealthStateOpen, decision.reason
			return clearPending(snapshot)
		}
		recovery := observationsSince(recoveryEvidence, previous.StateSince)
		if now.Sub(previous.StateSince) < time.Duration(policy.HalfOpen.OpenCooldownSeconds)*time.Second {
			snapshot.State, snapshot.Reason = storage.HealthStateOpen, "故障冷却中"
			return clearPending(snapshot)
		}
		if consecutiveSuccesses(recovery) < policy.HalfOpen.ConsecutiveProbeSuccesses {
			snapshot.State, snapshot.Reason = storage.HealthStateOpen, "等待连续成功探测"
			return clearPending(snapshot)
		}
		snapshot.State, snapshot.Reason = storage.HealthStateHalfOpen, "故障后进入恢复观察"
		return clearPending(snapshot)
	case storage.HealthStateHalfOpen:
		recovery := observationsSince(recoveryEvidence, previous.StateSince)
		if decision.state == storage.HealthStateOpen || halfOpenFailureLimitReached(recovery, policy.HalfOpen.MaximumFailures) {
			snapshot.State = storage.HealthStateOpen
			snapshot.Reason = "恢复观察期间再次失败"
			return clearPending(snapshot)
		}
		if now.Sub(previous.StateSince) < time.Duration(policy.HalfOpen.ObservationSeconds)*time.Second {
			snapshot.State, snapshot.Reason = storage.HealthStateHalfOpen, "恢复观察中"
			return clearPending(snapshot)
		}
		if consecutiveSuccesses(recovery) < policy.HalfOpen.ConsecutiveProbeSuccesses {
			snapshot.State, snapshot.Reason = storage.HealthStateHalfOpen, "恢复成功次数不足"
			return clearPending(snapshot)
		}
		if latencyDecision(decision) || (!probeOnly && len(observations) > 0 && !healthyRecoverySatisfied(observations, metrics, policy)) {
			snapshot.State, snapshot.Reason = storage.HealthStateDegraded, "恢复后指标仍未达到健康阈值"
			return clearPending(snapshot)
		}
		snapshot.State, snapshot.Reason = storage.HealthStateHealthy, "恢复观察通过"
		return clearPending(snapshot)
	case storage.HealthStateDegraded:
		if decision.state == storage.HealthStateOpen {
			return applyHeldDecision(snapshot, previous, decision, policy.Open.EnterForSeconds, now)
		}
		if decision.state != storage.HealthStateHealthy || !healthyRecoverySatisfied(observations, metrics, policy) {
			snapshot.State = storage.HealthStateDegraded
			snapshot.Reason = decision.reason
			if decision.state == storage.HealthStateUnknown {
				snapshot.State, snapshot.Reason = storage.HealthStateUnknown, decision.reason
			}
			return clearPending(snapshot)
		}
		return applyHeldDecision(snapshot, previous, healthDecision{
			state: storage.HealthStateHealthy, reason: "指标达到健康恢复阈值",
		}, policy.Healthy.RecoverForSeconds, now)
	default:
		if decision.state == previous.State {
			snapshot.State, snapshot.Reason = decision.state, decision.reason
			return clearPending(snapshot)
		}
		delay := 0
		switch decision.state {
		case storage.HealthStateOpen:
			if !decision.immediate {
				delay = policy.Open.EnterForSeconds
			}
		case storage.HealthStateDegraded:
			delay = policy.Degraded.EnterForSeconds
			if latencyDecision(decision) {
				delay = max(delay, minTTFTHold)
			}
		}
		return applyHeldDecision(snapshot, previous, decision, delay, now)
	}
}

func halfOpenFailureLimitReached(observations []storage.HealthObservation, maximumFailures int) bool {
	failures := 0
	for _, observation := range observations {
		if !observation.Success {
			failures++
		}
	}
	if failures == 0 {
		return false
	}
	return maximumFailures == 0 || failures >= maximumFailures
}

func applyHeldDecision(snapshot storage.HealthSnapshot, previous storage.HealthSnapshot, decision healthDecision, delaySeconds int, now time.Time) storage.HealthSnapshot {
	if delaySeconds <= 0 {
		snapshot.State, snapshot.Reason = decision.state, decision.reason
		return clearPending(snapshot)
	}
	if previous.PendingState == decision.state && previous.PendingSince != nil &&
		(decision.state != storage.HealthStateDegraded || previous.PendingReason == decision.reason) {
		if now.Sub(*previous.PendingSince) >= time.Duration(delaySeconds)*time.Second {
			snapshot.State, snapshot.Reason = decision.state, decision.reason
			return clearPending(snapshot)
		}
		snapshot.PendingState = previous.PendingState
		snapshot.PendingSince = previous.PendingSince
		snapshot.PendingReason = previous.PendingReason
	} else {
		snapshot.PendingState = decision.state
		snapshot.PendingSince = &now
		snapshot.PendingReason = decision.reason
	}
	snapshot.State = previous.State
	snapshot.Reason = fmt.Sprintf("%s，等待持续 %d 秒", decision.reason, delaySeconds)
	return snapshot
}

func clearPending(snapshot storage.HealthSnapshot) storage.HealthSnapshot {
	snapshot.PendingState = ""
	snapshot.PendingSince = nil
	snapshot.PendingReason = ""
	return snapshot
}

func healthyRecoverySatisfied(observations []storage.HealthObservation, metrics Metrics, policy storage.HealthThresholdPolicy) bool {
	if consecutiveSuccesses(observations) < policy.Healthy.ConsecutiveSuccesses {
		return false
	}
	if metrics.Availability != nil && *metrics.Availability < policy.Healthy.AvailabilityRecover {
		return false
	}
	if metrics.TTFTP95MS != nil && *metrics.TTFTP95MS > policy.Healthy.TTFTRecoverMS {
		return false
	}
	return true
}

func consecutiveFailures(observations []storage.HealthObservation) int {
	count := 0
	for index := len(observations) - 1; index >= 0; index-- {
		if observations[index].Success {
			break
		}
		count++
	}
	return count
}

func consecutiveFailuresByClass(observations []storage.HealthObservation, class string) int {
	count := 0
	for index := len(observations) - 1; index >= 0; index-- {
		if observations[index].Success || observations[index].ErrorClass != class {
			break
		}
		count++
	}
	return count
}

func consecutiveSuccesses(observations []storage.HealthObservation) int {
	count := 0
	for index := len(observations) - 1; index >= 0; index-- {
		if !observations[index].Success {
			break
		}
		count++
	}
	return count
}
