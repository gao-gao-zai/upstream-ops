package health

import (
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTargetRecoveryReplay(t *testing.T) {
	epoch := time.Unix(1800000000, 0).UTC()
	at := func(seconds int) time.Time {
		return epoch.Add(time.Duration(seconds) * time.Second)
	}
	request := func(seconds int, success bool) storage.HealthObservation {
		return storage.HealthObservation{Source: "downstream", StartedAt: at(seconds), Success: success}
	}
	probe := func(seconds int, success bool) storage.HealthObservation {
		return storage.HealthObservation{
			Source: "upstream", MatchConfidence: "active_probe",
			StartedAt: at(seconds - 1), CollectedAt: at(seconds), Success: success,
		}
	}
	policy := storage.DefaultHealthThresholdPolicy()
	policy.EvaluationWindowSeconds = 30
	policy.Unknown.StaleAfterSeconds = 45
	policy.HalfOpen.OpenCooldownSeconds = 10
	policy.HalfOpen.ConsecutiveProbeSuccesses = 2
	policy.HalfOpen.ObservationSeconds = 10
	policy.HalfOpen.MaximumFailures = 2
	policy.Healthy.ConsecutiveSuccesses = 2
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1}

	var observations []storage.HealthObservation
	var previous *storage.HealthSnapshot
	for _, step := range []struct {
		name         string
		second       int
		rows         []storage.HealthObservation
		state        storage.HealthState
		since        int
		reason       string
		retainsFault bool
	}{
		{"establish health", 0, []storage.HealthObservation{request(0, true)}, storage.HealthStateHealthy, 0, "近期请求表现正常", false},
		{"open after failures", 3, []storage.HealthObservation{request(1, false), request(2, false), request(3, false)}, storage.HealthStateOpen, 3, "连续请求失败达到故障阈值", false},
		{"respect cooldown", 5, []storage.HealthObservation{probe(4, true), probe(5, true), request(5, true)}, storage.HealthStateOpen, 3, "故障冷却中", false},
		{"cooldown elapses", 13, nil, storage.HealthStateHalfOpen, 13, "故障后进入恢复观察", false},
		{"respect observation period", 14, []storage.HealthObservation{probe(14, true)}, storage.HealthStateHalfOpen, 13, "恢复观察中", false},
		{"earlier successes do not count", 23, nil, storage.HealthStateHalfOpen, 13, "恢复成功次数不足", false},
		{"failure interrupts recovery", 24, []storage.HealthObservation{probe(24, false)}, storage.HealthStateHalfOpen, 13, "恢复成功次数不足", false},
		{"expire half-open evidence", 70, nil, storage.HealthStateUnknown, 70, "健康数据已过期", true},
		{"resume the circuit and prefer probe recovery evidence", 71, []storage.HealthObservation{request(69, true), request(70, true), request(71, true), probe(71, true)}, storage.HealthStateOpen, 13, "等待连续成功探测", false},
		{"enter half-open again", 72, []storage.HealthObservation{probe(72, true)}, storage.HealthStateHalfOpen, 72, "故障后进入恢复观察", false},
		{"observe before healthy", 81, []storage.HealthObservation{probe(73, true)}, storage.HealthStateHalfOpen, 72, "恢复观察中", false},
		{"complete recovery at the boundary", 82, nil, storage.HealthStateHealthy, 82, "恢复观察通过", false},
	} {
		t.Run(step.name, func(t *testing.T) {
			observations = append(observations, step.rows...)
			now := at(step.second)
			got := evaluateTargetWithPolicy(target, observations, previous, now.Add(-30*time.Second), now, policy)
			assert.Equal(t, step.state, got.State)
			assert.Equal(t, at(step.since), got.StateSince)
			assert.Equal(t, step.reason, got.Reason)
			if step.retainsFault {
				assert.Equal(t, storage.HealthStateOpen, got.PendingState)
				require.NotNil(t, got.PendingSince)
				assert.Equal(t, at(13), *got.PendingSince)
				assert.Equal(t, storage.HealthStateOpen, RecoveryBaseline(&got).State)
				assert.Equal(t, storage.HealthStateUnknown, got.State)
			} else {
				assert.Empty(t, got.PendingState)
				assert.Nil(t, got.PendingSince)
				assert.Empty(t, got.PendingReason)
			}
			previous = &got
		})
	}
}

func TestTargetDecisionEvidenceReplay(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	windowStart := now.Add(-10 * time.Minute)
	freshAfter := now.Add(-5 * time.Minute)
	planID := uint(7)
	target := storage.HealthTarget{ID: 1, Enabled: true, RemoteStatus: 1, ProbePlanID: &planID}
	policy := storage.DefaultHealthThresholdPolicy()
	passive := storage.HealthObservation{Source: "downstream", StartedAt: freshAfter, Success: true, FirstTokenMS: int64Ptr(50)}
	ignored := storage.HealthObservation{Source: "downstream", StartedAt: now, StatusCode: 400}
	lastProbe := storage.HealthObservation{Source: "upstream", MatchConfidence: "active_probe", ProbePlanID: &planID, StartedAt: windowStart.Add(-time.Second), CollectedAt: now, Success: true, FirstTokenMS: int64Ptr(9000)}
	firstProbe := lastProbe
	firstProbe.StartedAt, firstProbe.CollectedAt = now.Add(-3*time.Minute), now.Add(-2*time.Minute)
	secondProbe := lastProbe
	secondProbe.StartedAt, secondProbe.CollectedAt = now.Add(-2*time.Minute), now.Add(-time.Minute)
	unverified := storage.HealthObservation{Source: "upstream", StartedAt: now}
	rows := []storage.HealthObservation{lastProbe, ignored, unverified, firstProbe, passive, secondProbe}
	previous := storage.HealthSnapshot{State: storage.HealthStateHealthy, StateSince: windowStart}

	got, decisionRows := evaluateTargetWithEvidence(target, rows, &previous, windowStart, now, policy, false)
	assert.Equal(t, storage.HealthStateHealthy, got.State)
	assert.Equal(t, 1, got.DownstreamCount)
	assert.Zero(t, got.UpstreamCount)
	assert.Equal(t, 1, got.RequestCount)
	require.NotNil(t, got.ObservedAt)
	assert.Equal(t, freshAfter, *got.ObservedAt)
	assert.Equal(t, []storage.HealthObservation{passive}, decisionRows)

	pending, decisionRows := evaluateTargetWithEvidence(target, rows, &previous, windowStart, now, policy, true)
	assert.Equal(t, storage.HealthStateHealthy, pending.State)
	assert.Equal(t, storage.HealthStateDegraded, pending.PendingState)
	assert.Equal(t, "主动探测连续首字延迟过高", pending.PendingReason)
	assert.Equal(t, 1, pending.RequestCount)
	assert.Equal(t, []storage.HealthObservation{firstProbe, secondProbe, lastProbe}, decisionRows)

	got, decisionRows = evaluateTargetWithEvidence(target, rows, &previous, windowStart, now.Add(time.Second), policy, false)
	assert.Equal(t, storage.HealthStateHealthy, got.State)
	assert.Equal(t, "主动探测表现正常", got.Reason)
	assert.Equal(t, 3, got.RequestCount)
	assert.Zero(t, got.DownstreamCount)
	assert.Equal(t, 3, got.UpstreamCount)
	require.NotNil(t, got.ObservedAt)
	assert.Equal(t, now, *got.ObservedAt)
	assert.Equal(t, []storage.HealthObservation{firstProbe, secondProbe, lastProbe}, decisionRows)
	assert.Equal(t, []storage.HealthObservation{lastProbe, ignored, unverified, firstProbe, passive, secondProbe}, rows)
	assert.Empty(t, previous.PendingState)
}
