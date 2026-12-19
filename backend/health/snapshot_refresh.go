package health

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
)

// A refresh is local to a single evaluation time. Only an explicit probe group
// restricts the targets; quiet channels still age on every passive arrival.
type snapshotRefresh struct {
	now             time.Time
	policyVersion   uint
	targets         []storage.HealthTarget
	previous        map[uint]*storage.HealthSnapshot
	plans           probePlans
	planErr         error
	snapshots       []storage.HealthSnapshot
	latencyEvidence map[uint][]storage.HealthObservation
}

func (s *Service) refreshSnapshots(ctx context.Context, now time.Time, targetIDs ...uint) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	repo := s.repo.WithContext(ctx)
	refresh := snapshotRefresh{now: now}
	rows, err := refresh.load(repo, s, targetIDs)
	if err != nil || len(refresh.targets) == 0 {
		return err
	}
	if err := refresh.evaluate(ctx, rows); err != nil {
		return err
	}
	if bus, ok := s.events.(*eventbus.Bus); ok && bus.Durable() {
		return refresh.commit(ctx, s, repo, bus)
	}
	// In-memory publishers have no replay log. Never call them from a DB transaction.
	transitions, err := repo.SaveSnapshots(refresh.snapshots)
	if err != nil {
		return err
	}
	return errors.Join(refresh.planErr, refresh.publish(ctx, s, transitions))
}

// Both server modes use the durable bus. Stage changes to the in-memory
// probe timers as well, so a failed event insert can be retried unchanged.
func (r *snapshotRefresh) commit(ctx context.Context, s *Service, repo *storage.Health, bus *eventbus.Bus) error {
	staged := &Service{missingProbes: maps.Clone(s.missingProbes)}
	err := bus.CommitBatch(ctx, func(batch *eventbus.Batch) error {
		staged.events = batch
		_, err := repo.SaveSnapshotsWithEvents(r.snapshots, func(changes map[uint]*storage.HealthStateTransition) ([]storage.EventRecord, error) {
			if err := r.publish(ctx, staged, changes); err != nil {
				return nil, err
			}
			return batch.Records()
		})
		return err
	})
	if err != nil {
		return err
	}
	s.missingProbes = staged.missingProbes
	return r.planErr
}

func (r *snapshotRefresh) load(repo *storage.Health, s *Service, ids []uint) (map[uint][]storage.HealthObservation, error) {
	if len(ids) == 0 {
		ids = nil // preserve the variadic API's full-refresh convention
	}
	targets, settings, err := repo.LoadHealthTargets(true, -1, ids)
	if err != nil || len(targets) == 0 {
		return nil, err
	}
	r.targets, r.policyVersion = targets, settings.PolicyVersion
	var snapshots []storage.HealthSnapshot
	if ids == nil {
		snapshots, err = repo.ListSnapshots()
	} else {
		snapshots, err = repo.ListSnapshotsByTargetIDs(ids)
	}
	if err != nil {
		return nil, err
	}
	r.previous = make(map[uint]*storage.HealthSnapshot, len(snapshots))
	for i := range snapshots {
		r.previous[snapshots[i].TargetID] = &snapshots[i]
	}

	maxWindow := healthEvidenceWindow(settings.Thresholds)
	active := make([]storage.HealthTarget, 0, len(targets))
	for _, target := range targets {
		// Keep the clock and the recovery history cutoff common to all
		// selected targets, including those that currently need no evidence.
		if previous := r.previous[target.ID]; previous != nil && previous.EvaluatedAt.After(r.now) {
			r.now = previous.EvaluatedAt
		}
		window := healthEvidenceWindow(target.EffectiveThresholds)
		if target.ProbePlanID == nil && !target.AutoBackfillEnabled && target.EffectiveThresholds.Unknown.StaleAfterSeconds == 300 {
			window = max(window, passiveGraceSeconds*time.Second)
		}
		maxWindow = max(maxWindow, window)
		if target.Enabled && target.RetiredAt == nil && target.RemoteStatus == 1 {
			active = append(active, target)
		}
	}

	// Include probes started before the window but completed inside it.
	queryStart := r.now.Add(-maxWindow - s.activeProbeTimeout(*settings))
	observations, err := repo.MetricObservations(storage.SortedTargetIDs(active), queryStart, r.now.Add(time.Second))
	if err != nil {
		return nil, err
	}
	byTarget := make(map[uint][]storage.HealthObservation, len(active))
	for _, observation := range observations {
		byTarget[observation.TargetID] = append(byTarget[observation.TargetID], observation)
	}
	if err := supplementRecoveryHistory(repo, active, r.previous, byTarget, queryStart); err != nil {
		return nil, err
	}
	for _, target := range targets {
		if target.ProbePlanID != nil {
			// Revalidate even unchanged unknown states before checking gaps.
			r.plans, r.planErr = loadEnabledProbePlans(repo)
			break
		}
	}
	return byTarget, nil
}

func (r *snapshotRefresh) evaluate(ctx context.Context, rows map[uint][]storage.HealthObservation) error {
	r.snapshots = make([]storage.HealthSnapshot, len(r.targets))
	for i, target := range r.targets {
		if err := ctx.Err(); err != nil {
			return err
		}
		previous := r.previous[target.ID]
		if previous != nil && previous.PolicyVersion != r.policyVersion && previous.PendingReason != staleRecoveryReason {
			cleared := clearPending(*previous)
			previous = &cleared
		}
		window := time.Duration(target.EffectiveThresholds.EvaluationWindowSeconds) * time.Second
		snapshot, evidence := evaluateTargetWithEvidence(target, rows[target.ID], previous, r.now.Add(-window), r.now, target.EffectiveThresholds, r.plans.active(target))
		snapshot.PolicyVersion = r.policyVersion
		r.snapshots[i] = snapshot
		if snapshot.Reason == ttftDegradation || snapshot.Reason == probeTTFTDegradation {
			if r.latencyEvidence == nil {
				r.latencyEvidence = make(map[uint][]storage.HealthObservation)
			}
			r.latencyEvidence[target.ID] = evidence
		}
	}
	return nil
}

func (r *snapshotRefresh) publish(ctx context.Context, s *Service, transitions map[uint]*storage.HealthStateTransition) error {
	var planErr, gapErr error
	for i, target := range r.targets {
		// The original loop first consulted plans at the first bound target.
		// A failed plan read must not suppress earlier gap cancellations.
		if target.ProbePlanID != nil {
			planErr = r.planErr
		}
		snapshot := r.snapshots[i]
		if snapshot.State != storage.HealthStateUnknown || planErr == nil {
			if err := s.checkProbeGap(ctx, target, snapshot, r.plans, r.now); err != nil {
				gapErr = err
			}
		}
		s.publishSnapshotChange(ctx, target, snapshot, r.previous[target.ID], transitions[target.ID], r.latencyEvidence[target.ID])
	}
	return gapErr
}

func (s *Service) publishSnapshotChange(
	ctx context.Context, target storage.HealthTarget, snapshot storage.HealthSnapshot,
	previous *storage.HealthSnapshot, transition *storage.HealthStateTransition,
	decisionRows []storage.HealthObservation,
) {
	if s.events == nil {
		return
	}
	var eventType, summary string
	if transition != nil {
		eventType = "health.channel.state_changed"
		summary = fmt.Sprintf("%s 健康状态变为 %s", target.Name, snapshot.State)
	} else {
		// A retained circuit can switch from waiting for recovery to
		// confirmed failure without a state change. Do not synthesize a
		// state transition for strategy consumers or the history table.
		if previous == nil || previous.State != storage.HealthStateOpen || snapshot.State != storage.HealthStateOpen ||
			!waitingForRecovery(previous.Reason) || waitingForRecovery(snapshot.Reason) {
			return
		}
		eventType = "health.channel.fault_confirmed"
		summary = target.Name + " 熔断期间再次确认故障"
	}
	data := map[string]any{"target_id": target.ID, "downstream_id": target.DownstreamID, "upstream_channel_id": target.UpstreamChannelID, "to": snapshot.State, "reason": snapshot.Reason}
	if transition != nil {
		data["from"] = transition.FromState
	}
	severity := eventbus.SeverityInfo
	switch snapshot.State {
	case storage.HealthStateOpen:
		severity = eventbus.SeverityError
	case storage.HealthStateDegraded, storage.HealthStateUnknown:
		severity = eventbus.SeverityWarning
	}
	if snapshot.State == storage.HealthStateDegraded || snapshot.State == storage.HealthStateOpen {
		data["window_sec"] = target.EffectiveThresholds.EvaluationWindowSeconds
		data["request_count"] = snapshot.RequestCount
		data["failure_count"] = snapshot.FailureCount
		if snapshot.Reason == ttftDegradation || snapshot.Reason == probeTTFTDegradation {
			// The sparse-traffic fallback uses only its three probes.
			stats := summarizeRelevant(decisionRows)
			data["request_count"], data["failure_count"] = stats.RequestCount, stats.FailureCount
			if stats.TTFTP95MS != nil {
				data["ttft_p95_ms"] = *stats.TTFTP95MS
			}
			data["ttft_limit_ms"] = target.EffectiveThresholds.Degraded.TTFTEnterMS
			data["hold_sec"] = max(minTTFTHold, target.EffectiveThresholds.Degraded.EnterForSeconds)
			data["ttft_samples"], data["slow_samples"] = ttftCounts(decisionRows, target.EffectiveThresholds.Degraded.TTFTEnterMS)
		}
	}
	s.publish(ctx, eventbus.Event{Type: eventType, Source: "health", AggregateType: "downstream_channel", AggregateID: fmt.Sprint(target.DownstreamChannelID), Severity: severity, Summary: summary, Data: data})
}
