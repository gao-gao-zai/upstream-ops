package health

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

const probeMaxAttempts = 3

var probeRequestSequence atomic.Uint64

func (s *Service) backfillStaleTargets(ctx context.Context, targets []storage.HealthTarget, now time.Time, settings storage.HealthSettings) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	targets, err := s.applyProbePlans(targets)
	if err != nil {
		return err
	}
	dueTargets, err := s.dueBackfillTargets(ctx, targets, now, settings)
	if err != nil || len(dueTargets) == 0 {
		return err
	}
	return s.dispatchProbes(ctx, dueTargets, settings)
}

func (s *Service) dispatchProbes(ctx context.Context, dueTargets []storage.HealthTarget, settings storage.HealthSettings) error {
	// A persistence error stops dispatch and further refreshes. Drain the
	// completed attempts so other groups do not lose their usage records.
	dispatchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var firstErr, persistenceErr error
	var retry [][]storage.HealthObservation
	for outcome := range s.runBackfillProbes(dispatchCtx, dueTargets, settings) {
		if outcome.err != nil && !outcome.interrupted {
			if firstErr == nil {
				firstErr = outcome.err
			}
			if s.log != nil {
				s.log.Warn("health active backfill probe failed",
					"target_id", outcome.targets[0].ID, "target_count", len(outcome.targets),
					"err", connector.SanitizeHealthProbeError(outcome.err.Error()))
			}
		}
		if len(outcome.probes) == 0 {
			continue
		}
		if target := outcome.targets[0]; target.DemandProbePlanID != nil && !outcome.interrupted {
			// A revoked assignment may still have incurred a charge while the
			// supplier was responding. Preserve usage without a health verdict.
			ok, err := s.repo.WithContext(ctx).DemandProbeUsable(target.UpstreamChannelID, target.UpstreamKeyID, probeKey(target).request, s.now())
			outcome.interrupted = err != nil || !ok
		}
		rows := s.probeObservations(outcome)
		if _, err := s.repo.UpsertObservations(rows); err != nil {
			// A failed or ambiguous commit may still have populated GORM IDs.
			// Retry only by the original physical request's unique source key.
			for i := range rows {
				rows[i].ID = 0
			}
			retry = append(retry, rows)
			if persistenceErr == nil {
				persistenceErr = err
				cancel()
			}
			continue
		}
		if dispatchCtx.Err() == nil && !outcome.interrupted {
			if err := s.refreshSnapshots(dispatchCtx, s.now(), storage.SortedTargetIDs(outcome.targets)...); err != nil && ctx.Err() == nil {
				persistenceErr = err
				cancel()
			}
		}
	}
	if len(retry) != 0 {
		// One shared retry budget, after the other completed groups. Never
		// issue another supplier request, even after an ambiguous commit.
		retryCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer stop()
		repo := s.repo.WithContext(retryCtx)
		for _, rows := range retry {
			if _, err := repo.UpsertObservations(rows); err != nil {
				persistenceErr = errors.Join(persistenceErr, fmt.Errorf("retry probe observations: %w", err))
				if retryCtx.Err() != nil {
					break
				}
			}
		}
	}
	if persistenceErr != nil {
		return persistenceErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return firstErr
}

// Preserve physical request IDs for cost deduplication across targets. Only
// the last attempt of a completed group can change health. Parent cancellation
// is not a supplier failure, unlike a group's own timeout.
func (s *Service) probeObservations(outcome backfillProbeOutcome) []storage.HealthObservation {
	rows := make([]storage.HealthObservation, 0, len(outcome.targets)*len(outcome.probes))
	for _, target := range outcome.targets {
		for i, attempt := range outcome.probes {
			row := s.backfillObservation(target, attempt)
			if outcome.interrupted || i != len(outcome.probes)-1 {
				row.MatchConfidence = storage.ProbeRetryAttempt
			}
			rows = append(rows, row)
		}
	}
	return rows
}

func (s *Service) applyProbePlans(targets []storage.HealthTarget) ([]storage.HealthTarget, error) {
	plans, err := s.repo.ListProbePlans()
	if err != nil {
		return nil, err
	}
	byID := make(map[uint]storage.HealthProbePlan, len(plans))
	for _, plan := range plans {
		byID[plan.ID] = plan
	}
	out := make([]storage.HealthTarget, 0, len(targets))
	for _, target := range targets {
		if target.DemandProbePlanID != nil || target.DemandProbeGroup != "" {
			continue
		}
		if target.ProbePlanID == nil {
			out = append(out, target)
			continue
		}
		plan, ok := byID[*target.ProbePlanID]
		if !ok || !plan.Enabled {
			continue
		}
		target.AutoBackfillEnabled = true
		target.UpstreamChannelID = plan.UpstreamChannelID
		target.UpstreamChannelName = plan.UpstreamChannelName
		target.UpstreamKeyID = plan.UpstreamKeyID
		target.UpstreamKeyName = plan.UpstreamKeyName
		target.BackfillModel = plan.Model
		target.BackfillAPIFormat = plan.APIFormat
		target.ProbeMaxOutputTokens = plan.MaxOutputTokens
		target.ProbeReasoningEffort = plan.ReasoningEffort
		target.BackfillProbeGroup = ""
		out = append(out, target)
	}
	return out, nil
}

func (s *Service) dueBackfillTargets(ctx context.Context, targets []storage.HealthTarget, now time.Time, settings storage.HealthSettings) ([]storage.HealthTarget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	repo := s.repo.WithContext(ctx)
	eligible := make([]storage.HealthTarget, 0, len(targets))
	seen := make(map[uint]bool, len(targets))
	for _, target := range targets {
		if !seen[target.ID] && target.AutoBackfillEnabled && target.UpstreamChannelID > 0 && target.UpstreamKeyID > 0 &&
			strings.TrimSpace(target.BackfillModel) != "" && connector.ValidHealthProbeAPIFormat(target.BackfillAPIFormat) {
			seen[target.ID] = true
			eligible = append(eligible, target)
		}
	}
	if len(eligible) == 0 {
		return nil, nil
	}
	ids := storage.SortedTargetIDs(eligible)
	stateByTarget, err := repo.SnapshotStates(ids)
	if err != nil {
		return nil, err
	}
	latest, err := repo.LatestObservationTimes(ids)
	if err != nil {
		return nil, err
	}
	due := make([]storage.HealthTarget, 0)
	deadlines := make(map[uint]time.Time, len(eligible))
	roundDuration := s.probeRoundDuration(eligible, settings)
	for _, target := range eligible {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		latestTimes := latest[target.ID]
		nextDue := time.Time{}
		if latestTimes.Downstream != nil {
			nextDue = latestTimes.Downstream.Add(time.Duration(target.BackfillDelaySeconds) * time.Second)
		}
		state := stateByTarget[target.ID]
		if state == "" {
			state = storage.HealthStateUnknown
		}
		interval := storage.HealthBackfillIntervalSeconds(settings, state)
		if latestTimes.Upstream != nil {
			probeDue := latestTimes.Upstream.Add(time.Duration(interval) * time.Second)
			if probeDue.After(nextDue) {
				nextDue = probeDue
			}
		}
		lastEvidence := latestTimes.Upstream
		if latestTimes.Downstream != nil && (lastEvidence == nil || latestTimes.Downstream.After(*lastEvidence)) {
			lastEvidence = latestTimes.Downstream
		}
		if lastEvidence != nil {
			deadline := lastEvidence.Add(time.Duration(target.EffectiveThresholds.Unknown.StaleAfterSeconds) * time.Second)
			deadlines[target.ID] = deadline
			lead := time.Duration(target.PollIntervalSeconds)*time.Second + roundDuration
			refreshDue := deadline.Add(-lead)
			if refreshDue.Before(nextDue) {
				nextDue = refreshDue
			}
		}
		// Insufficient capacity must not cause an unlimited immediate re-probe
		// loop. Old evidence still expires when the deadline cannot be met.
		if latestTimes.Upstream != nil {
			minimumDue := latestTimes.Upstream.Add(time.Duration(storage.HealthBackfillIntervalMin) * time.Second)
			if nextDue.Before(minimumDue) {
				nextDue = minimumDue
			}
		}
		if now.Before(nextDue) {
			continue
		}
		due = append(due, target)
	}
	sort.SliceStable(due, func(i, j int) bool {
		left, right := deadlines[due[i].ID], deadlines[due[j].ID]
		if left.Equal(right) {
			return due[i].ID < due[j].ID
		}
		return left.Before(right)
	})
	return due, nil
}

type backfillProbeAttempt struct {
	requestID string
	result    *connector.HealthProbeResult
}

type backfillProbeOutcome struct {
	interrupted bool
	targets     []storage.HealthTarget
	probes      []backfillProbeAttempt
	err         error
}

func (s *Service) backfillObservation(target storage.HealthTarget, attempt backfillProbeAttempt) storage.HealthObservation {
	probe := attempt.result
	collectedAt := s.now()
	startedAt := probe.StartedAt
	if startedAt.IsZero() {
		startedAt = collectedAt
	}
	observation := storage.HealthObservation{
		TargetID: target.ID, Source: "upstream",
		SourceRecordID:      fmt.Sprintf("probe:%d:%s", target.ID, attempt.requestID),
		ProbeRequestID:      attempt.requestID,
		ProbePlanID:         target.ProbePlanID,
		DownstreamChannelID: target.DownstreamChannelID, UpstreamChannelID: target.UpstreamChannelID,
		UpstreamKeyID: target.UpstreamKeyID, ChannelName: target.Name, ModelName: target.BackfillModel,
		Success: probe.Success, StatusCode: probe.StatusCode, ErrorMessage: connector.SanitizeHealthProbeError(probe.ErrorMessage),
		StartedAt: startedAt, FirstTokenMS: probe.FirstTokenMS, TotalLatencyMS: probe.TotalLatencyMS,
		OutputDurationMS: probe.OutputDurationMS, PromptTokens: probe.PromptTokens,
		CompletionTokens: probe.CompletionTokens, ReconcileStatus: "complete",
		MatchConfidence: "active_probe", CollectedAt: collectedAt,
	}
	if !observation.Success {
		observation.ErrorClass = classifyError(observation.StatusCode, observation.ErrorMessage)
		observation.FailureOrigin = "upstream_probe"
		if probe.FailureOrigin == "probe_unavailable" || probe.FailureOrigin == "probe_key_invalid" {
			observation.FailureOrigin = probe.FailureOrigin
		}
	}
	calculateOutputSpeed(&observation)
	return observation
}

func (s *Service) probeWithRetry(ctx context.Context, target storage.HealthTarget, request connector.HealthProbeRequest) ([]backfillProbeAttempt, error) {
	return s.probeAttempts(ctx, target, request, nil)
}

func (s *Service) probeAttempts(ctx context.Context, target storage.HealthTarget, request connector.HealthProbeRequest, onRetry func([]backfillProbeAttempt)) ([]backfillProbeAttempt, error) {
	attempts := make([]backfillProbeAttempt, 0, probeMaxAttempts)
	var err error
	for attempt := 0; attempt < probeMaxAttempts; attempt++ {
		startedAt := s.now()
		if err := ctx.Err(); err != nil {
			return attempts, err
		}
		result, probeErr := s.upstream.ProbeAPIKey(ctx, target.UpstreamChannelID, target.UpstreamKeyID, request)
		err = probeErr
		requestID := fmt.Sprintf(
			"probe-request:%d:%d:%d:%d",
			target.UpstreamChannelID, target.UpstreamKeyID, startedAt.UnixNano(), probeRequestSequence.Add(1),
		)
		if result == nil {
			result = &connector.HealthProbeResult{
				StartedAt: startedAt,
				Success:   false,
			}
			if err == nil {
				result.ErrorMessage = "探测未返回结果"
			}
		}
		if err != nil {
			// Keep failure details local even when a connector reuses a result.
			failed := *result
			failed.Success = false
			if strings.TrimSpace(failed.ErrorMessage) == "" {
				failed.ErrorMessage = err.Error()
			}
			result = &failed
		}
		if errors.Is(err, connector.ErrHealthProbeUnavailable) {
			result.FailureOrigin = "probe_unavailable"
			result.ErrorMessage = connector.SanitizeHealthProbeError(err.Error())
		}
		attempts = append(attempts, backfillProbeAttempt{requestID: requestID, result: result})
		if request.SingleAttempt || err != nil || result.Success || !retryableProbeFailure(result) || attempt == probeMaxAttempts-1 {
			return attempts, err
		}
		if onRetry != nil {
			onRetry(attempts)
		}
		delay := 300 * time.Millisecond
		if attempt > 0 {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempts, ctx.Err()
		case <-timer.C:
		}
	}
	return attempts, err
}

func retryableProbeFailure(result *connector.HealthProbeResult) bool {
	if result == nil {
		return false
	}
	if result.FailureOrigin == "probe_unavailable" || result.FailureOrigin == "probe_key_invalid" {
		return false
	}
	switch result.StatusCode {
	case 0, 408, 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}
