package health

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

const probeMaxAttempts = 3

var probeRequestSequence atomic.Uint64

func (s *Service) backfillStaleTargets(ctx context.Context, targets []storage.HealthTarget, now time.Time, settings storage.HealthSettings) error {
	targets, err := s.applyProbePlans(targets)
	if err != nil {
		return err
	}
	dueTargets, err := s.dueBackfillTargets(ctx, targets, now, settings)
	if err != nil || len(dueTargets) == 0 {
		return err
	}

	var firstErr error
	for outcome := range s.runBackfillProbes(ctx, dueTargets, settings) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if outcome.err != nil {
			if firstErr == nil {
				firstErr = outcome.err
			}
			if s.log != nil {
				s.log.Warn(
					"health active backfill probe failed",
					"target_id", outcome.targets[0].ID,
					"target_count", len(outcome.targets),
					"err", outcome.err,
				)
			}
			if len(outcome.probes) == 0 {
				continue
			}
			lastProbe := outcome.probes[len(outcome.probes)-1].result
			lastProbe.Success = false
			if strings.TrimSpace(lastProbe.ErrorMessage) == "" {
				lastProbe.ErrorMessage = outcome.err.Error()
			}
		}
		for _, target := range outcome.targets {
			// Each target gets one verdict per scheduled probe. Keep every
			// physical attempt for cost accounting, including failed retries.
			rows := make([]storage.HealthObservation, 0, len(outcome.probes))
			for i, attempt := range outcome.probes {
				if attempt.result == nil {
					continue
				}
				row := s.backfillObservation(target, attempt)
				if i != len(outcome.probes)-1 {
					row.MatchConfidence = storage.ProbeRetryAttempt
				}
				rows = append(rows, row)
			}
			if _, err := s.repo.UpsertObservations(rows); err != nil {
				return err
			}
		}
		if err := s.refreshSnapshots(ctx, s.now(), storage.SortedTargetIDs(outcome.targets)...); err != nil {
			return err
		}
	}
	return firstErr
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
	snapshots, err := s.repo.ListSnapshots()
	if err != nil {
		return nil, err
	}
	stateByTarget := make(map[uint]storage.HealthState, len(snapshots))
	for _, snapshot := range snapshots {
		stateByTarget[snapshot.TargetID] = snapshot.State
	}
	eligible := make([]storage.HealthTarget, 0, len(targets))
	for _, target := range targets {
		if target.AutoBackfillEnabled && target.UpstreamChannelID > 0 && target.UpstreamKeyID > 0 &&
			strings.TrimSpace(target.BackfillModel) != "" && connector.ValidHealthProbeAPIFormat(target.BackfillAPIFormat) {
			eligible = append(eligible, target)
		}
	}
	if len(eligible) == 0 {
		return nil, nil
	}
	latest, err := s.repo.LatestObservationTimes(storage.SortedTargetIDs(eligible))
	if err != nil {
		return nil, err
	}
	due := make([]storage.HealthTarget, 0)
	deadlines := make(map[uint]time.Time, len(eligible))
	// Budget physical probe groups, preserving shared-plan deduplication. The
	// per-group timeout already includes retries; do not multiply it by attempts.
	waves := (len(groupBackfillProbeTargets(eligible)) + s.activeProbeConcurrency(settings) - 1) / s.activeProbeConcurrency(settings)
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
			lead := time.Duration(target.PollIntervalSeconds)*time.Second + time.Duration(waves)*s.activeProbeTimeout(settings)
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

type backfillProbeKey struct {
	probePlanID       uint
	upstreamChannelID uint
	upstreamKeyID     int64
	model             string
	apiFormat         string
	manualGroup       string
	isolatedTargetID  uint
}

type backfillProbeGroup struct {
	key     backfillProbeKey
	targets []storage.HealthTarget
}

type backfillProbeAttempt struct {
	requestID string
	result    *connector.HealthProbeResult
}

type backfillProbeOutcome struct {
	targets []storage.HealthTarget
	probes  []backfillProbeAttempt
	err     error
}

func groupBackfillProbeTargets(targets []storage.HealthTarget) []backfillProbeGroup {
	groups := make([]backfillProbeGroup, 0, len(targets))
	groupIndex := make(map[backfillProbeKey]int, len(targets))
	for _, target := range targets {
		manualGroup := strings.TrimSpace(target.BackfillProbeGroup)
		key := backfillProbeKey{
			upstreamChannelID: target.UpstreamChannelID,
			upstreamKeyID:     target.UpstreamKeyID,
			model:             strings.TrimSpace(target.BackfillModel),
			apiFormat:         strings.TrimSpace(target.BackfillAPIFormat),
			manualGroup:       manualGroup,
		}
		if target.ProbePlanID != nil {
			key.probePlanID = *target.ProbePlanID
			key.manualGroup = ""
		} else if manualGroup == "" {
			key.isolatedTargetID = target.ID
		}
		if index, ok := groupIndex[key]; ok {
			groups[index].targets = append(groups[index].targets, target)
			continue
		}
		groupIndex[key] = len(groups)
		groups = append(groups, backfillProbeGroup{
			key:     key,
			targets: []storage.HealthTarget{target},
		})
	}
	return groups
}

func (s *Service) runBackfillProbes(ctx context.Context, targets []storage.HealthTarget, settings storage.HealthSettings) <-chan backfillProbeOutcome {
	groups := groupBackfillProbeTargets(targets)
	results := make(chan backfillProbeOutcome, len(groups))
	jobs := make(chan backfillProbeGroup)
	workerCount := s.activeProbeConcurrency(settings)
	if workerCount > len(groups) {
		workerCount = len(groups)
	}

	var workers sync.WaitGroup
	workers.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go func() {
			defer workers.Done()
			for group := range jobs {
				if ctx.Err() != nil {
					return
				}
				target := group.targets[0]
				probeCtx, cancel := context.WithTimeout(ctx, s.activeProbeTimeout(settings))
				probes, err := s.probeWithRetry(probeCtx, target, connector.HealthProbeRequest{
					Model: group.key.model, APIFormat: group.key.apiFormat,
					MaxOutputTokens: target.ProbeMaxOutputTokens, ReasoningEffort: target.ProbeReasoningEffort,
				})
				cancel()
				select {
				case results <- backfillProbeOutcome{targets: group.targets, probes: probes, err: err}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		defer close(jobs)
		for _, group := range groups {
			select {
			case jobs <- group:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		workers.Wait()
		close(results)
	}()
	return results
}

func (s *Service) activeProbeConcurrency(settings storage.HealthSettings) int {
	if s.probeConcurrency > 0 {
		return s.probeConcurrency
	}
	if settings.ProbeConcurrency > 0 {
		return settings.ProbeConcurrency
	}
	return storage.DefaultHealthProbeConcurrency
}

func (s *Service) activeProbeTimeout(settings storage.HealthSettings) time.Duration {
	if s.probeTimeout > 0 {
		return s.probeTimeout
	}
	if settings.ProbeTimeoutSeconds > 0 {
		return time.Duration(settings.ProbeTimeoutSeconds) * time.Second
	}
	return time.Duration(storage.DefaultHealthProbeTimeout) * time.Second
}

func (s *Service) activeCollectTimeout(settings storage.HealthSettings) time.Duration {
	if s.collectTimeout > 0 {
		return s.collectTimeout
	}
	if settings.CollectTimeoutSeconds > 0 {
		return time.Duration(settings.CollectTimeoutSeconds) * time.Second
	}
	return time.Duration(storage.DefaultHealthCollectTimeout) * time.Second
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
	attempts := make([]backfillProbeAttempt, 0, probeMaxAttempts)
	var err error
	for attempt := 0; attempt < probeMaxAttempts; attempt++ {
		startedAt := s.now()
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
			if err != nil {
				result.ErrorMessage = err.Error()
			} else {
				result.ErrorMessage = "探测未返回结果"
			}
		}
		if errors.Is(err, connector.ErrHealthProbeUnavailable) {
			result.FailureOrigin = "probe_unavailable"
			result.ErrorMessage = connector.SanitizeHealthProbeError(err.Error())
		}
		attempts = append(attempts, backfillProbeAttempt{requestID: requestID, result: result})
		if err != nil || result == nil || result.Success || !retryableProbeFailure(result) || attempt == probeMaxAttempts-1 {
			return attempts, err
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
