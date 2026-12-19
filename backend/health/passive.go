package health

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
)

func observationFromDownstream(target storage.HealthTarget, entry downstream.HealthLog, collectedAt time.Time) storage.HealthObservation {
	success := entry.Type == 2
	if entry.HealthOutcome != "" {
		success = entry.HealthOutcome == "success"
	}
	reconcileStatus := "complete"
	if success && (entry.PromptTokens == 0 || entry.CompletionTokens == 0) {
		reconcileStatus = "pending"
	} else if !success {
		reconcileStatus = "not_applicable"
	}
	if entry.HealthOutcome != "" && !entry.TextMetrics {
		reconcileStatus = "not_applicable"
	}
	observation := storage.HealthObservation{
		TargetID: target.ID, Source: "downstream", SourceRecordID: strconv.FormatInt(entry.ID, 10),
		RequestID: entry.RequestID, DownstreamChannelID: target.DownstreamChannelID,
		DownstreamGroup:   strings.TrimSpace(entry.GroupName),
		UpstreamChannelID: target.UpstreamChannelID, UpstreamKeyID: target.UpstreamKeyID,
		ChannelName: target.Name, ModelName: entry.ModelName, Success: success,
		StatusCode: entry.StatusCode, ErrorMessage: strings.TrimSpace(entry.Content),
		StartedAt: entry.CreatedAt, FirstTokenMS: entry.FirstTokenMS, TotalLatencyMS: entry.TotalLatencyMS,
		ReconcileStatus: reconcileStatus, CollectedAt: collectedAt,
	}
	if entry.PromptTokens > 0 {
		value := entry.PromptTokens
		observation.PromptTokens = &value
	}
	if entry.CompletionTokens > 0 {
		value := entry.CompletionTokens
		observation.CompletionTokens = &value
	}
	if entry.CacheTokens > 0 {
		value := entry.CacheTokens
		observation.CacheTokens = &value
	}
	if !success {
		observation.ErrorClass = classifyError(entry.StatusCode, entry.Content)
		if entry.ErrorClass != "" {
			observation.ErrorClass = entry.ErrorClass
		}
		observation.FailureOrigin = classifyFailureOrigin(entry.StatusCode, observation.ErrorClass)
	}
	calculateOutputSpeed(&observation)
	if entry.HealthOutcome != "" {
		// Persist health exclusions using the existing origin discriminator.
		// Unknown/ambiguous outcomes do not enter success/failure rates.
		if entry.HealthOutcome == "unknown" || entry.HealthOutcome == "ignored" {
			observation.FailureOrigin = entry.HealthOutcome + "_outcome"
			if entry.HealthOutcome == "ignored" && (entry.Type == 5 || entry.StatusCode >= 400) {
				// A health-filtered client/business error is still a known failed
				// business request. Keep it in actual availability, not health.
				observation.FailureOrigin = "health_ignored_failure"
			}
			observation.ReconcileStatus = "not_applicable"
		}
		if !entry.TextMetrics || !success {
			observation.OutputTPS = nil
			observation.OutputDurationMS = nil
			observation.OutputTPSEstimated = false
		} else if entry.GenerationMS != nil && *entry.GenerationMS > 0 && entry.CompletionTokens > 0 {
			observation.OutputDurationMS = entry.GenerationMS
			value := float64(entry.CompletionTokens) * 1000 / float64(*entry.GenerationMS)
			observation.OutputTPS = &value
			observation.OutputTPSEstimated = false
		}
	}
	return observation
}

// IngestNativeLogs is passive: no probes, supplier usage reads or cost refresh.
// Existing upserts make a replay after a crash safe, including snapshot refresh.
func (s *Service) IngestNativeLogs(ctx context.Context, logs []downstream.HealthLog) error {
	if len(logs) > 128 {
		return errors.New("native health batch exceeds limit")
	}
	s.ingestMu.Lock()
	defer s.ingestMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	item, err := s.downstream.Get()
	if err != nil {
		return err
	}
	if !item.Enabled {
		return nil
	}
	if s.now().Sub(s.nativeLastSync) > 30*time.Second {
		if err := s.SyncTargets(ctx); err != nil {
			return err
		}
		s.nativeLastSync = s.now()
	}
	repo := s.repo.WithContext(ctx)
	channelIDs := make([]int64, 0, len(logs))
	for _, entry := range logs {
		channelIDs = append(channelIDs, entry.ChannelID)
	}
	targets, err := repo.LiveTargetsByChannels(item.ID, channelIDs)
	if err != nil {
		return err
	}
	byChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		byChannel[target.DownstreamChannelID] = target
	}
	now := s.now()
	rows := make([]storage.HealthObservation, 0, len(logs))
	for _, entry := range logs {
		if target, ok := byChannel[entry.ChannelID]; ok {
			rows = append(rows, observationFromDownstream(target, entry, now))
		}
	}
	if _, err := repo.UpsertObservations(rows); err != nil {
		return err
	}
	// Replays can correct old evidence without inserting a row. Other
	// targets can also expire or finish a pending transition on this tick.
	return s.refreshSnapshots(ctx, now)
}
