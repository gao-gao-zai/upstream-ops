package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const (
	evaluationWindow         = 5 * time.Minute
	recoveryWindow           = 10 * time.Minute
	initialLookback          = time.Hour
	matchWindow              = 2 * time.Minute
	minimumStatisticalSample = 20
	probeMaxAttempts         = 3
)

type downstreamSource interface {
	Get() (*storage.Downstream, error)
	ListChannels(ctx context.Context) ([]downstream.RemoteChannel, error)
	HealthLogs(ctx context.Context, start, end time.Time) ([]downstream.HealthLog, error)
}

type upstreamUsageSource interface {
	GetMarginUsage(ctx context.Context, channelID uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
	ProbeAPIKey(ctx context.Context, channelID uint, keyID int64, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error)
}

type Service struct {
	repo       *storage.Health
	downstream downstreamSource
	upstream   upstreamUsageSource
	events     eventbus.Publisher
	log        *slog.Logger
	mu         sync.Mutex
}

func NewService(repo *storage.Health, downstreamSvc downstreamSource, upstream upstreamUsageSource, log *slog.Logger) *Service {
	return &Service{repo: repo, downstream: downstreamSvc, upstream: upstream, log: log}
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) {
	if s.events != nil {
		_ = s.events.Publish(ctx, event)
	}
}

func (s *Service) SyncTargets(ctx context.Context) error {
	item, err := s.downstream.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	channels, err := s.downstream.ListChannels(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	targets := make([]storage.HealthTarget, 0, len(channels))
	for _, channel := range channels {
		groups := channel.Groups
		if len(groups) == 0 && strings.TrimSpace(channel.Group) != "" {
			groups = []string{channel.Group}
		}
		target := storage.HealthTarget{
			DownstreamID: item.ID, DownstreamChannelID: channel.ID, Name: channel.Name,
			RemoteStatus: channel.Status, Enabled: channel.Binding != nil && channel.Status == 1,
			DownstreamGroups: storage.EncodeHealthTargetGroups(groups),
			LastSeenAt:       now,
		}
		if channel.Binding != nil {
			target.UpstreamChannelID = channel.Binding.UpstreamChannelID
			target.UpstreamChannelName = channel.Binding.UpstreamChannelName
			target.UpstreamKeyID = channel.Binding.UpstreamKeyID
			target.UpstreamKeyName = channel.Binding.UpstreamKeyName
			target.UpstreamGroup = channel.Binding.UpstreamKeyGroup
		}
		targets = append(targets, target)
	}
	return s.repo.SyncTargets(item.ID, targets, now)
}

func (s *Service) Collect(ctx context.Context) error {
	return s.collect(ctx, false)
}

func (s *Service) CollectNow(ctx context.Context) error {
	return s.collect(ctx, true)
}

func (s *Service) collect(ctx context.Context, force bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.SyncTargets(ctx); err != nil {
		return fmt.Errorf("同步健康监控渠道: %w", err)
	}
	item, err := s.downstream.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !item.Enabled {
		return nil
	}
	settings, err := s.repo.Settings()
	if err != nil {
		return err
	}
	targets, err := s.repo.EnabledTargets()
	if err != nil || len(targets) == 0 {
		return err
	}
	now := time.Now()
	collectTargets := targets
	if !force {
		collectTargets = selectDueTargets(targets, *settings, now)
	}
	if len(collectTargets) == 0 {
		if err := s.reconcilePending(ctx, targets, now); err != nil && s.log != nil {
			s.log.Warn("health upstream reconciliation failed", "err", err)
		}
		if err := s.backfillStaleTargets(ctx, targets, now); err != nil && s.log != nil {
			s.log.Warn("health stale target backfill failed", "err", err)
		}
		return s.refreshSnapshots(ctx, now)
	}
	targetByChannel := make(map[int64]storage.HealthTarget, len(collectTargets))
	for _, target := range collectTargets {
		targetByChannel[target.DownstreamChannelID] = target
	}
	start, err := s.repo.CollectionStart(item.ID, now.Add(-initialLookback))
	if err != nil {
		return err
	}
	if start.Before(now.Add(-24 * time.Hour)) {
		start = now.Add(-24 * time.Hour)
	}
	for _, target := range collectTargets {
		if target.LastCollectedAt == nil {
			start = now.Add(-initialLookback)
			break
		}
		candidate := target.LastCollectedAt.Add(-matchWindow)
		if candidate.Before(start) {
			start = candidate
		}
	}
	logs, err := s.downstream.HealthLogs(ctx, start, now)
	if err != nil {
		return err
	}
	observations := make([]storage.HealthObservation, 0, len(logs))
	for _, entry := range logs {
		target, ok := targetByChannel[entry.ChannelID]
		if !ok {
			continue
		}
		observations = append(observations, observationFromDownstream(target, entry, now))
	}
	inserted, err := s.repo.UpsertObservations(observations)
	if err != nil {
		return err
	}
	dueIDs := storage.SortedTargetIDs(collectTargets)
	if err := s.repo.MarkTargetsCollected(dueIDs, now); err != nil {
		return err
	}
	if err := s.reconcilePending(ctx, targets, now); err != nil && s.log != nil {
		s.log.Warn("health upstream reconciliation failed", "err", err)
	}
	if err := s.backfillStaleTargets(ctx, targets, now); err != nil && s.log != nil {
		s.log.Warn("health stale target backfill failed", "err", err)
	}
	if err := s.refreshSnapshots(ctx, now); err != nil {
		return err
	}
	s.publish(ctx, eventbus.Event{
		Type: "health.collect.completed", Source: "health", Summary: "渠道健康采集完成",
		Data: map[string]any{"channels": len(collectTargets), "remote_logs": len(logs), "inserted": inserted},
	})
	return nil
}

func selectDueTargets(targets []storage.HealthTarget, settings storage.HealthSettings, now time.Time) []storage.HealthTarget {
	out := make([]storage.HealthTarget, 0, len(targets))
	for _, target := range targets {
		interval := target.PollIntervalSeconds
		if interval <= 0 {
			interval = settings.PollIntervalSeconds
		}
		if target.LastCollectedAt == nil || now.Sub(*target.LastCollectedAt) >= time.Duration(interval)*time.Second {
			out = append(out, target)
		}
	}
	return out
}

func observationFromDownstream(target storage.HealthTarget, entry downstream.HealthLog, collectedAt time.Time) storage.HealthObservation {
	success := entry.Type == 2
	reconcileStatus := "complete"
	if success && (entry.PromptTokens == 0 || entry.CompletionTokens == 0) {
		reconcileStatus = "pending"
	} else if !success {
		reconcileStatus = "not_applicable"
	}
	observation := storage.HealthObservation{
		TargetID: target.ID, Source: "downstream", SourceRecordID: strconv.FormatInt(entry.ID, 10),
		RequestID: entry.RequestID, DownstreamChannelID: target.DownstreamChannelID,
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
		observation.FailureOrigin = classifyFailureOrigin(entry.StatusCode, observation.ErrorClass)
	}
	calculateOutputSpeed(&observation)
	return observation
}

func classifyFailureOrigin(status int, errorClass string) string {
	switch {
	case errorClass == "client_cancelled":
		return "downstream_client"
	case status == 400 || status == 404 || status == 422:
		return "downstream_client"
	case status == 401 || status == 403:
		return "downstream_auth"
	case status == 429 || errorClass == "rate_limited":
		return "rate_limit_ambiguous"
	default:
		return "upstream_or_network"
	}
}

func healthRelevantObservation(observation storage.HealthObservation) bool {
	switch observationFailureOrigin(observation) {
	case "downstream_client", "downstream_auth", "rate_limit_ambiguous":
		return false
	default:
		return true
	}
}

func observationFailureOrigin(observation storage.HealthObservation) string {
	if strings.TrimSpace(observation.FailureOrigin) != "" {
		return observation.FailureOrigin
	}
	if observation.Source == "downstream" && !observation.Success {
		return classifyFailureOrigin(observation.StatusCode, observation.ErrorClass)
	}
	return ""
}

func classifyError(status int, message string) string {
	text := strings.ToLower(message)
	switch {
	case status == 401 || status == 403 || strings.Contains(text, "unauthorized") || strings.Contains(text, "authentication"):
		return "authentication"
	case status == 429 || strings.Contains(text, "rate limit") || strings.Contains(text, "too many requests"):
		return "rate_limited"
	case strings.Contains(text, "quota") || strings.Contains(text, "余额") || strings.Contains(text, "额度"):
		return "quota_exhausted"
	case status == 408 || status == 504 || status == 524 || strings.Contains(text, "timeout") || strings.Contains(text, "timed out"):
		return "timeout"
	case status >= 500:
		return "upstream_5xx"
	case strings.Contains(text, "cancel"):
		return "client_cancelled"
	case strings.Contains(text, "network") || strings.Contains(text, "connection"):
		return "network"
	default:
		return "unknown"
	}
}

func calculateOutputSpeed(observation *storage.HealthObservation) {
	if observation.CompletionTokens == nil || *observation.CompletionTokens <= 0 ||
		observation.TotalLatencyMS == nil || *observation.TotalLatencyMS <= 0 {
		return
	}
	duration := *observation.TotalLatencyMS
	if observation.OutputDurationMS != nil && *observation.OutputDurationMS > 0 {
		duration = *observation.OutputDurationMS
	} else {
		observation.OutputDurationMS = &duration
	}
	value := float64(*observation.CompletionTokens) / (float64(duration) / 1000)
	observation.OutputTPS = &value
	observation.OutputTPSEstimated = true
}

func (s *Service) reconcilePending(ctx context.Context, targets []storage.HealthTarget, now time.Time) error {
	pending, err := s.repo.PendingObservations(now.Add(-30*time.Second), 200)
	if err != nil || len(pending) == 0 {
		return err
	}
	targetByID := make(map[uint]storage.HealthTarget, len(targets))
	for _, target := range targets {
		targetByID[target.ID] = target
	}
	shared, err := s.sharedKeyCounts(targets)
	if err != nil {
		return err
	}
	grouped := make(map[uint][]storage.HealthObservation)
	for _, observation := range pending {
		target, ok := targetByID[observation.TargetID]
		if !ok || !target.AutoBackfillEnabled ||
			observation.StartedAt.After(now.Add(-time.Duration(target.BackfillDelaySeconds)*time.Second)) {
			continue
		}
		if !observation.Success || !healthRelevantObservation(observation) {
			observation.ReconcileStatus = "not_applicable"
			if err := s.repo.SaveObservation(&observation); err != nil {
				return err
			}
			continue
		}
		grouped[target.ID] = append(grouped[target.ID], observation)
	}
	for targetID, items := range grouped {
		target := targetByID[targetID]
		if target.UpstreamChannelID == 0 || target.UpstreamKeyID == 0 {
			if err := s.finishUnmatched(items, "unavailable", now); err != nil {
				return err
			}
			continue
		}
		if shared[[2]int64{int64(target.UpstreamChannelID), target.UpstreamKeyID}] > 1 {
			if err := s.finishUnmatched(items, "ambiguous", now); err != nil {
				return err
			}
			continue
		}
		start, end := items[0].StartedAt, items[0].StartedAt
		for _, item := range items[1:] {
			if item.StartedAt.Before(start) {
				start = item.StartedAt
			}
			if item.StartedAt.After(end) {
				end = item.StartedAt
			}
		}
		usage, usageErr := s.upstream.GetMarginUsage(ctx, target.UpstreamChannelID, connector.MarginUsageQuery{
			Start: start.Add(-matchWindow), End: end.Add(matchWindow), KeyID: target.UpstreamKeyID,
		})
		if usageErr != nil {
			return usageErr
		}
		records := []connector.MarginUsageRecord(nil)
		if usage != nil {
			records = usage.Records
		}
		used := make(map[int64]struct{})
		for i := range items {
			match := closestUsageRecord(items[i], records, used)
			if match == nil {
				items[i].ReconcileAttempts++
				if items[i].ReconcileAttempts >= 3 {
					items[i].ReconcileStatus = "not_found"
					reconciledAt := now
					items[i].ReconciledAt = &reconciledAt
				}
				if err := s.repo.SaveObservation(&items[i]); err != nil {
					return err
				}
				continue
			}
			used[match.RemoteID] = struct{}{}
			mergeUpstreamRecord(&items[i], *match, now)
			if err := s.repo.SaveObservation(&items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) finishUnmatched(items []storage.HealthObservation, status string, now time.Time) error {
	for i := range items {
		items[i].ReconcileStatus = status
		items[i].MatchConfidence = status
		items[i].ReconcileAttempts++
		items[i].ReconciledAt = &now
		if err := s.repo.SaveObservation(&items[i]); err != nil {
			return err
		}
	}
	return nil
}

func closestUsageRecord(observation storage.HealthObservation, records []connector.MarginUsageRecord, used map[int64]struct{}) *connector.MarginUsageRecord {
	var best *connector.MarginUsageRecord
	bestDistance := matchWindow + time.Second
	for i := range records {
		record := records[i]
		if _, ok := used[record.RemoteID]; ok {
			continue
		}
		if observation.ModelName != "" && record.ModelName != "" && !strings.EqualFold(observation.ModelName, record.ModelName) {
			continue
		}
		distance := record.CreatedAt.Sub(observation.StartedAt)
		if distance < 0 {
			distance = -distance
		}
		if distance <= matchWindow && distance < bestDistance {
			copy := record
			best = &copy
			bestDistance = distance
		}
	}
	return best
}

func mergeUpstreamRecord(observation *storage.HealthObservation, record connector.MarginUsageRecord, now time.Time) {
	observation.UpstreamRecordID = record.RemoteID
	if observation.ModelName == "" {
		observation.ModelName = record.ModelName
	}
	if observation.PromptTokens == nil && record.PromptTokens > 0 {
		value := record.PromptTokens
		observation.PromptTokens = &value
	}
	if observation.CompletionTokens == nil && record.CompletionTokens > 0 {
		value := record.CompletionTokens
		observation.CompletionTokens = &value
	}
	if observation.CacheTokens == nil && record.CacheTokens > 0 {
		value := record.CacheTokens
		observation.CacheTokens = &value
	}
	observation.ReconcileStatus = "matched"
	observation.MatchConfidence = "probable"
	observation.ReconcileAttempts++
	observation.ReconciledAt = &now
	calculateOutputSpeed(observation)
}

func (s *Service) backfillStaleTargets(ctx context.Context, targets []storage.HealthTarget, now time.Time) error {
	var firstErr error
	for _, target := range targets {
		if !target.AutoBackfillEnabled || target.UpstreamChannelID == 0 || target.UpstreamKeyID == 0 ||
			strings.TrimSpace(target.BackfillModel) == "" ||
			!connector.ValidHealthProbeAPIFormat(target.BackfillAPIFormat) {
			continue
		}
		latestDownstream, latestErr := s.repo.LatestObservation(target.ID, "downstream")
		if latestErr == nil && latestDownstream.StartedAt.After(now.Add(-time.Duration(target.BackfillDelaySeconds)*time.Second)) {
			continue
		}
		if latestErr != nil && !errors.Is(latestErr, gorm.ErrRecordNotFound) {
			return latestErr
		}
		interval := target.PollIntervalSeconds
		if interval <= 0 {
			interval = 30
		}
		latestUpstream, latestUpstreamErr := s.repo.LatestObservation(target.ID, "upstream")
		if latestUpstreamErr == nil && latestUpstream.StartedAt.After(now.Add(-time.Duration(interval)*time.Second)) {
			continue
		}
		if latestUpstreamErr != nil && !errors.Is(latestUpstreamErr, gorm.ErrRecordNotFound) {
			return latestUpstreamErr
		}
		probe, probeErr := s.probeWithRetry(ctx, target, connector.HealthProbeRequest{
			Model: target.BackfillModel, APIFormat: target.BackfillAPIFormat,
		})
		if probeErr != nil {
			if firstErr == nil {
				firstErr = probeErr
			}
			if s.log != nil {
				s.log.Warn("health active backfill probe failed", "target_id", target.ID, "err", probeErr)
			}
			continue
		}
		if probe == nil {
			continue
		}
		startedAt := probe.StartedAt
		if startedAt.IsZero() {
			startedAt = now
		}
		observation := storage.HealthObservation{
			TargetID: target.ID, Source: "upstream",
			SourceRecordID:      fmt.Sprintf("probe:%d", startedAt.UnixNano()),
			DownstreamChannelID: target.DownstreamChannelID, UpstreamChannelID: target.UpstreamChannelID,
			UpstreamKeyID: target.UpstreamKeyID, ChannelName: target.Name, ModelName: target.BackfillModel,
			Success: probe.Success, StatusCode: probe.StatusCode, ErrorMessage: strings.TrimSpace(probe.ErrorMessage),
			StartedAt: startedAt, FirstTokenMS: probe.FirstTokenMS, TotalLatencyMS: probe.TotalLatencyMS,
			OutputDurationMS: probe.OutputDurationMS, PromptTokens: probe.PromptTokens,
			CompletionTokens: probe.CompletionTokens, ReconcileStatus: "complete",
			MatchConfidence: "active_probe", CollectedAt: now,
		}
		if !observation.Success {
			observation.ErrorClass = classifyError(observation.StatusCode, observation.ErrorMessage)
			observation.FailureOrigin = "upstream_probe"
		}
		calculateOutputSpeed(&observation)
		if _, err := s.repo.UpsertObservations([]storage.HealthObservation{observation}); err != nil {
			return err
		}
	}
	return firstErr
}

func (s *Service) probeWithRetry(ctx context.Context, target storage.HealthTarget, request connector.HealthProbeRequest) (*connector.HealthProbeResult, error) {
	var result *connector.HealthProbeResult
	var err error
	for attempt := 0; attempt < probeMaxAttempts; attempt++ {
		result, err = s.upstream.ProbeAPIKey(ctx, target.UpstreamChannelID, target.UpstreamKeyID, request)
		if err != nil || result == nil || result.Success || !retryableProbeFailure(result) || attempt == probeMaxAttempts-1 {
			return result, err
		}
		delay := 300 * time.Millisecond
		if attempt > 0 {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return result, ctx.Err()
		case <-timer.C:
		}
	}
	return result, err
}

func retryableProbeFailure(result *connector.HealthProbeResult) bool {
	if result == nil {
		return false
	}
	switch result.StatusCode {
	case 0, 408, 429, 500, 502, 503, 504:
		return true
	default:
		return false
	}
}

func (s *Service) sharedKeyCounts(targets []storage.HealthTarget) (map[[2]int64]int, error) {
	counts := make(map[[2]int64]int)
	if len(targets) == 0 {
		return counts, nil
	}
	for _, target := range targets {
		if target.UpstreamChannelID > 0 && target.UpstreamKeyID > 0 {
			counts[[2]int64{int64(target.UpstreamChannelID), target.UpstreamKeyID}]++
		}
	}
	return counts, nil
}

func (s *Service) refreshSnapshots(ctx context.Context, now time.Time) error {
	targets, err := s.repo.ListTargets(true)
	if err != nil {
		return err
	}
	start := now.Add(-evaluationWindow)
	observations, err := s.repo.Observations(storage.SortedTargetIDs(targets), start, now.Add(time.Second))
	if err != nil {
		return err
	}
	byTarget := make(map[uint][]storage.HealthObservation)
	for _, observation := range observations {
		byTarget[observation.TargetID] = append(byTarget[observation.TargetID], observation)
	}
	for _, target := range targets {
		previous, _ := s.repo.Snapshot(target.ID)
		snapshot := evaluateTarget(target, byTarget[target.ID], previous, start, now)
		transition, err := s.repo.SaveSnapshot(&snapshot)
		if err != nil {
			return err
		}
		if transition != nil {
			severity := eventbus.SeverityInfo
			if transition.ToState == storage.HealthStateOpen {
				severity = eventbus.SeverityError
			} else if transition.ToState == storage.HealthStateDegraded || transition.ToState == storage.HealthStateUnknown {
				severity = eventbus.SeverityWarning
			}
			s.publish(ctx, eventbus.Event{
				Type: "health.channel.state_changed", Source: "health", AggregateType: "downstream_channel",
				AggregateID: fmt.Sprint(target.DownstreamChannelID), Severity: severity,
				Summary: fmt.Sprintf("%s 健康状态变为 %s", target.Name, transition.ToState),
				Data:    map[string]any{"target_id": target.ID, "from": transition.FromState, "to": transition.ToState, "reason": transition.Reason},
			})
		}
	}
	return nil
}

func evaluateTarget(target storage.HealthTarget, observations []storage.HealthObservation, previous *storage.HealthSnapshot, start, now time.Time) storage.HealthSnapshot {
	snapshot := storage.HealthSnapshot{
		TargetID: target.ID, State: storage.HealthStateUnknown, Reason: "暂无下游请求数据",
		StateSince: now, WindowStart: start, WindowEnd: now, EvaluatedAt: now,
	}
	if !target.Enabled || target.RetiredAt != nil || target.RemoteStatus != 1 {
		snapshot.State = storage.HealthStateManualOff
		snapshot.Reason = "渠道未启用或已退出当前配置"
		return snapshot
	}
	downstreamObservations := filterSource(observations, "downstream")
	upstreamObservations := filterSource(observations, "upstream")
	snapshot.DownstreamCount = len(downstreamObservations)
	snapshot.UpstreamCount = len(upstreamObservations)
	downstreamObservations = filterHealthRelevant(downstreamObservations)
	if len(downstreamObservations) == 0 {
		if len(upstreamObservations) > 0 {
			latest := upstreamObservations[len(upstreamObservations)-1].StartedAt
			snapshot.ObservedAt = &latest
			snapshot.Reason = "仅有上游补全数据，无法确认下游链路"
		}
		return snapshot
	}
	metrics := summarize(downstreamObservations)
	applyMetrics(&snapshot, metrics)
	latest := downstreamObservations[len(downstreamObservations)-1].StartedAt
	snapshot.ObservedAt = &latest
	if latest.Before(now.Add(-time.Duration(target.StaleAfterSeconds) * time.Second)) {
		snapshot.State = storage.HealthStateUnknown
		snapshot.Reason = "下游数据已过期"
		return snapshot
	}
	candidate, reason := storage.HealthStateHealthy, "近期请求表现正常"
	if len(downstreamObservations) >= 3 {
		last := downstreamObservations[len(downstreamObservations)-3:]
		if !last[0].Success && !last[1].Success && !last[2].Success {
			candidate, reason = storage.HealthStateOpen, "连续三次请求失败"
		}
	}
	if len(downstreamObservations) >= 2 {
		last := downstreamObservations[len(downstreamObservations)-2:]
		if !last[0].Success && !last[1].Success &&
			last[0].ErrorClass == last[1].ErrorClass &&
			(last[1].ErrorClass == "authentication" || last[1].ErrorClass == "quota_exhausted") {
			candidate, reason = storage.HealthStateOpen, "连续两次鉴权失败或额度耗尽"
		}
	}
	if metrics.RequestCount >= minimumStatisticalSample && metrics.ConservativeAvailability != nil && *metrics.ConservativeAvailability < target.AvailabilityOpen {
		candidate, reason = storage.HealthStateOpen, "保守可用率低于故障阈值"
	} else if candidate != storage.HealthStateOpen && metrics.RequestCount >= 10 &&
		metrics.FailureCount >= 2 && metrics.Availability != nil && *metrics.Availability < target.AvailabilityDegraded {
		candidate, reason = storage.HealthStateDegraded, "可用率低于降级阈值"
	}
	if candidate == storage.HealthStateHealthy && metrics.TTFTP95MS != nil && *metrics.TTFTP95MS > target.TTFTDegradedMS {
		candidate, reason = storage.HealthStateDegraded, "首字延迟 P95 超过阈值"
	}
	if previous != nil {
		if previous.State == storage.HealthStateOpen && candidate == storage.HealthStateHealthy {
			candidate, reason = storage.HealthStateHalfOpen, "故障后恢复观察"
		} else if previous.State == storage.HealthStateHalfOpen && candidate == storage.HealthStateHealthy {
			if now.Sub(previous.StateSince) < recoveryWindow {
				candidate, reason = storage.HealthStateHalfOpen, "恢复观察中"
			}
		}
	}
	snapshot.State = candidate
	snapshot.Reason = reason
	return snapshot
}

func filterSource(observations []storage.HealthObservation, source string) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == source {
			out = append(out, observation)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out
}

func filterHealthRelevant(observations []storage.HealthObservation) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if healthRelevantObservation(observation) {
			out = append(out, observation)
		}
	}
	return out
}

func wilsonLower(successes, total int) *float64 {
	if total == 0 {
		return nil
	}
	const z = 1.96
	n := float64(total)
	p := float64(successes) / n
	denominator := 1 + z*z/n
	center := p + z*z/(2*n)
	margin := z * math.Sqrt((p*(1-p)+z*z/(4*n))/n)
	value := math.Max(0, (center-margin)/denominator)
	return &value
}
