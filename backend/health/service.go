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
	"sync/atomic"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const (
	initialLookback = time.Hour
	// maxCollectLookback 限制单轮最多回看多久的下游日志。健康判定只依赖近期
	// 样本，24h 的回看会拉出 300+ 页日志、超过 collect_timeout，导致“永远拉
	// 不完 → last_collected_at 冻结”的死循环；2h 保证单轮一定能在超时内完成。
	maxCollectLookback = 2 * time.Hour
	matchWindow        = 2 * time.Minute
	probeMaxAttempts   = 3
	// Versioned internal marker persisted in existing pending metadata.
	staleRecoveryReason  = "stale_fault_recovery_v1"
	ttftDegradation      = "首字延迟 P95 达到降级阈值"
	minTTFTSamples       = 5
	minSlowSamples       = 2
	minTTFTHold          = 120
	slowProbeStreak      = 3
	probeTTFTDegradation = "主动探测连续首字延迟过高"
	probeMissingDelay    = 10 * time.Minute
	passiveGraceSeconds  = 600
)

var probeRequestSequence atomic.Uint64

type downstreamSource interface {
	Get() (*storage.Downstream, error)
	ListChannels(ctx context.Context) ([]downstream.RemoteChannel, error)
	HealthLogs(ctx context.Context, start, end time.Time) ([]downstream.HealthLog, error)
}

type partialHealthLogSource interface {
	HealthLogsPartial(ctx context.Context, start, end time.Time) ([]downstream.HealthLog, bool, error)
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
	// Passive ingestion must finish before the host will ACK a log page.
	// Never hold its lock while fetching probe costs from suppliers.
	ingestMu         sync.Mutex
	probeUsageMu     sync.Mutex
	collectMu        sync.Mutex
	snapshotMu       sync.Mutex
	syncMu           sync.Mutex
	clock            func() time.Time
	probeConcurrency int
	probeTimeout     time.Duration
	collectTimeout   time.Duration
	nativeLastSync   time.Time
	// Protected by snapshotMu, including plan changes.
	missingProbes map[uint]missingProbe
}

func NewService(repo *storage.Health, downstreamSvc downstreamSource, upstream upstreamUsageSource, log *slog.Logger) *Service {
	return &Service{repo: repo, downstream: downstreamSvc, upstream: upstream, log: log}
}

func (s *Service) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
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
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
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
	now := s.now()
	native := false
	if source, ok := s.downstream.(interface{ NativeDataEnabled() bool }); ok {
		native = source.NativeDataEnabled()
	}
	targets := make([]storage.HealthTarget, 0, len(channels))
	for _, channel := range channels {
		groups := channel.Groups
		if len(groups) == 0 && strings.TrimSpace(channel.Group) != "" {
			groups = []string{channel.Group}
		}
		target := storage.HealthTarget{
			DownstreamID: item.ID, DownstreamChannelID: channel.ID, Name: channel.Name,
			RemoteStatus: channel.Status, Enabled: (channel.Binding != nil || native) && channel.Status == 1,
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

// BackfillPassiveRange replays a bounded log window without supplier requests
// or moving the live collection cursor. Interrupted batches can be replayed.
func (s *Service) BackfillPassiveRange(ctx context.Context, start, end time.Time) (int64, bool, error) {
	if start.IsZero() || !start.Before(end) || end.Sub(start) > 15*time.Minute || end.After(s.now()) {
		return 0, false, errors.New("被动回补需指定不超过 15 分钟的历史日志窗口")
	}
	s.collectMu.Lock()
	defer s.collectMu.Unlock()
	settings, err := s.repo.Settings()
	if err != nil {
		return 0, false, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.activeCollectTimeout(*settings))
	defer cancel()
	if err := s.SyncTargets(ctx); err != nil {
		return 0, false, err
	}
	targets, err := s.repo.ListTargets(true)
	if err != nil {
		return 0, false, err
	}
	byChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		byChannel[target.DownstreamChannelID] = target
	}
	logs, complete, readErr := s.healthLogs(ctx, start, end)
	rows := make([]storage.HealthObservation, 0, len(logs))
	for _, entry := range logs {
		if target, ok := byChannel[entry.ChannelID]; ok && !entry.CreatedAt.Before(start) && entry.CreatedAt.Before(end) {
			rows = append(rows, observationFromDownstream(target, entry, s.now()))
		}
	}
	inserted, err := s.repo.UpsertObservations(rows)
	if err != nil {
		return inserted, false, err
	}
	if err := s.refreshSnapshots(ctx, s.now()); err != nil {
		return inserted, false, err
	}
	return inserted, complete, readErr
}

func (s *Service) collect(ctx context.Context, force bool) error {
	// Supplier probes must not hold the passive-ingestion mutex.
	s.collectMu.Lock()
	defer s.collectMu.Unlock()

	settings, err := s.repo.Settings()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.activeCollectTimeout(*settings))
	defer cancel()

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
	// Passive statistics do not depend on supplier binding or health participation.
	targets, err := s.repo.ListTargets(false)
	if err != nil || len(targets) == 0 {
		return err
	}
	now := s.now()
	collectTargets := targets
	activeTargets := make([]storage.HealthTarget, 0, len(targets))
	for _, target := range targets {
		if target.Enabled && target.RemoteStatus == 1 {
			activeTargets = append(activeTargets, target)
		}
	}
	if !force {
		collectTargets = selectDueTargets(targets, *settings, now)
	}
	if len(collectTargets) == 0 {
		if err := s.reconcilePending(ctx, activeTargets, now); err != nil && s.log != nil {
			s.log.Warn("health upstream reconciliation failed", "err", err)
		}
		if err := s.backfillStaleTargets(ctx, activeTargets, s.now(), *settings); err != nil && s.log != nil {
			s.log.Warn("health stale target backfill failed", "err", err)
		}
		return s.refreshSnapshots(ctx, s.now())
	}
	targetByChannel := make(map[int64]storage.HealthTarget, len(collectTargets))
	for _, target := range collectTargets {
		targetByChannel[target.DownstreamChannelID] = target
	}
	start, err := s.repo.CollectionStart(item.ID, now.Add(-initialLookback))
	if err != nil {
		return err
	}
	start = resolveCollectionStart(start, collectTargets, now, force)
	logs, complete, err := s.healthLogs(ctx, start, now)
	if err != nil && len(logs) == 0 {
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
	// 只要这一轮拿到了日志（哪怕不完整）就推进游标。原逻辑只在 complete=true
	// 时才推进，一旦某轮没拉完，last_collected_at 就冻结，回看窗口被推到上限，
	// 形成“拉不完 → 不推进 → 窗口更大 → 更拉不完”的死循环。没拉到的尾部日志
	// 会被跳过（健康判定只看近期样本），但采集能持续前进。
	if complete || len(logs) > 0 {
		dueIDs := storage.SortedTargetIDs(collectTargets)
		if err := s.repo.MarkTargetsCollected(dueIDs, now); err != nil {
			return err
		}
	}
	if err := s.reconcilePending(ctx, activeTargets, now); err != nil && s.log != nil {
		s.log.Warn("health upstream reconciliation failed", "err", err)
	}
	if err := s.backfillStaleTargets(ctx, activeTargets, s.now(), *settings); err != nil && s.log != nil {
		s.log.Warn("health stale target backfill failed", "err", err)
	}
	if err := s.refreshSnapshots(ctx, s.now()); err != nil {
		return err
	}
	s.publish(ctx, eventbus.Event{
		Type: "health.collect.completed", Source: "health", Summary: "渠道健康采集完成",
		Data: map[string]any{"channels": len(collectTargets), "remote_logs": len(logs), "inserted": inserted, "complete": complete},
	})
	if err != nil {
		if s.log != nil {
			s.log.Warn("health collect partially completed", "logs", len(logs), "err", err)
		}
		return nil
	}
	return nil
}

func (s *Service) healthLogs(ctx context.Context, start, end time.Time) ([]downstream.HealthLog, bool, error) {
	if source, ok := s.downstream.(partialHealthLogSource); ok {
		return source.HealthLogsPartial(ctx, start, end)
	}
	logs, err := s.downstream.HealthLogs(ctx, start, end)
	return logs, err == nil, err
}

func resolveCollectionStart(start time.Time, targets []storage.HealthTarget, now time.Time, force bool) time.Time {
	if force {
		return now.Add(-initialLookback)
	}
	for _, target := range targets {
		if target.LastCollectedAt == nil {
			start = now.Add(-initialLookback)
			break
		}
		candidate := target.LastCollectedAt.Add(-matchWindow)
		if candidate.Before(start) {
			start = candidate
		}
	}
	earliest := now.Add(-maxCollectLookback)
	if start.Before(earliest) {
		return earliest
	}
	return start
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
	targets, err := s.repo.ListTargets(false)
	if err != nil {
		return err
	}
	byChannel := make(map[int64]storage.HealthTarget, len(targets))
	for _, target := range targets {
		if target.DownstreamID == item.ID {
			byChannel[target.DownstreamChannelID] = target
		}
	}
	now := s.now()
	rows := make([]storage.HealthObservation, 0, len(logs))
	for _, entry := range logs {
		if target, ok := byChannel[entry.ChannelID]; ok {
			rows = append(rows, observationFromDownstream(target, entry, now))
		}
	}
	if _, err := s.repo.UpsertObservations(rows); err != nil {
		return err
	}
	return s.refreshSnapshots(ctx, now)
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

func healthRelevantObservation(observation storage.HealthObservation, policy storage.HealthThresholdPolicy) bool {
	if observation.FailureOrigin == "unknown_outcome" || observation.FailureOrigin == "ignored_outcome" || observation.FailureOrigin == "health_ignored_failure" || observation.FailureOrigin == "probe_unavailable" || observation.FailureOrigin == "probe_key_invalid" {
		return false
	}
	if observation.Success || observation.Source != "downstream" {
		return true
	}
	filter := policy.ObservationFilter
	if filter == nil {
		filter = storage.DefaultHealthThresholdPolicy().ObservationFilter
	}
	for _, code := range filter.IgnoredStatusCodes {
		if observation.StatusCode == code {
			return false
		}
	}
	return !filter.IgnoreClientCancelled || observation.ErrorClass != "client_cancelled"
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
	case status == 408 || status == 504 || status == 524 ||
		strings.Contains(text, "timeout") || strings.Contains(text, "timed out") ||
		strings.Contains(text, "deadline exceeded"):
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
		if !observation.Success || !healthRelevantObservation(observation, target.EffectiveThresholds) {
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

func (s *Service) refreshSnapshots(ctx context.Context, now time.Time, targetIDs ...uint) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	targets, err := s.repo.ListTargets(true)
	if err != nil {
		return err
	}
	if len(targetIDs) > 0 {
		selected := make(map[uint]bool, len(targetIDs))
		for _, id := range targetIDs {
			selected[id] = true
		}
		filtered := make([]storage.HealthTarget, 0, len(targetIDs))
		for _, target := range targets {
			if selected[target.ID] {
				filtered = append(filtered, target)
			}
		}
		targets = filtered
	}
	settings, err := s.repo.Settings()
	if err != nil {
		return err
	}
	snapshotList, err := s.repo.ListSnapshots()
	if err != nil {
		return err
	}
	previousByTarget := make(map[uint]*storage.HealthSnapshot, len(snapshotList))
	for index := range snapshotList {
		previousByTarget[snapshotList[index].TargetID] = &snapshotList[index]
	}
	maxWindow := healthEvidenceWindow(settings.Thresholds)
	for _, target := range targets {
		// A passive arrival may have waited behind another refresh. Never
		// overwrite a newer snapshot using its older captured evaluation time.
		if previous := previousByTarget[target.ID]; previous != nil && previous.EvaluatedAt.After(now) {
			now = previous.EvaluatedAt
		}
		window := healthEvidenceWindow(target.EffectiveThresholds)
		if target.ProbePlanID == nil && !target.AutoBackfillEnabled && target.EffectiveThresholds.Unknown.StaleAfterSeconds == 300 {
			window = max(window, passiveGraceSeconds*time.Second)
		}
		if window > maxWindow {
			maxWindow = window
		}
	}
	// Include probes started before the window but completed inside it.
	queryStart := now.Add(-maxWindow - s.activeProbeTimeout(*settings))
	observations, err := s.repo.MetricObservations(storage.SortedTargetIDs(targets), queryStart, now.Add(time.Second))
	if err != nil {
		return err
	}
	byTarget := make(map[uint][]storage.HealthObservation)
	for _, observation := range observations {
		byTarget[observation.TargetID] = append(byTarget[observation.TargetID], observation)
	}
	if err := s.supplementRecoveryHistory(targets, previousByTarget, byTarget, queryStart); err != nil {
		return err
	}
	var enabledPlans probePlans
	var planErr, gapErr error
	for _, target := range targets {
		if target.ProbePlanID != nil && enabledPlans == nil && planErr == nil {
			// Recheck the current plan even when the health state is unchanged.
			enabledPlans, planErr = s.enabledProbePlans()
		}
		previous := previousByTarget[target.ID]
		if previous != nil && previous.PolicyVersion != settings.PolicyVersion && previous.PendingReason != staleRecoveryReason {
			previous.PendingState = ""
			previous.PendingSince = nil
			previous.PendingReason = ""
		}
		window := time.Duration(target.EffectiveThresholds.EvaluationWindowSeconds) * time.Second
		start := now.Add(-window)
		snapshot, decisionRows := evaluateTargetWithEvidence(target, byTarget[target.ID], previous, start, now, target.EffectiveThresholds, enabledPlans.active(target))
		snapshot.PolicyVersion = settings.PolicyVersion
		transition, err := s.repo.SaveSnapshot(&snapshot)
		if err != nil {
			return err
		}
		if snapshot.State != storage.HealthStateUnknown || planErr == nil {
			if err := s.checkProbeGap(ctx, target, snapshot, enabledPlans, now); err != nil {
				gapErr = err
			}
		}
		eventType := "health.channel.state_changed"
		summary := fmt.Sprintf("%s 健康状态变为 %s", target.Name, snapshot.State)
		if transition == nil {
			// A retained circuit can switch from waiting for recovery to
			// confirmed failure without a state change. Do not synthesize a
			// state transition for strategy consumers or the history table.
			if previous == nil || previous.State != storage.HealthStateOpen || snapshot.State != storage.HealthStateOpen ||
				!waitingForRecovery(previous.Reason) || waitingForRecovery(snapshot.Reason) {
				continue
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
			data["window_sec"] = int(window / time.Second)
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
	return errors.Join(planErr, gapErr)
}

func waitingForRecovery(reason string) bool {
	return reason == "故障冷却中" || reason == "等待连续成功探测"
}

type probePlans map[uint]bool

func (s *Service) enabledProbePlans() (probePlans, error) {
	plans, err := s.repo.ListProbePlans()
	if err != nil {
		return nil, err
	}
	enabled := make(probePlans, len(plans))
	for _, plan := range plans {
		enabled[plan.ID] = plan.Enabled
	}
	return enabled, nil
}

func (plans probePlans) active(target storage.HealthTarget) bool {
	return target.ProbePlanID != nil && plans[*target.ProbePlanID]
}

type missingProbe struct {
	planID       uint
	since        time.Time
	reported     bool
	downstreamID uint
	channelID    int64
	upstreamID   uint
}

func (s *Service) cancelPlanGaps(planID uint) {
	for id, gap := range s.missingProbes {
		if gap.planID == planID {
			s.cancelProbeGap(id, gap)
		}
	}
}

func (s *Service) cancelProbeGap(id uint, gap missingProbe) {
	if gap.reported {
		target := storage.HealthTarget{ID: id, DownstreamID: gap.downstreamID, DownstreamChannelID: gap.channelID, UpstreamChannelID: gap.upstreamID}
		if err := s.publishProbeGap(context.Background(), target, false); err != nil {
			if s.log != nil {
				s.log.Warn("probe gap cancellation failed", "target_id", id, "err", err)
			}
			return // retry on the next snapshot
		}
	}
	delete(s.missingProbes, id)
}

// Called under snapshotMu. Keep missing data separate from circuit state and
// revalidate the target, evidence and plan before publishing a single alert.
func (s *Service) checkProbeGap(ctx context.Context, target storage.HealthTarget, snapshot storage.HealthSnapshot, plans probePlans, now time.Time) error {
	if s.events == nil {
		return nil
	}
	if s.missingProbes == nil {
		s.missingProbes = make(map[uint]missingProbe)
	}
	gap, tracked := s.missingProbes[target.ID]
	missing := snapshot.State == storage.HealthStateUnknown && plans.active(target) &&
		(snapshot.ObservedAt == nil || snapshot.ObservedAt.Before(now.Add(-time.Duration(target.EffectiveThresholds.Unknown.StaleAfterSeconds)*time.Second)))
	samePlan := target.ProbePlanID != nil && gap.planID == *target.ProbePlanID
	if tracked && (!missing || !samePlan) {
		if gap.reported && snapshot.State == storage.HealthStateUnknown {
			if err := s.publishProbeGap(ctx, target, false); err != nil {
				return err
			}
		}
		delete(s.missingProbes, target.ID)
		tracked = false
	}
	if !missing {
		return nil
	}
	if !tracked {
		gap = missingProbe{planID: *target.ProbePlanID, since: now, downstreamID: target.DownstreamID, channelID: target.DownstreamChannelID, upstreamID: target.UpstreamChannelID}
		s.missingProbes[target.ID] = gap
	}
	if gap.reported || now.Sub(gap.since) < probeMissingDelay {
		return nil
	}
	if err := s.publishProbeGap(ctx, target, true); err != nil {
		return err
	}
	gap.reported = true
	s.missingProbes[target.ID] = gap
	return nil
}

func (s *Service) publishProbeGap(ctx context.Context, target storage.HealthTarget, missing bool) error {
	eventType, summary, severity := "health.channel.probe_resumed", "探测缺失提醒已解除", eventbus.SeverityInfo
	if missing {
		eventType, summary, severity = "health.channel.probe_missing", "持续缺少探测数据", eventbus.SeverityWarning
	}
	return s.events.Publish(ctx, eventbus.Event{
		Type: eventType, Source: "health", AggregateType: "downstream_channel", AggregateID: fmt.Sprint(target.DownstreamChannelID),
		Severity: severity, Summary: target.Name + " " + summary,
		Data: map[string]any{"target_id": target.ID, "downstream_id": target.DownstreamID, "upstream_channel_id": target.UpstreamChannelID, "to": storage.HealthStateUnknown},
	})
}

func (s *Service) supplementRecoveryHistory(
	targets []storage.HealthTarget,
	previousByTarget map[uint]*storage.HealthSnapshot,
	byTarget map[uint][]storage.HealthObservation,
	queryStart time.Time,
) error {
	for _, target := range targets {
		previous := RecoveryBaseline(previousByTarget[target.ID])
		if previous == nil ||
			(previous.State != storage.HealthStateOpen && previous.State != storage.HealthStateHalfOpen) ||
			previous.StateSince.IsZero() || !previous.StateSince.Before(queryStart) {
			continue
		}
		policy := target.EffectiveThresholds
		rows, err := s.repo.RecoveryObservations(target.ID, previous.StateSince, queryStart, policy)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			byTarget[target.ID] = append(rows, byTarget[target.ID]...)
		}
	}
	return nil
}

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
	allDownstream := filterSource(observations, "downstream")
	allUpstream := filterSource(observations, "upstream")
	evaluationDownstream := observationsSince(allDownstream, start)
	evaluationUpstream := observationsSince(allUpstream, start)
	snapshot.DownstreamCount = len(evaluationDownstream)
	snapshot.UpstreamCount = len(evaluationUpstream)

	allHealthDownstream := filterHealthRelevant(allDownstream, policy)
	allActiveProbes := filterHealthRelevant(filterActiveProbes(allUpstream), policy)
	downstreamObservations := observationsSince(allHealthDownstream, start)
	activeProbes := observationsSince(allActiveProbes, start)
	freshAfter := now.Add(-time.Duration(policy.Unknown.StaleAfterSeconds) * time.Second)
	freshDownstream := observationsSince(allHealthDownstream, freshAfter)
	freshProbes := observationsSince(allActiveProbes, freshAfter)
	healthObservations, probeOnly := preferredHealthEvidence(
		downstreamObservations,
		activeProbes,
		freshAfter,
	)
	freshHealthObservations, _ := preferredHealthEvidence(freshDownstream, freshProbes, freshAfter)
	recoveryEvidence := recoveryObservations(allHealthDownstream, allActiveProbes)
	metrics := Metrics{}
	if len(healthObservations) > 0 {
		metrics = summarizeRelevant(healthObservations)
		applyMetrics(&snapshot, metrics)
		latest := healthEvidenceTime(healthObservations[len(healthObservations)-1])
		snapshot.ObservedAt = &latest
	} else if len(freshHealthObservations) > 0 {
		latest := healthEvidenceTime(freshHealthObservations[len(freshHealthObservations)-1])
		snapshot.ObservedAt = &latest
	} else if len(allUpstream) > 0 {
		latest := allUpstream[len(allUpstream)-1].StartedAt
		snapshot.ObservedAt = &latest
	}

	if len(healthObservations) == 0 && len(freshHealthObservations) > 0 && previous != nil &&
		previous.State != storage.HealthStateUnknown && previous.State != storage.HealthStateManualOff &&
		previous.State != storage.HealthStateOpen && previous.State != storage.HealthStateHalfOpen {
		snapshot.State = previous.State
		snapshot.StateSince = previous.StateSince
		snapshot.Reason = previous.Reason
		if strings.TrimSpace(snapshot.Reason) == "" {
			snapshot.Reason = "暂无新样本，沿用最近状态"
		}
		return clearPending(snapshot), healthObservations
	}

	decision := rawHealthDecision(healthObservations, metrics, snapshot.ObservedAt, now, policy)
	decisionRows := healthObservations
	// A sparse downstream sample must not hide a persistent slow probe stream.
	// Never mix the two distributions or supersede an availability failure.
	if planActive && decision.state == storage.HealthStateHealthy && len(activeProbes) >= slowProbeStreak {
		samples, _ := ttftCounts(healthObservations, policy.Degraded.TTFTEnterMS)
		if samples < minTTFTSamples && slowProbeSeries(activeProbes, target.ProbePlanID, freshAfter, policy.Degraded.TTFTEnterMS) {
			decision = healthDecision{state: storage.HealthStateDegraded, reason: probeTTFTDegradation}
			decisionRows = activeProbes[len(activeProbes)-slowProbeStreak:]
		}
	}
	if decision.state == storage.HealthStateUnknown && len(freshHealthObservations) == 0 {
		// A passive target with the inherited five-minute expiry can receive
		// its next successful five-minute request just after the cutoff. Hold
		// only an established healthy state, never extend a fault or synthesize
		// a new sample. Explicit target overrides and probe schedules win.
		if previous != nil && previous.State == storage.HealthStateHealthy && target.ProbePlanID == nil &&
			!target.AutoBackfillEnabled && target.ThresholdOverrides == nil && target.StaleAfterSecondsOverride == nil &&
			policy.Unknown.StaleAfterSeconds == 300 && len(allHealthDownstream) > 0 {
			last := allHealthDownstream[len(allHealthDownstream)-1]
			if last.Success && !last.StartedAt.Before(now.Add(-passiveGraceSeconds*time.Second)) &&
				(len(allActiveProbes) == 0 || !healthEvidenceTime(allActiveProbes[len(allActiveProbes)-1]).After(last.StartedAt)) {
				snapshot.State, snapshot.StateSince = previous.State, previous.StateSince
				snapshot.ObservedAt = &last.StartedAt
				snapshot.Reason = "等待下一次下游请求，暂时沿用健康状态"
				return clearPending(snapshot), healthObservations
			}
		}
		// Evidence expires even while an old circuit is open or half-open.
		snapshot.State, snapshot.Reason = decision.state, decision.reason
		if previous != nil && (previous.State == storage.HealthStateOpen || previous.State == storage.HealthStateHalfOpen) {
			// Retain the recovery baseline in existing pending fields. Expiry
			// changes evidence visibility, not the consecutive-success protection.
			baseline := previous.StateSince
			snapshot.PendingState, snapshot.PendingSince = storage.HealthStateOpen, &baseline
			snapshot.PendingReason = staleRecoveryReason
			return snapshot, healthObservations
		}
		return clearPending(snapshot), healthObservations
	}
	if previous != nil && (previous.State == storage.HealthStateHealthy || previous.State == storage.HealthStateDegraded) &&
		decision.state == storage.HealthStateUnknown && metrics.FailureCount > 0 && metrics.SuccessCount == 0 {
		decision = healthDecision{state: storage.HealthStateDegraded, reason: "出现失败样本，等待故障阈值确认"}
	}
	if probeOnly && decision.state == storage.HealthStateHealthy {
		decision.reason = "主动探测表现正常"
	}
	if previous == nil && latencyDecision(decision) {
		return applyHeldDecision(snapshot, snapshot, decision, max(minTTFTHold, policy.Degraded.EnterForSeconds), now), decisionRows
	}
	if previous == nil {
		snapshot.State = decision.state
		snapshot.Reason = decision.reason
		return snapshot, healthObservations
	}
	return applyHealthTransition(snapshot, *previous, decision, healthObservations, recoveryEvidence, probeOnly, metrics, policy, now), decisionRows
}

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

func latencyDecision(d healthDecision) bool {
	return d.reason == ttftDegradation || d.reason == probeTTFTDegradation
}

// Only the latest consecutive successful probes from the current plan count.
// A failure, missing TTFT, simultaneous retry or fast probe breaks the series.
func slowProbeSeries(probes []storage.HealthObservation, planID *uint, freshAfter time.Time, limit int64) bool {
	if planID == nil || len(probes) < slowProbeStreak || healthEvidenceTime(probes[len(probes)-1]).Before(freshAfter) {
		return false
	}
	var last time.Time
	for _, probe := range probes[len(probes)-slowProbeStreak:] {
		if !probe.Success || probe.FirstTokenMS == nil || *probe.FirstTokenMS < limit || !healthEvidenceTime(probe).After(last) {
			return false
		}
		if probe.ProbePlanID == nil || *planID != *probe.ProbePlanID {
			return false
		}
		last = healthEvidenceTime(probe)
	}
	return true
}

// Count only measured first tokens, from the same evidence as the P95.
func ttftCounts(rows []storage.HealthObservation, threshold int64) (samples, slow int) {
	for _, row := range rows {
		if row.FirstTokenMS == nil || *row.FirstTokenMS < 0 {
			continue
		}
		samples++
		if *row.FirstTokenMS >= threshold {
			slow++
		}
	}
	return samples, slow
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
	failures := trailingFailures(observations)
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

func recoveryObservations(observations, probes []storage.HealthObservation) []storage.HealthObservation {
	if len(probes) > 0 {
		return probes
	}
	return observations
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

func trailingFailures(observations []storage.HealthObservation) int {
	count := 0
	for index := len(observations) - 1; index >= 0; index-- {
		if observations[index].Success {
			continue
		}
		count++
	}
	return count
}

func observationsSince(observations []storage.HealthObservation, start time.Time) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if !healthEvidenceTime(observation).Before(start) {
			out = append(out, observation)
		}
	}
	return out
}

func healthEvidenceWindow(policy storage.HealthThresholdPolicy) time.Duration {
	storage.NormalizeHealthThresholdPolicy(&policy)
	seconds := policy.EvaluationWindowSeconds
	if policy.Unknown.StaleAfterSeconds > seconds {
		seconds = policy.Unknown.StaleAfterSeconds
	}
	return time.Duration(seconds) * time.Second
}

func healthEvidenceTime(observation storage.HealthObservation) time.Time {
	if observation.Source == "upstream" && observation.MatchConfidence == "active_probe" && observation.CollectedAt.After(observation.StartedAt) {
		return observation.CollectedAt
	}
	return observation.StartedAt
}

func filterSource(observations []storage.HealthObservation, source string) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == source {
			out = append(out, observation)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return healthEvidenceTime(out[i]).Before(healthEvidenceTime(out[j])) })
	return out
}

func filterActiveProbes(observations []storage.HealthObservation) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == "upstream" &&
			strings.EqualFold(strings.TrimSpace(observation.MatchConfidence), "active_probe") {
			out = append(out, observation)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return healthEvidenceTime(out[i]).Before(healthEvidenceTime(out[j])) })
	return out
}

func preferredHealthEvidence(downstream, probes []storage.HealthObservation, freshAfter time.Time) ([]storage.HealthObservation, bool) {
	if len(downstream) > 0 && !healthEvidenceTime(downstream[len(downstream)-1]).Before(freshAfter) {
		return downstream, false
	}
	if len(probes) > 0 {
		return probes, true
	}
	return downstream, false
}

func filterHealthRelevant(
	observations []storage.HealthObservation,
	policy storage.HealthThresholdPolicy,
) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if healthRelevantObservation(observation, policy) {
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
