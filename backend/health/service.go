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
	initialLookback    = time.Hour
	// maxCollectLookback 限制单轮最多回看多久的下游日志。健康判定只依赖近期
	// 样本，24h 的回看会拉出 300+ 页日志、超过 collect_timeout，导致“永远拉
	// 不完 → last_collected_at 冻结”的死循环；2h 保证单轮一定能在超时内完成。
	maxCollectLookback = 2 * time.Hour
	matchWindow        = 2 * time.Minute
	probeMaxAttempts   = 3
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
	repo             *storage.Health
	downstream       downstreamSource
	upstream         upstreamUsageSource
	events           eventbus.Publisher
	log              *slog.Logger
	mu               sync.Mutex
	probeConcurrency int
	probeTimeout     time.Duration
	collectTimeout   time.Duration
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
		if err := s.backfillStaleTargets(ctx, targets, now, *settings); err != nil && s.log != nil {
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
	if err := s.reconcilePending(ctx, targets, now); err != nil && s.log != nil {
		s.log.Warn("health upstream reconciliation failed", "err", err)
	}
	if err := s.backfillStaleTargets(ctx, targets, now, *settings); err != nil && s.log != nil {
		s.log.Warn("health stale target backfill failed", "err", err)
	}
	if err := s.refreshSnapshots(ctx, now); err != nil {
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
	reconcileStatus := "complete"
	if success && (entry.PromptTokens == 0 || entry.CompletionTokens == 0) {
		reconcileStatus = "pending"
	} else if !success {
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

func healthRelevantObservation(observation storage.HealthObservation, policy storage.HealthThresholdPolicy) bool {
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
			for _, attempt := range outcome.probes {
				if attempt.result == nil {
					continue
				}
				if err := s.saveBackfillObservation(target, attempt); err != nil {
					return err
				}
			}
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
	for _, target := range eligible {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		latestTimes := latest[target.ID]
		if latestTimes.Downstream != nil && latestTimes.Downstream.After(now.Add(-time.Duration(target.BackfillDelaySeconds)*time.Second)) {
			continue
		}
		state := stateByTarget[target.ID]
		if state == "" {
			state = storage.HealthStateUnknown
		}
		interval := storage.HealthBackfillIntervalSeconds(settings, state)
		if latestTimes.Upstream != nil && latestTimes.Upstream.After(now.Add(-time.Duration(interval)*time.Second)) {
			continue
		}
		due = append(due, target)
	}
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

func (s *Service) saveBackfillObservation(target storage.HealthTarget, attempt backfillProbeAttempt) error {
	probe := attempt.result
	if probe == nil {
		return nil
	}
	collectedAt := time.Now()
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
		Success: probe.Success, StatusCode: probe.StatusCode, ErrorMessage: strings.TrimSpace(probe.ErrorMessage),
		StartedAt: startedAt, FirstTokenMS: probe.FirstTokenMS, TotalLatencyMS: probe.TotalLatencyMS,
		OutputDurationMS: probe.OutputDurationMS, PromptTokens: probe.PromptTokens,
		CompletionTokens: probe.CompletionTokens, ReconcileStatus: "complete",
		MatchConfidence: "active_probe", CollectedAt: collectedAt,
	}
	if !observation.Success {
		observation.ErrorClass = classifyError(observation.StatusCode, observation.ErrorMessage)
		observation.FailureOrigin = "upstream_probe"
	}
	calculateOutputSpeed(&observation)
	_, err := s.repo.UpsertObservations([]storage.HealthObservation{observation})
	return err
}

func (s *Service) probeWithRetry(ctx context.Context, target storage.HealthTarget, request connector.HealthProbeRequest) ([]backfillProbeAttempt, error) {
	attempts := make([]backfillProbeAttempt, 0, probeMaxAttempts)
	var err error
	for attempt := 0; attempt < probeMaxAttempts; attempt++ {
		startedAt := time.Now()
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
		window := healthEvidenceWindow(target.EffectiveThresholds)
		if window > maxWindow {
			maxWindow = window
		}
	}
	queryStart := now.Add(-maxWindow)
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
	for _, target := range targets {
		previous := previousByTarget[target.ID]
		if previous != nil && previous.PolicyVersion != settings.PolicyVersion {
			previous.PendingState = ""
			previous.PendingSince = nil
			previous.PendingReason = ""
		}
		window := time.Duration(target.EffectiveThresholds.EvaluationWindowSeconds) * time.Second
		start := now.Add(-window)
		snapshot := evaluateTargetWithPolicy(target, byTarget[target.ID], previous, start, now, target.EffectiveThresholds)
		snapshot.PolicyVersion = settings.PolicyVersion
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

func (s *Service) supplementRecoveryHistory(
	targets []storage.HealthTarget,
	previousByTarget map[uint]*storage.HealthSnapshot,
	byTarget map[uint][]storage.HealthObservation,
	queryStart time.Time,
) error {
	for _, target := range targets {
		previous := previousByTarget[target.ID]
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
	storage.NormalizeHealthThresholdPolicy(&policy)
	snapshot := storage.HealthSnapshot{
		TargetID: target.ID, State: storage.HealthStateUnknown, Reason: "暂无下游请求数据",
		StateSince: now, WindowStart: start, WindowEnd: now, EvaluatedAt: now,
	}
	if !target.Enabled || target.RetiredAt != nil || target.RemoteStatus != 1 {
		snapshot.State = storage.HealthStateManualOff
		snapshot.Reason = "渠道未启用或已退出当前配置"
		return snapshot
	}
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
		latest := healthObservations[len(healthObservations)-1].StartedAt
		snapshot.ObservedAt = &latest
	} else if len(freshHealthObservations) > 0 {
		latest := freshHealthObservations[len(freshHealthObservations)-1].StartedAt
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
		return clearPending(snapshot)
	}

	decision := rawHealthDecision(healthObservations, metrics, snapshot.ObservedAt, now, policy)
	if probeOnly && decision.state == storage.HealthStateHealthy {
		decision.reason = "主动探测表现正常"
	}
	if previous == nil {
		snapshot.State = decision.state
		snapshot.Reason = decision.reason
		return snapshot
	}
	return applyHealthTransition(snapshot, *previous, decision, healthObservations, recoveryEvidence, probeOnly, metrics, policy, now)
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
	if metrics.RequestCount < policy.Unknown.MinimumSamples {
		return healthDecision{state: storage.HealthStateUnknown, reason: "有效样本数低于未知状态阈值", immediate: true}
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
	if metrics.RequestCount >= policy.Open.MinimumSamples && metrics.ConservativeAvailability != nil &&
		*metrics.ConservativeAvailability <= policy.Open.AvailabilityEnter {
		return healthDecision{state: storage.HealthStateOpen, reason: "保守可用率达到故障阈值"}
	}
	if metrics.RequestCount >= policy.Degraded.MinimumSamples && metrics.FailureCount >= policy.Degraded.MinimumFailures &&
		metrics.Availability != nil && *metrics.Availability <= policy.Degraded.AvailabilityEnter {
		return healthDecision{state: storage.HealthStateDegraded, reason: "可用率达到降级阈值"}
	}
	if metrics.TTFTP95MS != nil && *metrics.TTFTP95MS >= policy.Degraded.TTFTEnterMS {
		return healthDecision{state: storage.HealthStateDegraded, reason: "首字延迟 P95 达到降级阈值"}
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
		if !probeOnly && len(observations) > 0 && !healthyRecoverySatisfied(observations, metrics, policy) {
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
	if previous.PendingState == decision.state && previous.PendingSince != nil {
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
		if !observation.StartedAt.Before(start) {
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

func filterActiveProbes(observations []storage.HealthObservation) []storage.HealthObservation {
	out := make([]storage.HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == "upstream" &&
			strings.EqualFold(strings.TrimSpace(observation.MatchConfidence), "active_probe") {
			out = append(out, observation)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out
}

func preferredHealthEvidence(downstream, probes []storage.HealthObservation, freshAfter time.Time) ([]storage.HealthObservation, bool) {
	if len(downstream) > 0 && !downstream[len(downstream)-1].StartedAt.Before(freshAfter) {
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
