package health

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	probeMissingDelay  = 10 * time.Minute
)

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
	reconcileBusy    atomic.Bool // A supplier lookup can outlive its collection.
	snapshotMu       sync.Mutex
	syncMu           sync.Mutex
	clock            func() time.Time
	probeSlotMu      sync.Mutex
	probeSlotFreed   chan struct{} // Closed on release under probeSlotMu.
	probesInFlight   atomic.Int64  // Includes suppliers still returning after round cancellation.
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

func (s *Service) nativeDataEnabled() bool {
	source, ok := s.downstream.(interface{ NativeDataEnabled() bool })
	return ok && source.NativeDataEnabled()
}

func (s *Service) SyncTargets(ctx context.Context) error {
	_, err := s.syncTargets(ctx)
	return err
}

// Only the live collection that read this inventory may use it for demand
// probes. The persisted target intentionally lacks native ownership proofs.
func (s *Service) syncTargets(ctx context.Context) ([]downstream.RemoteChannel, error) {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	item, err := s.downstream.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	channels, err := s.downstream.ListChannels(ctx)
	if err != nil {
		return nil, err
	}
	now := s.now()
	native := s.nativeDataEnabled()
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
	if !native {
		channels = nil
	}
	return channels, s.repo.SyncTargets(item.ID, targets, now)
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
	if err := ctx.Err(); err != nil {
		return err
	}
	repo := s.repo.WithContext(ctx)
	pending, err := repo.PendingObservations(now.Add(-30*time.Second), 200)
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
		if err := ctx.Err(); err != nil {
			return err
		}
		target, ok := targetByID[observation.TargetID]
		if !ok || !target.AutoBackfillEnabled ||
			observation.StartedAt.After(now.Add(-time.Duration(target.BackfillDelaySeconds)*time.Second)) {
			continue
		}
		if !observation.Success || !healthRelevantObservation(observation, target.EffectiveThresholds) {
			observation.ReconcileStatus = "not_applicable"
			if err := repo.SaveObservation(&observation); err != nil {
				return err
			}
			continue
		}
		grouped[target.ID] = append(grouped[target.ID], observation)
	}
	for targetID, items := range grouped {
		if err := ctx.Err(); err != nil {
			return err
		}
		target := targetByID[targetID]
		if target.UpstreamChannelID == 0 || target.UpstreamKeyID == 0 {
			if err := finishUnmatched(repo, items, "unavailable", now); err != nil {
				return err
			}
			continue
		}
		if shared[[2]int64{int64(target.UpstreamChannelID), target.UpstreamKeyID}] > 1 {
			if err := finishUnmatched(repo, items, "ambiguous", now); err != nil {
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
		usage, usageErr := s.reconciliationUsage(ctx, target.UpstreamChannelID, connector.MarginUsageQuery{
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
			if err := ctx.Err(); err != nil {
				return err
			}
			match := closestUsageRecord(items[i], records, used)
			if match == nil {
				items[i].ReconcileAttempts++
				if items[i].ReconcileAttempts >= 3 {
					items[i].ReconcileStatus = "not_found"
					reconciledAt := now
					items[i].ReconciledAt = &reconciledAt
				}
				if err := repo.SaveObservation(&items[i]); err != nil {
					return err
				}
				continue
			}
			used[match.RemoteID] = struct{}{}
			mergeUpstreamRecord(&items[i], *match, now)
			if err := repo.SaveObservation(&items[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

// A connector may block on its session lock even after cancellation. Keep the
// single lookup slot until it returns. Only the collecting goroutine writes
// observations, so a late response cannot update a later round.
func (s *Service) reconciliationUsage(ctx context.Context, channelID uint, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error) {
	if !s.reconcileBusy.CompareAndSwap(false, true) {
		return nil, errors.New("previous health reconciliation lookup still running")
	}
	type response struct {
		usage *connector.MarginUsageResult
		err   error
	}
	done := make(chan response, 1)
	go func() {
		result := response{err: ctx.Err()}
		if result.err == nil {
			result.usage, result.err = s.upstream.GetMarginUsage(ctx, channelID, query)
		}
		s.reconcileBusy.Store(false)
		done <- result
	}()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return result.usage, result.err
	}
}

func finishUnmatched(repo *storage.Health, items []storage.HealthObservation, status string, now time.Time) error {
	for i := range items {
		items[i].ReconcileStatus = status
		items[i].MatchConfidence = status
		items[i].ReconcileAttempts++
		items[i].ReconciledAt = &now
		if err := repo.SaveObservation(&items[i]); err != nil {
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

type probePlans map[uint]bool

func (s *Service) enabledProbePlans() (probePlans, error) {
	return loadEnabledProbePlans(s.repo)
}

func loadEnabledProbePlans(repo *storage.Health) (probePlans, error) {
	plans, err := repo.ListProbePlans()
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
	return supplementRecoveryHistory(s.repo, targets, previousByTarget, byTarget, queryStart)
}

func supplementRecoveryHistory(
	repo *storage.Health,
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
		rows, err := repo.RecoveryObservations(target.ID, previous.StateSince, queryStart, policy)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			byTarget[target.ID] = append(rows, byTarget[target.ID]...)
		}
	}
	return nil
}
