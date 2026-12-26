package health

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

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

	inventory, err := s.syncTargets(ctx)
	if err != nil {
		return fmt.Errorf("同步健康监控渠道: %w", err)
	}
	if force {
		inventory = nil // demand runs only on a scheduled collection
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
		return s.finishCollection(ctx, activeTargets, now, *settings, inventory)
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
	logs, complete, readErr := s.healthLogs(ctx, start, now)
	if readErr != nil && len(logs) == 0 {
		return readErr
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
	if !complete || readErr != nil {
		inventory = nil
	}
	if err := s.finishCollection(ctx, activeTargets, now, *settings, inventory); err != nil {
		return err
	}
	s.publish(ctx, eventbus.Event{
		Type: "health.collect.completed", Source: "health", Summary: "渠道健康采集完成",
		Data: map[string]any{"channels": len(collectTargets), "remote_logs": len(logs), "inserted": inserted, "complete": complete},
	})
	if readErr != nil && s.log != nil {
		// Transport errors may include the downstream URL or response body.
		s.log.WarnContext(ctx, "health collect partially completed", "logs", len(logs), "error_type", fmt.Sprintf("%T", readErr))
	}
	return nil
}

// Reconciliation and probes run even when no passive poll is due. Their
// failures are best effort; snapshot refresh determines collection success.
func (s *Service) finishCollection(ctx context.Context, targets []storage.HealthTarget, now time.Time, settings storage.HealthSettings, inventory []downstream.RemoteChannel) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Leave a quarter of the remaining round (at most 15s) to age quiet
	// channels and evaluate passive evidence. Never extend a caller deadline.
	optional := ctx
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(15*time.Second, time.Until(deadline)/4)
		var cancel context.CancelFunc
		optional, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	if err := s.reconcilePending(optional, targets, now); err != nil && s.log != nil {
		s.log.Warn("health upstream reconciliation failed", "err", err)
	}
	if err := s.backfillStaleTargets(optional, targets, s.now(), settings); err != nil {
		if s.log != nil {
			s.log.Warn("health stale target backfill failed", "err", err)
		}
	} else if len(inventory) != 0 && s.now().Sub(now) < time.Minute {
		if err := s.backfillDemand(optional, targets, inventory, settings); err != nil && s.log != nil {
			s.log.Warn("health demand probe deferred", "error_type", fmt.Sprintf("%T", err))
		}
	}
	return s.refreshSnapshots(ctx, s.now())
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
