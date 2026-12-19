package health

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const probeUsageLookback = 2 * time.Hour

type probeUsageBatchSource interface {
	GetProbeUsageByKey(ctx context.Context, channelID uint, query connector.ProbeUsageQuery) (map[int64]*connector.MarginUsageResult, error)
}

type probeUsageKeySource interface {
	GetProbeUsageForKey(ctx context.Context, channelID uint, version string, query connector.MarginUsageQuery) (*connector.MarginUsageResult, error)
}

type probeUsageAccount struct {
	channelID uint
	version   string
}

type probeUsageGroup struct {
	probeUsageAccount
	keyIDs    []int64
	recordIDs map[int64]uint // supplier key ID -> original local lifecycle row
}

func groupProbeUsageKeys(keys []storage.HealthProbeKey, start time.Time) []*probeUsageGroup {
	var groups []*probeUsageGroup
	byAccount := make(map[probeUsageAccount]*probeUsageGroup)
	for _, key := range keys {
		if key.UpstreamChannelID == 0 || key.UpstreamKeyID <= 0 || key.AccountVersion == "" || key.CreatedAt.IsZero() ||
			(key.ReleasedAt != nil && key.ReleasedAt.Before(start)) {
			continue
		}
		account := probeUsageAccount{channelID: key.UpstreamChannelID, version: key.AccountVersion}
		group := byAccount[account]
		if group == nil {
			group = &probeUsageGroup{probeUsageAccount: account, recordIDs: make(map[int64]uint)}
			byAccount[account] = group
			groups = append(groups, group)
		}
		if _, exists := group.recordIDs[key.UpstreamKeyID]; !exists {
			group.keyIDs = append(group.keyIDs, key.UpstreamKeyID)
			group.recordIDs[key.UpstreamKeyID] = key.ID
		}
	}
	return groups
}

func (s *Service) CollectProbeUsage(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.probeUsageMu.Lock()
	defer s.probeUsageMu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.repo.BackfillProbeKeys(); err != nil {
		return err
	}
	keys, err := s.repo.ListProbeKeys()
	if err != nil {
		return err
	}
	now := s.now()
	start := now.Add(-probeUsageLookback)
	for _, group := range groupProbeUsageKeys(keys, start) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if matches, err := s.matchesProbeUsageAccount(ctx, group.probeUsageAccount); err != nil {
			return err
		} else if !matches {
			continue
		}
		results := s.fetchProbeUsage(ctx, group, start, now)
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(results) > 0 {
			if err := s.storeProbeUsage(ctx, group, results, start, now); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (s *Service) matchesProbeUsageAccount(ctx context.Context, account probeUsageAccount) (bool, error) {
	matches, err := s.repo.WithContext(ctx).ProbeKeyAccountMatches(storage.HealthProbeKey{
		UpstreamChannelID: account.channelID, AccountVersion: account.version,
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return matches, err
}

func (s *Service) fetchProbeUsage(ctx context.Context, group *probeUsageGroup, start, end time.Time) map[int64]*connector.MarginUsageResult {
	if batch, ok := s.upstream.(probeUsageBatchSource); ok && ctx.Err() == nil {
		results, err := batch.GetProbeUsageByKey(ctx, group.channelID, connector.ProbeUsageQuery{
			Start: start, End: end, AccountVersion: group.version, KeyIDs: group.keyIDs,
		})
		if err == nil {
			return results
		}
		// Never retry a failed page as N independent supplier scans.
		if !errors.Is(err, connector.ErrProbeUsageBatchUnsupported) {
			if s.log != nil {
				s.log.Warn("collect health probe usage batch failed", "upstream_channel_id", group.channelID, "key_count", len(group.keyIDs), "err", err)
			}
			return nil
		}
	}

	guarded, ok := s.upstream.(probeUsageKeySource)
	results := make(map[int64]*connector.MarginUsageResult)
	for _, keyID := range group.keyIDs {
		if ctx.Err() != nil {
			break
		}
		query := connector.MarginUsageQuery{Start: start, End: end, KeyID: keyID}
		var result *connector.MarginUsageResult
		var err error
		if ok {
			result, err = guarded.GetProbeUsageForKey(ctx, group.channelID, group.version, query)
		} else {
			result, err = s.upstream.GetMarginUsage(ctx, group.channelID, query)
		}
		if err != nil {
			if s.log != nil {
				s.log.Warn("collect health probe usage failed", "upstream_channel_id", group.channelID, "upstream_key_id", keyID, "err", err)
			}
			continue
		}
		if result != nil && len(result.Records) > 0 {
			results[keyID] = result
		}
	}
	return results
}

func (s *Service) storeProbeUsage(ctx context.Context, group *probeUsageGroup, results map[int64]*connector.MarginUsageResult, start, end time.Time) error {
	// No account or ingestion lock across supplier I/O. Re-read identity and
	// lifecycle before persisting, including releases and reassignments.
	unlock := storage.LockProbeKeyAccount(group.channelID)
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if matches, err := s.matchesProbeUsageAccount(ctx, group.probeUsageAccount); err != nil || !matches {
		return err
	}
	repo := s.repo.WithContext(ctx)
	keys, err := repo.ProbeKeysForUsage(group.channelID, group.version)
	if err != nil {
		return err
	}
	var accountRows []storage.HealthProbeUsageRecord
	var legacy probeChargeCounts
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		if group.recordIDs[key.UpstreamKeyID] != key.ID || key.CreatedAt.IsZero() ||
			(key.ReleasedAt != nil && key.ReleasedAt.Before(start)) {
			continue
		}
		result := results[key.UpstreamKeyID]
		records := probeUsageRecords(key, result, start, end)
		if len(records) == 0 {
			continue
		}
		if result.DisplayOnlyIDs {
			if legacy == nil {
				old, err := repo.LegacyProbeUsage(ctx, group.channelID, start, end)
				if err != nil {
					return err
				}
				legacy = legacyChargeCounts(old)
			}
			records = stableProbeCharges(records, group.version, legacy)
		}
		times := make([]time.Time, len(records))
		for i := range records {
			times[i] = records[i].UsedAt
		}
		plans, err := repo.ProbeKeyPlansAt(key.ID, times)
		if err != nil {
			return err
		}
		for i := range records {
			records[i].ProbePlanID = plans[i]
		}
		accountRows = append(accountRows, records...)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return repo.UpsertProbeUsageRecords(accountRows)
}

// Releasing a plan does not end a key's dedicated status. Keep usage in
// assignment gaps with a nil plan, but exclude spend before registration.
func probeUsageRecords(key storage.HealthProbeKey, result *connector.MarginUsageResult, start, end time.Time) []storage.HealthProbeUsageRecord {
	if result == nil || len(result.Records) == 0 {
		return nil
	}
	quotaPerUnit := result.QuotaPerUnit
	if quotaPerUnit <= 0 || math.IsNaN(quotaPerUnit) || math.IsInf(quotaPerUnit, 0) {
		return nil
	}
	// NewAPI reports Unix seconds. A system key cannot have earlier business
	// spend, but an adopted key's registration second is ambiguous.
	firstSecond := key.CreatedAt.Truncate(time.Second)
	if key.Source != "system" {
		firstSecond = firstSecond.Add(time.Second)
	}
	records := make([]storage.HealthProbeUsageRecord, 0, len(result.Records))
	seen := make(map[string]struct{}, len(result.Records))
	for _, item := range result.Records {
		if item.CreatedAt.Before(start) || !item.CreatedAt.Before(end) {
			continue
		}
		first := key.CreatedAt
		if item.CreatedAt.Nanosecond() == 0 {
			first = firstSecond
		}
		if item.CreatedAt.Before(first) {
			continue
		}
		// Overlapping pages may repeat rows. PostgreSQL cannot update a
		// conflict target twice in the same INSERT.
		var usageKey string
		if !result.DisplayOnlyIDs {
			usageKey = healthProbeUsageKey(key.UpstreamChannelID, key.UpstreamKeyID, item)
			if _, duplicate := seen[usageKey]; duplicate {
				continue
			}
			seen[usageKey] = struct{}{}
		}
		records = append(records, storage.HealthProbeUsageRecord{
			UsageKey:          usageKey,
			UpstreamChannelID: key.UpstreamChannelID,
			UpstreamKeyID:     key.UpstreamKeyID,
			UpstreamRecordID:  item.RemoteID,
			ModelName:         strings.TrimSpace(item.ModelName),
			GroupName:         strings.TrimSpace(item.GroupName),
			Quota:             item.Quota,
			QuotaPerUnit:      quotaPerUnit,
			ActualCost:        item.Quota / quotaPerUnit,
			PromptTokens:      item.PromptTokens,
			CompletionTokens:  item.CompletionTokens,
			CacheTokens:       item.CacheTokens,
			UsedAt:            item.CreatedAt,
			CollectedAt:       end,
		})
	}
	return records
}

func healthProbeUsageKey(channelID uint, keyID int64, item connector.MarginUsageRecord) string {
	if item.RemoteID > 0 {
		return fmt.Sprintf("%d:%d:%d", channelID, keyID, item.RemoteID)
	}
	return fmt.Sprintf(
		"%d:%d:%d:%s:%g:%d:%d:%d",
		channelID,
		keyID,
		item.CreatedAt.UnixNano(),
		strings.TrimSpace(item.ModelName),
		item.Quota,
		item.PromptTokens,
		item.CompletionTokens,
		item.CacheTokens,
	)
}
