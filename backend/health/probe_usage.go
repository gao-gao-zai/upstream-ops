package health

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

const probeUsageLookback = 2 * time.Hour

func (s *Service) CollectProbeUsage(ctx context.Context) error {
	s.probeUsageMu.Lock()
	defer s.probeUsageMu.Unlock()

	if err := s.repo.BackfillProbeKeys(); err != nil {
		return err
	}
	keys, err := s.repo.ListProbeKeys()
	if err != nil {
		return err
	}
	now := time.Now()
	start := now.Add(-probeUsageLookback)
	for _, key := range keys {
		matches, identityErr := s.repo.ProbeKeyAccountMatches(key)
		if identityErr != nil || !matches {
			continue
		}
		if key.UpstreamChannelID == 0 || key.UpstreamKeyID <= 0 || key.CreatedAt.IsZero() || (key.ReleasedAt != nil && key.ReleasedAt.Before(start)) {
			continue
		}
		result, usageErr := s.upstream.GetMarginUsage(ctx, key.UpstreamChannelID, connector.MarginUsageQuery{
			Start: start,
			End:   now,
			KeyID: key.UpstreamKeyID,
		})
		if usageErr != nil {
			if s.log != nil {
				s.log.Warn(
					"collect health probe usage failed",
					"probe_key_id", key.ID,
					"probe_key", key.Name,
					"upstream_channel_id", key.UpstreamChannelID,
					"upstream_key_id", key.UpstreamKeyID,
					"err", usageErr,
				)
			}
			continue
		}
		if result == nil || len(result.Records) == 0 {
			continue
		}
		quotaPerUnit := result.QuotaPerUnit
		if quotaPerUnit <= 0 || math.IsNaN(quotaPerUnit) || math.IsInf(quotaPerUnit, 0) {
			continue
		}
		records := make([]storage.HealthProbeUsageRecord, 0, len(result.Records))
		for _, item := range result.Records {
			if item.CreatedAt.Before(start) || !item.CreatedAt.Before(now) {
				continue
			}
			firstProbeUsage := key.CreatedAt
			if item.CreatedAt.Nanosecond() == 0 {
				// NewAPI reports Unix seconds: a timestamp represents the entire
				// second. A newly created system key has no earlier business spend,
				// so keep its first second. An adopted/legacy key may still have
				// business spend in its registration second; leave that ambiguous
				// bucket out instead of attributing it to probe consumption.
				firstProbeUsage = key.CreatedAt.Truncate(time.Second)
				if key.Source != "system" {
					firstProbeUsage = firstProbeUsage.Add(time.Second)
				}
			}
			if item.CreatedAt.Before(firstProbeUsage) {
				continue
			}
			planID, err := s.repo.ProbeKeyPlanAt(key.ID, item.CreatedAt)
			if err != nil {
				return err
			}
			records = append(records, storage.HealthProbeUsageRecord{
				UsageKey:          healthProbeUsageKey(key.UpstreamChannelID, key.UpstreamKeyID, item),
				ProbePlanID:       planID,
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
				CollectedAt:       now,
			})
		}
		if err := s.repo.UpsertProbeUsageRecords(records); err != nil {
			return err
		}
	}
	return nil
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
