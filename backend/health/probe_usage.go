package health

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

const probeUsageLookback = 2 * time.Hour

func (s *Service) CollectProbeUsage(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	plans, err := s.repo.ListProbePlans()
	if err != nil {
		return err
	}
	now := time.Now()
	start := now.Add(-probeUsageLookback)
	for _, plan := range plans {
		if !plan.ProbeOnly || plan.UpstreamChannelID == 0 || plan.UpstreamKeyID <= 0 {
			continue
		}
		result, usageErr := s.upstream.GetMarginUsage(ctx, plan.UpstreamChannelID, connector.MarginUsageQuery{
			Start: start,
			End:   now,
			KeyID: plan.UpstreamKeyID,
		})
		if usageErr != nil {
			if s.log != nil {
				s.log.Warn(
					"collect health probe usage failed",
					"plan_id", plan.ID,
					"plan", plan.Name,
					"upstream_channel_id", plan.UpstreamChannelID,
					"upstream_key_id", plan.UpstreamKeyID,
					"err", usageErr,
				)
			}
			continue
		}
		if result == nil || len(result.Records) == 0 {
			continue
		}
		quotaPerUnit := result.QuotaPerUnit
		if quotaPerUnit <= 0 {
			quotaPerUnit = 1
		}
		records := make([]storage.HealthProbeUsageRecord, 0, len(result.Records))
		for _, item := range result.Records {
			if item.CreatedAt.Before(start) || !item.CreatedAt.Before(now) {
				continue
			}
			planID := plan.ID
			records = append(records, storage.HealthProbeUsageRecord{
				UsageKey:          healthProbeUsageKey(plan.UpstreamChannelID, plan.UpstreamKeyID, item),
				ProbePlanID:       &planID,
				UpstreamChannelID: plan.UpstreamChannelID,
				UpstreamKeyID:     plan.UpstreamKeyID,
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
