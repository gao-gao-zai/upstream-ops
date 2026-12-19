package storage

import (
	"context"
	"fmt"
	"time"
)

// LegacyProbeUsage returns only rows written with the old numeric channel
// prefix. A rolling collection window may still contain these after an upgrade.
func (r *Health) LegacyProbeUsage(ctx context.Context, channelID uint, start, end time.Time) ([]HealthProbeUsageRecord, error) {
	var rows []HealthProbeUsageRecord
	query := r.nativeScope.upstream(r.db.WithContext(ctx).Model(&HealthProbeUsageRecord{}), "upstream_channel_id", false)
	if r.db.Dialector.Name() == "sqlite" {
		// Legacy SQLite datetime strings may include different UTC offsets.
		start, end = start.UTC().Add(-24*time.Hour), end.UTC().Add(24*time.Hour)
	}
	err := query.Select("upstream_channel_id, upstream_key_id, used_at, model_name, group_name, quota, prompt_tokens, completion_tokens, cache_tokens").
		Where("upstream_channel_id = ? AND used_at >= ? AND used_at < ? AND usage_key LIKE ?", channelID, start, end, fmt.Sprintf("%d:%%", channelID)).
		Find(&rows).Error
	return rows, err
}
