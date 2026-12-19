package storage

import (
	"context"
	"errors"
	"slices"
	"time"
)

func (r *Health) AgentTarget(ctx context.Context) (*HealthTarget, error) {
	if r.nativeScope == nil || r.nativeScope.DownstreamID == 0 || len(r.nativeScope.GatewayIDs) != 1 {
		return nil, errors.New("channel-bound native scope required")
	}
	var target HealthTarget
	if err := r.nativeScope.gateway(r.db.WithContext(ctx)).First(&target).Error; err != nil {
		return nil, err
	}
	settings, err := r.Settings()
	if err != nil {
		return nil, err
	}
	hydrateHealthTarget(&target, *settings)
	return &target, nil
}

// AgentHistory returns a fixed, scoped window with a stable tie breaker. It
// never counts or offsets and never loads raw error text.
func (r *Health) AgentHistory(ctx context.Context, targetID uint, start, end time.Time, kinds []string, limit int) ([]HealthObservation, error) {
	var rows []HealthObservation
	if r.nativeScope == nil || r.nativeScope.DownstreamID == 0 || len(r.nativeScope.GatewayIDs) != 1 {
		return nil, errors.New("channel-bound native scope required")
	}
	targets := r.nativeScope.gateway(r.db.Model(&HealthTarget{})).Select("id")
	q := healthVerdicts(r.db.WithContext(ctx)).Where("target_id = ? AND target_id IN (?) AND started_at >= ? AND started_at < ?", targetID, targets, start, end)
	if r.nativeScope != nil && !r.nativeScope.AllUpstreams {
		q = q.Where("(upstream_channel_id IN ? OR (upstream_channel_id = 0 AND source = ?))", r.nativeScope.UpstreamIDs, "downstream")
	}
	if len(kinds) > 0 {
		if slices.Contains(kinds, "probe") {
			sources := make([]string, 0, len(kinds))
			for _, kind := range kinds {
				if kind != "probe" {
					sources = append(sources, kind)
				}
			}
			q = q.Where("(source IN ? OR (source = ? AND match_confidence = ?))", sources, "upstream", "active_probe")
		} else {
			q = q.Where("source IN ?", kinds)
		}
	}
	err := q.Select("id", "target_id", "source", "success", "status_code", "error_class", "failure_origin", "started_at", "first_token_ms", "total_latency_ms", "upstream_channel_id", "match_confidence", "collected_at").Order("started_at DESC").Order("id DESC").Limit(min(max(limit, 1), 2001)).Find(&rows).Error
	return rows, err
}

func (r *Health) AgentTransitions(ctx context.Context, targetID uint, start, end time.Time, limit int) ([]HealthStateTransition, error) {
	var rows []HealthStateTransition
	if r.nativeScope == nil || !r.nativeScope.AllUpstreams {
		return rows, nil
	}
	targets := r.nativeScope.targets(r.db.Model(&HealthTarget{})).Select("id")
	err := r.db.WithContext(ctx).Select("id", "target_id", "from_state", "to_state", "changed_at").Where("target_id = ? AND target_id IN (?) AND changed_at >= ? AND changed_at < ?", targetID, targets, start, end).Order("changed_at DESC").Order("id DESC").Limit(min(max(limit, 1), 2001)).Find(&rows).Error
	return rows, err
}
