package storage

import (
	"slices"
	"sort"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type ProbeConsumptionObservation struct {
	ProbeRequestID   string
	ProbePlanID      *uint
	Success          bool
	PromptTokens     *int64
	CompletionTokens *int64
	CacheTokens      *int64
	StartedAt        time.Time
	MatchConfidence  string
}

// ProbeConsumptionObservations includes intermediate attempts and fan-out rows.
// Consumption aggregation deduplicates shared rows by physical request ID.
func (r *Health) ProbeConsumptionObservations(start, end time.Time) ([]ProbeConsumptionObservation, error) {
	var list []ProbeConsumptionObservation
	query := r.nativeScope.upstream(r.db.Model(&HealthObservation{}), "upstream_channel_id", false)
	err := query.Select([]string{
		"probe_request_id",
		"probe_plan_id",
		"success",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"started_at",
		"match_confidence",
	}).Where(
		"source = ? AND match_confidence IN ? AND started_at >= ? AND started_at < ?",
		"upstream", []string{finalProbeAttempt, ProbeRetryAttempt}, start, end,
	).Order("started_at ASC").Find(&list).Error
	return list, err
}

// ProbeKeyPlansAt applies ProbeKeyPlanAt's ownership rules in input order.
// Read one enclosing window, including the final whole-second bucket even
// when a later, more precise timestamp falls inside it.
func (r *Health) ProbeKeyPlansAt(recordID uint, usedAt []time.Time) ([]*uint, error) {
	plans := make([]*uint, len(usedAt))
	if len(usedAt) == 0 {
		return plans, nil
	}
	start, end := usedAt[0].UTC(), usedAt[0].UTC()
	for _, at := range usedAt[1:] {
		if at.Before(start) {
			start = at.UTC()
		}
		if at.After(end) {
			end = at.UTC()
		}
	}
	end = end.Truncate(time.Second).Add(time.Second)
	if r.db.Dialector.Name() == "sqlite" {
		// SQLite compares datetime text by wall clock. Legacy assignments
		// can include local offsets. Filter and sort by instant below.
		start, end = start.Add(-24*time.Hour), end.Add(24*time.Hour)
	}
	var rows []HealthProbeKeyAssignment
	query := r.db.Select("plan_id", "valid_from", "valid_until").
		Where("probe_key_id = ? AND valid_from < ? AND (valid_until IS NULL OR valid_until > ?)", recordID, end, start)
	if r.nativeScope != nil && !r.nativeScope.AllUpstreams {
		keys := r.nativeScope.upstream(r.db.Model(&HealthProbeKey{}), "upstream_channel_id", false)
		query = query.Where("probe_key_id IN (?)", keys.Select("id"))
	}
	if err := query.Find(&rows).Error; err != nil {
		return nil, err
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ValidFrom.Before(rows[j].ValidFrom) })

	// For every prefix ordered by valid_from, only the two longest-lived
	// distinct plans matter. If the second still overlaps, ownership is
	// ambiguous. This avoids scanning every assignment per usage record.
	type owners struct{ first, second *HealthProbeKeyAssignment }
	outlasts := func(a, b *HealthProbeKeyAssignment) bool {
		return b == nil || (b.ValidUntil != nil && (a.ValidUntil == nil || a.ValidUntil.After(*b.ValidUntil)))
	}
	prefix := make([]owners, len(rows)+1)
	for i := range rows {
		a, pair := &rows[i], prefix[i]
		if outlasts(a, pair.first) {
			if pair.first != nil && pair.first.PlanID != a.PlanID {
				pair.second = pair.first
			}
			pair.first = a
		} else if a.PlanID != pair.first.PlanID && outlasts(a, pair.second) {
			pair.second = a
		}
		prefix[i+1] = pair
	}
	for i, at := range usedAt {
		// Keep the original provider precision. In particular, rounding a
		// subsecond point to a DB column's precision can turn it into a bucket.
		n := sort.Search(len(rows), func(j int) bool {
			if at.Nanosecond() == 0 {
				return !rows[j].ValidFrom.Before(at.Add(time.Second))
			}
			return rows[j].ValidFrom.After(at)
		})
		active := func(a *HealthProbeKeyAssignment) bool {
			return a != nil && (a.ValidUntil == nil || a.ValidUntil.After(at))
		}
		if pair := prefix[n]; active(pair.first) && !active(pair.second) {
			id := pair.first.PlanID
			plans[i] = &id
		}
	}
	return plans, nil
}

const probeUsageBatchSize = 200

func (r *Health) UpsertProbeUsageRecords(records []HealthProbeUsageRecord) error {
	if len(records) == 0 {
		return nil
	}
	conflict := clause.OnConflict{
		Columns: []clause.Column{{Name: "usage_key"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"upstream_channel_id",
			"upstream_key_id",
			"upstream_record_id",
			"model_name",
			"group_name",
			"quota",
			"quota_per_unit",
			"actual_cost",
			"prompt_tokens",
			"completion_tokens",
			"cache_tokens",
			"used_at",
			"collected_at",
			"updated_at",
		}),
	}
	// Bound SQL parameters without committing a partial usage collection
	// if a later batch fails, even with GORM default transactions disabled.
	return r.db.Transaction(func(tx *gorm.DB) error {
		for batch := range slices.Chunk(records, probeUsageBatchSize) {
			if err := tx.Clauses(conflict).Create(&batch).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

type ProbeUsageAggregateRow struct {
	ProbePlanID      *uint   `gorm:"column:probe_plan_id"`
	UsageRecordCount int     `gorm:"column:usage_record_count"`
	ActualCost       float64 `gorm:"column:actual_cost"`
}

func (r *Health) ProbeUsageAggregates(start, end time.Time) ([]ProbeUsageAggregateRow, error) {
	var rows []ProbeUsageAggregateRow
	err := r.nativeScope.upstream(r.db.Model(&HealthProbeUsageRecord{}), "upstream_channel_id", false).
		Select("probe_plan_id, COUNT(*) AS usage_record_count, COALESCE(SUM(actual_cost), 0) AS actual_cost").
		Where("used_at >= ? AND used_at < ?", start, end).
		Group("probe_plan_id").Scan(&rows).Error
	return rows, err
}

func (r *Health) ProbeUsageRecords(start, end time.Time) ([]HealthProbeUsageRecord, error) {
	var list []HealthProbeUsageRecord
	err := r.db.Where("used_at >= ? AND used_at < ?", start, end).
		Order("used_at ASC, id ASC").
		Find(&list).Error
	return list, err
}

func (r *Health) DeleteProbeUsageBefore(cutoff time.Time) (int64, error) {
	result := r.db.Where("used_at < ?", cutoff).Delete(&HealthProbeUsageRecord{})
	return result.RowsAffected, result.Error
}
