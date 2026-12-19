package storage

import (
	"time"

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

func (r *Health) UpsertProbeUsageRecords(records []HealthProbeUsageRecord) error {
	if len(records) == 0 {
		return nil
	}
	return r.db.Clauses(clause.OnConflict{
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
	}).Create(&records).Error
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
