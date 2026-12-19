package storage

import (
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (r *Health) CollectionStart(downstreamID uint, fallback time.Time) (time.Time, error) {
	// 先取该下游的 target id（小表，走 downstream_id 索引），再单独查大表。
	// 原来的 JOIN 会让 MySQL 走 (target_id, source, source_record_id) 唯一索引
	// 并对数万行做 filesort，实测 9s+ 的超慢查询正是它；拆成两步后可直接用
	// (source, started_at) 索引反向扫描，几乎 O(1)。
	var targetIDs []uint
	if err := r.db.Model(&HealthTarget{}).Where("downstream_id = ?", downstreamID).Pluck("id", &targetIDs).Error; err != nil {
		return fallback, err
	}
	if len(targetIDs) == 0 {
		return fallback, nil
	}
	var latest struct {
		StartedAt time.Time
	}
	result := r.db.Model(&HealthObservation{}).
		Select("started_at").
		Where("target_id IN ? AND source = ?", targetIDs, "downstream").
		Order("started_at DESC").
		Limit(1).
		Find(&latest)
	if result.Error != nil {
		return fallback, result.Error
	}
	if result.RowsAffected == 0 {
		return fallback, nil
	}
	// Re-read a short overlap so delayed downstream records are not skipped.
	return latest.StartedAt.Add(-2 * time.Minute), nil
}

func (r *Health) UpsertObservations(observations []HealthObservation) (int64, error) {
	if len(observations) == 0 {
		return 0, nil
	}
	conflictColumns := []clause.Column{
		{Name: "target_id"},
		{Name: "source"},
		{Name: "source_record_id"},
	}
	result := r.db.Clauses(clause.OnConflict{
		Columns: conflictColumns,
		DoUpdates: clause.AssignmentColumns([]string{
			"total_latency_ms",
			"output_duration_ms",
			"output_tps",
			"output_tps_estimated",
		}),
		Where: clause.Where{Exprs: []clause.Expression{
			clause.Expr{SQL: "health_observations.output_tps IS NULL AND excluded.output_tps IS NOT NULL"},
		}},
	}).CreateInBatches(observations, 200)
	if result.Error != nil {
		return result.RowsAffected, result.Error
	}
	// Historical compatible collectors could have treated a billed stream as
	// success without terminal evidence. An authoritative replay must be able to
	// correct that classification, while retaining bindings and reconciled usage.
	corrections := make([]HealthObservation, 0)
	for _, observation := range observations {
		if observation.Source == "downstream" && (observation.FailureOrigin == "unknown_outcome" || observation.FailureOrigin == "ignored_outcome" || observation.FailureOrigin == "health_ignored_failure") {
			corrections = append(corrections, observation)
		}
	}
	if len(corrections) > 0 {
		corrected := r.db.Clauses(clause.OnConflict{
			Columns:   conflictColumns,
			DoUpdates: clause.AssignmentColumns([]string{"success", "status_code", "error_class", "failure_origin", "reconcile_status", "output_tps", "output_duration_ms", "output_tps_estimated"}),
		}).CreateInBatches(corrections, 200)
		if corrected.Error != nil {
			return result.RowsAffected, corrected.Error
		}
	}

	groupBackfills := make([]HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == "downstream" && strings.TrimSpace(observation.DownstreamGroup) != "" {
			groupBackfills = append(groupBackfills, observation)
		}
	}
	if len(groupBackfills) == 0 {
		return result.RowsAffected, nil
	}
	groupResult := r.db.Clauses(clause.OnConflict{
		Columns:   conflictColumns,
		DoUpdates: clause.AssignmentColumns([]string{"downstream_group"}),
	}).CreateInBatches(groupBackfills, 200)
	return result.RowsAffected, groupResult.Error
}

func (r *Health) SaveObservation(observation *HealthObservation) error {
	return r.db.Save(observation).Error
}

func (r *Health) PendingObservations(before time.Time, limit int) ([]HealthObservation, error) {
	if limit <= 0 {
		limit = 200
	}
	query := r.db.Model(&HealthObservation{})
	if r.db.Dialector.Name() == "mysql" {
		query = query.Table("health_observations FORCE INDEX (idx_health_observation_pending_v2)")
	}
	var list []HealthObservation
	err := query.Where("source = ? AND reconcile_status = ? AND reconcile_attempts < 3 AND started_at <= ?",
		"downstream", "pending", before).
		Order("started_at ASC").Limit(limit).Find(&list).Error
	return list, err
}

// ProbeRetryAttempt marks a non-final physical attempt. Existing active_probe
// rows remain final observations; time proximity cannot identify old retries.
const ProbeRetryAttempt = "active_probe_retry"

const finalProbeAttempt = "active_probe"

// Filter before pagination, aggregation and projections that omit match_confidence.
// Legacy observations may have NULL instead of an empty marker.
func healthVerdicts(db *gorm.DB) *gorm.DB {
	return db.Where("(match_confidence IS NULL OR match_confidence <> ?)", ProbeRetryAttempt)
}

func (r *Health) verdictsInWindow(start, end time.Time) *gorm.DB {
	return healthVerdicts(r.db.Model(&HealthObservation{})).Where("started_at >= ? AND started_at < ?", start, end)
}

func (r *Health) Observations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.verdictsInWindow(start, end).Where("target_id IN ?", targetIDs).
		Order("started_at ASC").Find(&list).Error
	return list, err
}

func (r *Health) OverviewObservations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	return r.OverviewObservationsBounded(targetIDs, start, end, -1)
}

// OverviewObservationsBounded limits retained rows for a diagnostic query. A
// caller uses one extra row to distinguish a complete result from a scan cap.
func (r *Health) OverviewObservationsBounded(targetIDs []uint, start, end time.Time, limit int) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.scopedObservations(r.verdictsInWindow(start, end)).Limit(limit).Select([]string{
		"target_id",
		"source",
		"downstream_group",
		"success",
		"status_code",
		"error_class",
		"failure_origin",
		"upstream_record_id",
		"started_at",
		"first_token_ms",
		"total_latency_ms",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"output_tps",
	}).Where("target_id IN ?", targetIDs).
		Find(&list).Error
	return list, err
}

func (r *Health) MetricObservations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.scopedObservations(r.verdictsInWindow(start, end)).Select([]string{
		"target_id",
		"source",
		"probe_plan_id",
		"success",
		"status_code",
		"error_class",
		"failure_origin",
		"started_at",
		"first_token_ms",
		"total_latency_ms",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"output_tps",
		"match_confidence",
		"collected_at",
	}).Where("target_id IN ?", targetIDs).
		Find(&list).Error
	return list, err
}

type LatestHealthObservationTimes struct {
	Downstream *time.Time
	Upstream   *time.Time
}

func (r *Health) freshnessVerdicts() *gorm.DB {
	return healthVerdicts(r.db.Model(&HealthObservation{})).
		Where("failure_origin IS NULL OR failure_origin NOT IN ?", []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure"})
}

// Each branch has two scalar subqueries. Keep the SQL and bind count bounded.
const latestObservationBatchSize = 32

// Bind both leading index columns to constants. With a correlated target ID
// MySQL 8.4 can sort the entire target history despite ORDER BY ... LIMIT 1.
func (r *Health) mysqlLatestObservationAt(id uint, source string) *gorm.DB {
	query := r.freshnessVerdicts().
		Table("health_observations FORCE INDEX (idx_health_observation_target_source_started)").
		Select("started_at").
		Where("target_id = ? AND source = ?", id, source)
	if source == "upstream" {
		query = query.Where("match_confidence = ?", finalProbeAttempt)
	}
	return query.Order("started_at DESC").Limit(1)
}

// Use the scheduler's IDs directly, including observations without a target
// row. Each scalar result is NULL when no eligible verdict exists.
func (r *Health) mysqlLatestObservationQuery(ids []uint) *gorm.DB {
	const branch = "SELECT CAST(? AS UNSIGNED) AS target_id, (?) AS downstream, (?) AS upstream"
	args := make([]any, 0, 3*len(ids))
	for _, id := range ids {
		args = append(args, id, r.mysqlLatestObservationAt(id, "downstream"), r.mysqlLatestObservationAt(id, "upstream"))
	}
	return r.db.Raw(branch+strings.Repeat(" UNION ALL "+branch, len(ids)-1), args...)
}

func (r *Health) LatestObservationTimes(targetIDs []uint) (map[uint]LatestHealthObservationTimes, error) {
	result := make(map[uint]LatestHealthObservationTimes, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	if r.db.Dialector.Name() == "mysql" {
		for ids := range slices.Chunk(targetIDs, latestObservationBatchSize) {
			if err := r.db.Statement.Context.Err(); err != nil {
				return nil, err
			}
			var rows []struct {
				TargetID                     uint
				LatestHealthObservationTimes `gorm:"embedded"`
			}
			if err := r.mysqlLatestObservationQuery(ids).Scan(&rows).Error; err != nil {
				return nil, err
			}
			for _, row := range rows {
				if row.Downstream != nil || row.Upstream != nil {
					result[row.TargetID] = row.LatestHealthObservationTimes
				}
			}
		}
		return result, nil
	}
	query := r.freshnessVerdicts().
		Where("target_id IN ? AND source IN ?", targetIDs, []string{"downstream", "upstream"}).
		Where("source = ? OR match_confidence = ?", "downstream", finalProbeAttempt).
		Group("target_id, source")
	if r.db.Dialector.Name() == "sqlite" {
		var rows []struct {
			TargetID   uint
			Source     string
			LatestUnix int64 `gorm:"column:latest_unix"`
		}
		err := query.Select("target_id, source, MAX(unixepoch(started_at)) AS latest_unix").Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			entry := result[row.TargetID]
			value := time.Unix(row.LatestUnix, 0)
			if row.Source == "downstream" {
				entry.Downstream = &value
			} else if row.Source == "upstream" {
				entry.Upstream = &value
			}
			result[row.TargetID] = entry
		}
		return result, nil
	}
	var rows []struct {
		TargetID uint
		Source   string
		LatestAt time.Time `gorm:"column:latest_at"`
	}
	err := query.Select("target_id, source, MAX(started_at) AS latest_at").Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		entry := result[row.TargetID]
		value := row.LatestAt
		switch row.Source {
		case "downstream":
			entry.Downstream = &value
		case "upstream":
			entry.Upstream = &value
		}
		result[row.TargetID] = entry
	}
	return result, nil
}

// Match health/evidence.go before choosing a source or applying either LIMIT.
// The lower bound uses evidence time. Split at the metric query's start time
// by started_at so even a probe straddling the cutoff is read exactly once.
func (r *Health) recoveryVerdicts(targetID uint, since, cutoff time.Time, probes bool, filter *HealthObservationFilter) *gorm.DB {
	query := healthVerdicts(r.db.Model(&HealthObservation{})).
		Where("target_id = ? AND started_at < ?", targetID, cutoff).
		Where("failure_origin IS NULL OR failure_origin NOT IN ?", []string{
			"unknown_outcome", "ignored_outcome", "health_ignored_failure", "probe_unavailable", "probe_key_invalid",
		})
	if probes {
		return query.Where("source = ? AND LOWER(TRIM(match_confidence)) = ?", "upstream", finalProbeAttempt).
			Where("started_at >= ? OR (match_confidence = ? AND collected_at >= ?)", since, finalProbeAttempt, since).
			Order(clause.OrderBy{Expression: clause.Expr{
				SQL:  "CASE WHEN match_confidence = ? AND collected_at > started_at THEN collected_at ELSE started_at END DESC, id DESC",
				Vars: []any{finalProbeAttempt},
			}})
	}
	query = query.Where("source = ? AND started_at >= ?", "downstream", since)
	if len(filter.IgnoredStatusCodes) > 0 {
		query = query.Where("success = ? OR status_code IS NULL OR status_code NOT IN ?", true, filter.IgnoredStatusCodes)
	}
	if filter.IgnoreClientCancelled {
		query = query.Where("success = ? OR error_class IS NULL OR error_class <> ?", true, "client_cancelled")
	}
	return query.Order("started_at DESC, id DESC")
}

// RecoveryObservations retains the latest streak and enough distinct failures
// to decide whether the half-open circuit must reopen.
func (r *Health) RecoveryObservations(targetID uint, start, end time.Time, policy HealthThresholdPolicy) ([]HealthObservation, error) {
	NormalizeHealthThresholdPolicy(&policy)
	latestLimit := max(1, policy.HalfOpen.ConsecutiveProbeSuccesses+1)
	failureLimit := max(1, policy.HalfOpen.MaximumFailures) // Zero reopens on the first failure.
	probes := true
	query := func() *gorm.DB {
		return r.recoveryVerdicts(targetID, start, end, probes, policy.ObservationFilter)
	}
	var latest []HealthObservation
	if err := query().Limit(latestLimit).Find(&latest).Error; err != nil {
		return nil, err
	}
	if len(latest) == 0 {
		probes = false
		if err := query().Limit(latestLimit).Find(&latest).Error; err != nil {
			return nil, err
		}
	}
	seen := make(map[uint]bool, len(latest))
	failureCount := 0
	for _, row := range latest {
		seen[row.ID] = true
		if !row.Success {
			failureCount++
		}
	}
	if len(latest) == latestLimit && failureCount < failureLimit {
		var failures []HealthObservation
		if err := query().Where("success = ?", false).Limit(failureLimit).Find(&failures).Error; err != nil {
			return nil, err
		}
		// Both queries use the same descending order. Only older failures
		// can be missing from the latest rows.
		for _, row := range failures {
			if !seen[row.ID] {
				latest = append(latest, row)
			}
		}
	}
	slices.Reverse(latest)
	return latest, nil
}

func (r *Health) ObservationsPage(targetID uint, start, end time.Time, page, pageSize int) ([]HealthObservation, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	q := r.scopedObservations(r.verdictsInWindow(start, end)).Where("target_id = ?", targetID)
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var list []HealthObservation
	err := q.Order("started_at DESC").Offset((page - 1) * pageSize).Limit(pageSize).Find(&list).Error
	return list, total, err
}

func (r *Health) LatestObservation(targetID uint, source string) (*HealthObservation, error) {
	var observation HealthObservation
	q := healthVerdicts(r.db).Where("target_id = ?", targetID)
	if source != "" {
		q = q.Where("source = ?", source)
	}
	if err := q.Order("started_at DESC").Take(&observation).Error; err != nil {
		return nil, err
	}
	return &observation, nil
}

func (r *Health) DeleteObservationsBefore(cutoff time.Time) (int64, error) {
	result := r.db.Where("started_at < ?", cutoff).Delete(&HealthObservation{})
	return result.RowsAffected, result.Error
}
