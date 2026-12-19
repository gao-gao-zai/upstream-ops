package storage

import (
	"errors"
	"slices"
	"sort"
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

const latestObservationBatchSize = 128

// The scheduler supplies eligible IDs. Drive both lookups from those IDs, even
// for historical observations with no current target row. Filtering before
// LIMIT lets each index walk back as far as needed to find a valid verdict.
func (r *Health) mysqlLatestObservationQuery(ids []uint) *gorm.DB {
	latest := func() *gorm.DB {
		// Both directions must seek by target first. A source-wide probe
		// index scans unrelated history for every target missing a verdict.
		return r.freshnessVerdicts().
			Table("health_observations FORCE INDEX (idx_health_observation_target_source_started)").
			Select("started_at").
			Where("health_observations.target_id = requested.target_id").
			Order("started_at DESC").Limit(1)
	}
	downstream := latest().Where("source = ?", "downstream")
	upstream := latest().Where("source = ? AND match_confidence = ?", "upstream", finalProbeAttempt)

	// Bound the number of UNION branches per statement. Only placeholders are
	// repeated; CAST preserves the unsigned index type on prepared statements.
	requested := "SELECT CAST(? AS UNSIGNED) AS target_id" + strings.Repeat(" UNION ALL SELECT CAST(? AS UNSIGNED)", len(ids)-1)
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return r.db.Raw("SELECT requested.target_id, (?) AS downstream, (?) AS upstream FROM (?) AS requested",
		downstream, upstream, gorm.Expr(requested, args...))
}

func (r *Health) LatestObservationTimes(targetIDs []uint) (map[uint]LatestHealthObservationTimes, error) {
	result := make(map[uint]LatestHealthObservationTimes, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	if r.db.Dialector.Name() == "mysql" {
		for ids := range slices.Chunk(targetIDs, latestObservationBatchSize) {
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

// RecoveryObservations returns only the recent evidence needed to evaluate a
// channel recovering from open/half-open. It intentionally bounds the result;
// the full history remains available through Observations and is never deleted.
func (r *Health) RecoveryObservations(targetID uint, start, end time.Time, policy HealthThresholdPolicy) ([]HealthObservation, error) {
	NormalizeHealthThresholdPolicy(&policy)
	targetVerdicts := func() *gorm.DB {
		return r.verdictsInWindow(start, end).Where("target_id = ?", targetID)
	}
	useActiveProbes := false
	var probe HealthObservation
	err := targetVerdicts().Select("id").Where("source = ? AND match_confidence = ?", "upstream", finalProbeAttempt).
		Order("started_at DESC").Take(&probe).Error
	switch {
	case err == nil:
		useActiveProbes = true
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return nil, err
	}
	baseQuery := func() *gorm.DB {
		query := targetVerdicts()
		if useActiveProbes {
			return query.Where("source = ? AND match_confidence = ?", "upstream", finalProbeAttempt)
		}
		query = query.Where("source = ?", "downstream")
		filter := policy.ObservationFilter
		if len(filter.IgnoredStatusCodes) > 0 {
			query = query.Where("success = ? OR status_code NOT IN ?", true, filter.IgnoredStatusCodes)
		}
		if filter.IgnoreClientCancelled {
			query = query.Where("success = ? OR error_class <> ?", true, "client_cancelled")
		}
		return query
	}
	latestLimit := policy.HalfOpen.ConsecutiveProbeSuccesses + 1
	if latestLimit < 1 {
		latestLimit = 1
	}
	var latest []HealthObservation
	if err := baseQuery().Order("started_at DESC, id DESC").Limit(latestLimit).Find(&latest).Error; err != nil {
		return nil, err
	}
	var failures []HealthObservation
	if policy.HalfOpen.MaximumFailures > 0 {
		if err := baseQuery().Where("success = ?", false).
			Order("started_at DESC, id DESC").
			Limit(policy.HalfOpen.MaximumFailures).
			Find(&failures).Error; err != nil {
			return nil, err
		}
	}
	byID := make(map[uint]HealthObservation, len(latest)+len(failures))
	for _, row := range append(latest, failures...) {
		byID[row.ID] = row
	}
	list := make([]HealthObservation, 0, len(byID))
	for _, row := range byID {
		list = append(list, row)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].StartedAt.Equal(list[j].StartedAt) {
			return list[i].ID < list[j].ID
		}
		return list[i].StartedAt.Before(list[j].StartedAt)
	})
	return list, nil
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
