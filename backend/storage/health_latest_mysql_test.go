package storage

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// Use a separate disposable MySQL 8.4 database (health_latest_test?parseTime=true).
// The health package's database matrix can run concurrently in health_ops_test.
func TestHealthLatestObservationTimesMySQL(t *testing.T) {
	dsn := os.Getenv("TEST_HEALTH_LATEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_HEALTH_LATEST_MYSQL_DSN not configured")
	}
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		t.Fatal("cannot open isolated MySQL")
	}
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	// Keep the handler counters and both measured workloads on one session.
	pool.SetMaxOpenConns(1)
	pool.SetMaxIdleConns(1)
	var name, version string
	require.NoError(t, db.Raw("SELECT DATABASE(), VERSION()").Row().Scan(&name, &version))
	require.Equal(t, "health_latest_test", name, "only the dedicated disposable database is permitted")
	t.Logf("MySQL %s", version)
	require.False(t, db.Migrator().HasTable(&HealthObservation{}))
	require.NoError(t, db.Migrator().CreateTable(&HealthObservation{}))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(&HealthObservation{})) })
	repo := NewHealth(db)
	checkLatestObservationCases(t, repo)
	t.Run("CancelAfterFirstBatch", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		trace := &latestBatchTrace{Interface: logger.Discard, cancel: cancel}
		scoped := NewHealth(db.Session(&gorm.Session{Logger: trace})).WithContext(ctx)
		ids := make([]uint, 2*latestObservationBatchSize+1)
		for i := range ids {
			ids[i] = uint(i + 1)
		}
		got, err := scoped.LatestObservationTimes(ids)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, got, "partial freshness results must not reach the scheduler")
		require.Equal(t, []int64{latestObservationBatchSize}, trace.rows)
	})
	sparse := seedSparseLatestTargets(t, repo)
	before := sparseLatestReads(t, repo, sparse)
	compareLatestObservationPlans(t, repo)
	after := sparseLatestReads(t, repo, sparse)
	t.Logf("sparse targets=%d, Handler_read_* before/after 32000 unrelated observations: %d/%d", len(sparse), before, after)
	// Allow small changes in plan overhead, but no scan of unrelated probes
	// for each target whose final probe is missing or very old.
	require.LessOrEqual(t, after, before+16*uint64(len(sparse)))
}

// GORM traces Scan after consuming and closing the rows, so cancellation
// happens between batches without relying on query timings.
type latestBatchTrace struct {
	logger.Interface
	cancel context.CancelFunc
	rows   []int64
}

func (l *latestBatchTrace) Trace(_ context.Context, _ time.Time, result func() (string, int64), _ error) {
	_, rows := result()
	l.rows = append(l.rows, rows)
	l.cancel()
}

func checkLatestObservationCases(t *testing.T, repo *Health) {
	t.Helper()
	old := time.Date(2020, 1, 1, 0, 0, 0, 123000000, time.UTC)
	final := old.Add(time.Second)
	later := old.AddDate(5, 0, 0)
	rows := []HealthObservation{
		{TargetID: 1, Source: "downstream", SourceRecordID: "legacy", StartedAt: old},
		{TargetID: 1, Source: "downstream", SourceRecordID: "retry", StartedAt: later, MatchConfidence: ProbeRetryAttempt},
		{TargetID: 1, Source: "upstream", SourceRecordID: "final", StartedAt: final, MatchConfidence: finalProbeAttempt},
		{TargetID: 1, Source: "upstream", SourceRecordID: "retry", StartedAt: later, MatchConfidence: ProbeRetryAttempt},
		{TargetID: 1, Source: "upstream", SourceRecordID: "passive", StartedAt: later, MatchConfidence: "probable"},
		{TargetID: 2, Source: "upstream", SourceRecordID: "retry", StartedAt: later, MatchConfidence: ProbeRetryAttempt},
		{TargetID: 3, Source: "downstream", SourceRecordID: "one", StartedAt: old},
		{TargetID: 4, Source: "upstream", SourceRecordID: "two", StartedAt: final, MatchConfidence: finalProbeAttempt},
		{TargetID: 5, Source: "downstream", SourceRecordID: "unrequested", StartedAt: later},
	}
	for _, origin := range []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure"} {
		for _, source := range []string{"downstream", "upstream"} {
			rows = append(rows, HealthObservation{TargetID: 1, Source: source, SourceRecordID: origin,
				StartedAt: later, MatchConfidence: finalProbeAttempt, FailureOrigin: origin})
		}
	}
	for i := range rows {
		rows[i].CollectedAt = later
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	require.NoError(t, repo.db.Model(&rows[0]).Updates(map[string]any{"failure_origin": nil, "match_confidence": nil}).Error)
	require.NoError(t, repo.db.Model(&rows[2]).Update("failure_origin", nil).Error)

	empty, err := repo.LatestObservationTimes(nil)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	ids := []uint{1, 2, 3, 1}
	for len(ids) < 4*latestObservationBatchSize {
		ids = append(ids, uint(10000+len(ids)))
	}
	ids = append(ids, 4) // A one-ID final batch must be processed as well.
	got, err := repo.LatestObservationTimes(ids)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.NotNil(t, got[1].Downstream)
	require.NotNil(t, got[1].Upstream)
	require.True(t, old.Equal(*got[1].Downstream))
	require.True(t, final.Equal(*got[1].Upstream))
	require.Nil(t, got[3].Upstream)
	require.Equal(t, got[1].Downstream, got[3].Downstream)
	require.Nil(t, got[4].Downstream)
	require.Equal(t, got[1].Upstream, got[4].Upstream)
	require.Equal(t, groupedLatestTimes(t, repo.db, ids), got)
}

// Retain the previous query as an independent oracle and performance baseline.
func groupedLatestQuery(db *gorm.DB, ids []uint) *gorm.DB {
	return db.Table("health_observations FORCE INDEX (idx_health_observation_target_source_started)").
		Select("target_id, source, MAX(started_at) AS latest_at").
		Where("(match_confidence IS NULL OR match_confidence <> ?)", ProbeRetryAttempt).
		Where("target_id IN ? AND source IN ?", ids, []string{"downstream", "upstream"}).
		Where("failure_origin IS NULL OR failure_origin NOT IN ?", []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure"}).
		Where("source = ? OR match_confidence = ?", "downstream", finalProbeAttempt).
		Group("target_id, source")
}

func groupedLatestTimes(t *testing.T, db *gorm.DB, ids []uint) map[uint]LatestHealthObservationTimes {
	t.Helper()
	var rows []struct {
		TargetID uint
		Source   string
		LatestAt time.Time
	}
	require.NoError(t, groupedLatestQuery(db, ids).Scan(&rows).Error)
	result := make(map[uint]LatestHealthObservationTimes, len(ids))
	for _, row := range rows {
		value := result[row.TargetID]
		if row.Source == "downstream" {
			value.Downstream = &row.LatestAt
		} else {
			value.Upstream = &row.LatestAt
		}
		result[row.TargetID] = value
	}
	return result
}

func latestHandlerReads(t *testing.T, db *gorm.DB) uint64 {
	t.Helper()
	var counters []struct {
		VariableName string `gorm:"column:Variable_name"`
		Value        uint64 `gorm:"column:Value"`
	}
	require.NoError(t, db.Raw("SHOW SESSION STATUS LIKE 'Handler_read_%'").Scan(&counters).Error)
	require.NotEmpty(t, counters)
	var sum uint64
	for _, counter := range counters {
		sum += counter.Value
	}
	return sum
}

func seedSparseLatestTargets(t *testing.T, repo *Health) []uint {
	t.Helper()
	old := time.Date(2021, 1, 1, 0, 0, 0, 0, time.UTC)
	var rows []HealthObservation
	ids := make([]uint, 32)
	for i := range ids {
		id := uint(201 + i)
		ids[i] = id
		add := func(source, confidence, origin string, at time.Time) {
			rows = append(rows, HealthObservation{TargetID: id, Source: source, SourceRecordID: source + confidence + origin,
				MatchConfidence: confidence, FailureOrigin: origin, StartedAt: at, CollectedAt: at})
		}
		add("downstream", "", "", old)
		// Equal groups with no probe, retry only, excluded final, and an old
		// valid final hidden behind a newer excluded observation.
		switch i % 4 {
		case 1:
			add("upstream", ProbeRetryAttempt, "", old)
		case 2, 3:
			add("upstream", finalProbeAttempt, "ignored_outcome", old.Add(time.Hour))
			if i%4 == 3 {
				add("upstream", finalProbeAttempt, "", old)
			}
		}
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	return ids
}

func sparseLatestReads(t *testing.T, repo *Health, ids []uint) uint64 {
	t.Helper()
	before := latestHandlerReads(t, repo.db)
	got, err := repo.LatestObservationTimes(ids)
	require.NoError(t, err)
	delta := latestHandlerReads(t, repo.db) - before
	require.Positive(t, delta)
	require.Len(t, got, len(ids))
	require.Equal(t, groupedLatestTimes(t, repo.db, ids), got)
	for i, id := range ids {
		require.Equal(t, i%4 == 3, got[id].Upstream != nil, "target %d", id)
	}
	return delta
}

func compareLatestObservationPlans(t *testing.T, repo *Health) {
	t.Helper()
	db := repo.db
	// 32 targets x 1,000 observations. The last valid record in each direction
	// is behind a mix of excluded outcomes, non-final attempts and other sources.
	require.NoError(t, db.Exec(`
INSERT INTO health_observations
    (target_id, source, source_record_id, downstream_channel_id, channel_name,
     success, started_at, collected_at, match_confidence, failure_origin)
WITH RECURSIVE
    targets(id) AS (SELECT 101 UNION ALL SELECT id + 1 FROM targets WHERE id < 132),
    ticks(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM ticks WHERE n < 1000)
SELECT id, IF(n % 4 = 0, 'upstream', 'downstream'), CAST(n AS CHAR), id, 'fixture',
       1, TIMESTAMPADD(SECOND, n, '2026-01-01 00:00:00'), '2026-01-02 00:00:00',
       CASE WHEN n % 12 = 0 THEN 'active_probe_retry' WHEN n % 4 = 0 THEN 'active_probe' ELSE NULL END,
       IF(n >= 997, 'unknown_outcome', NULL)
FROM targets CROSS JOIN ticks`).Error)
	ids := make([]uint, 32)
	for i := range ids {
		ids[i] = uint(101 + i)
	}
	baseline := func() map[uint]LatestHealthObservationTimes { return groupedLatestTimes(t, db, ids) }
	indexed := func() map[uint]LatestHealthObservationTimes {
		got, err := repo.LatestObservationTimes(ids)
		require.NoError(t, err)
		return got
	}
	// Warm both paths and compare results before measuring.
	want := baseline()
	require.Len(t, want, len(ids))
	require.Equal(t, want, indexed())
	// MySQL may evaluate constant scalar subqueries before displaying the
	// UNION plan. Also show the two underlying index walks independently.
	for _, plan := range []struct {
		name  string
		query *gorm.DB
	}{
		{"grouped", groupedLatestQuery(db, ids)},
		{"indexed downstream", repo.mysqlLatestObservationAt(ids[0], "downstream")},
		{"indexed upstream", repo.mysqlLatestObservationAt(ids[0], "upstream")},
		{"indexed", repo.mysqlLatestObservationQuery(ids)},
	} {
		var tree string
		require.NoError(t, db.Raw("EXPLAIN ANALYZE ?", plan.query).Row().Scan(&tree))
		t.Logf("%s plan:\n%s", plan.name, tree)
	}
	measure := func(label string, run func() map[uint]LatestHealthObservationTimes) uint64 {
		before := latestHandlerReads(t, db)
		start := time.Now()
		for range 3 {
			run()
		}
		elapsed := time.Since(start)
		delta := latestHandlerReads(t, db) - before
		t.Logf("%s: 3 runs, 32 targets, 32000 rows, elapsed=%s, Handler_read_* delta=%d", label, elapsed, delta)
		return delta
	}
	groupedReads := measure("grouped", baseline)
	indexedReads := measure("indexed", indexed)
	// Clock timings depend on host load. Enforce the reduction in storage
	// engine reads instead of a wall-clock threshold.
	require.Positive(t, indexedReads)
	require.Less(t, indexedReads, groupedReads/10, "queries must skip historical rows on dense targets")
}
