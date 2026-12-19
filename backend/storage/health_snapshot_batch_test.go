package storage

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func batchTestSnapshots(n int, now time.Time) []HealthSnapshot {
	rows := make([]HealthSnapshot, n)
	for i := range rows {
		rows[i] = HealthSnapshot{
			TargetID: uint(i + 1), State: HealthStateHealthy, Reason: "ready", PolicyVersion: 3,
			WindowStart: now.Add(-time.Minute), WindowEnd: now, EvaluatedAt: now,
		}
	}
	return rows
}

func TestSaveSnapshotsMatchesSingleWrites(t *testing.T) {
	single, batch := openHealthTestDB(t), openHealthTestDB(t)
	compare := func(rows []HealthSnapshot) {
		t.Helper()
		expected := slices.Clone(rows)
		want := make(map[uint]*HealthStateTransition)
		for i := range expected {
			tr, err := single.SaveSnapshot(&expected[i])
			require.NoError(t, err)
			if tr != nil {
				want[tr.TargetID] = tr
			}
		}
		got, err := batch.SaveSnapshots(rows)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, expected, rows)
		before, err := single.ListSnapshots()
		require.NoError(t, err)
		after, err := batch.ListSnapshots()
		require.NoError(t, err)
		require.Equal(t, before, after)
		for _, row := range rows {
			history, err := single.Transitions(row.TargetID, 10)
			require.NoError(t, err)
			saved, err := batch.Transitions(row.TargetID, 10)
			require.NoError(t, err)
			require.Equal(t, history, saved)
		}
	}

	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	earlier := now.Add(-time.Hour)
	ratio, ttft := 0.875, int64(35)
	rows := batchTestSnapshots(4, now)
	rows[0].PolicyVersion = 0 // new row uses the schema default
	rows[1].StateSince = earlier
	rows[1].PendingState, rows[1].PendingSince, rows[1].PendingReason = HealthStateOpen, &now, "checking"
	rows[1].Availability, rows[1].ConservativeAvailability = &ratio, &ratio
	rows[1].RequestCount, rows[1].FailureCount, rows[1].SuccessCount = 8, 1, 7
	rows[1].TTFTP50MS, rows[1].TTFTP95MS = &ttft, &ttft
	rows[1].LatencyP50MS, rows[1].LatencyP95MS = &ttft, &ttft
	rows[1].OutputTPSP50, rows[1].OutputTPSP95 = &ratio, &ratio
	rows[1].DownstreamCount, rows[1].UpstreamCount, rows[1].ObservedAt = 6, 2, &now
	compare(rows)

	next := batchTestSnapshots(5, now.Add(time.Minute))
	next[1].PolicyVersion = 0 // update must clear this field and all optional metrics
	next[1].StateSince = now
	next[1].Reason = ""
	next[2].State, next[2].Reason = HealthStateOpen, "failure"
	next[3].State, next[3].StateSince = HealthStateDegraded, earlier
	slices.Reverse(next)
	compare(next)
	compare(next) // idempotent replay should neither write nor emit a transition
}

func TestSaveSnapshotsGroupedWrites(t *testing.T) {
	repo := openHealthTestDB(t)
	var reads, creates, updates int
	require.NoError(t, repo.db.Callback().Query().After("gorm:query").Register("test:snapshot-read", func(tx *gorm.DB) {
		reads++
	}))
	require.NoError(t, repo.db.Callback().Create().After("gorm:create").Register("test:snapshot-create", func(tx *gorm.DB) {
		creates++
		require.LessOrEqual(t, len(tx.Statement.Vars), 999)
	}))
	require.NoError(t, repo.db.Callback().Update().After("gorm:update").Register("test:snapshot-update", func(tx *gorm.DB) {
		updates++
		fields, ok := tx.Statement.Dest.(map[string]any)
		require.True(t, ok)
		require.Len(t, fields, 3)
		for _, key := range []string{"window_start", "window_end", "evaluated_at"} {
			require.Contains(t, fields, key)
		}
	}))
	check := func(rows []HealthSnapshot, queries, inserts, windows int) map[uint]*HealthStateTransition {
		t.Helper()
		reads, creates, updates = 0, 0, 0
		transitions, err := repo.SaveSnapshots(rows)
		require.NoError(t, err)
		require.Equal(t, queries, reads)
		require.Equal(t, inserts, creates)
		require.Equal(t, windows, updates)
		return transitions
	}
	require.Empty(t, check(nil, 0, 0, 0))
	for _, invalid := range [][]HealthSnapshot{{{}}, {{TargetID: 1}, {TargetID: 1}}} {
		_, err := repo.SaveSnapshots(invalid)
		require.Error(t, err)
		require.Zero(t, reads+creates+updates)
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	const n = snapshotIDBatch + 2
	rows := batchTestSnapshots(n, now)
	const upserts = (n + snapshotWriteBatch - 1) / snapshotWriteBatch
	require.Empty(t, check(rows, 2, upserts, 0))
	require.Empty(t, check(rows, 2, 0, 0))
	rows = batchTestSnapshots(n, now.Add(time.Minute))
	rows[n-1].WindowStart = now.Add(-time.Hour)
	require.Empty(t, check(rows, 2, 0, 3)) // two chunks in the common window, one distinct
	require.Empty(t, check(rows, 2, 0, 0))
	for i := range rows {
		rows[i].State = HealthStateOpen
	}
	const changes = (n + transitionWriteBatch - 1) / transitionWriteBatch
	transitions := check(rows, 2, upserts+changes, 0)
	require.Len(t, transitions, n)
	for _, s := range rows {
		tr := transitions[s.TargetID]
		require.NotNil(t, tr)
		require.NotZero(t, tr.ID)
		require.Equal(t, s.TargetID, tr.TargetID)
	}
}

func TestSaveSnapshotsRollbackLastChunk(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	const n = snapshotWriteBatch + 2
	_, err := repo.SaveSnapshots(batchTestSnapshots(n, now))
	require.NoError(t, err)
	before, err := repo.ListSnapshots()
	require.NoError(t, err)
	require.NoError(t, repo.db.Exec("CREATE TRIGGER fail_snapshot BEFORE UPDATE ON health_snapshots WHEN NEW.reason = 'reject' BEGIN SELECT RAISE(ABORT, 'last chunk'); END").Error)
	rows := batchTestSnapshots(n, now.Add(time.Minute))
	// The first row only changes window. All others change state, causing
	// history writes and a full chunk of upserts before the final failure.
	for i := 1; i < n; i++ {
		rows[i].State = HealthStateOpen
	}
	rows[n-1].Reason = "reject"
	input := slices.Clone(rows)
	tr, err := repo.SaveSnapshots(rows)
	require.ErrorContains(t, err, "last chunk")
	require.Nil(t, tr)
	require.Equal(t, input, rows)
	after, err := repo.ListSnapshots()
	require.NoError(t, err)
	require.Equal(t, before, after)
	var count int64
	require.NoError(t, repo.db.Model(&HealthStateTransition{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestSnapshotValuePrecision(t *testing.T) {
	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	otherLocation := now.In(time.FixedZone("fixture", 3600))
	next := now.Add(time.Nanosecond)
	ratio := 0.5
	near := math.Nextafter(ratio, 1)
	a := HealthSnapshot{PendingSince: &now, ObservedAt: &now, StateSince: now, Availability: &ratio}
	b := HealthSnapshot{PendingSince: &otherLocation, ObservedAt: &otherLocation, StateSince: otherLocation, Availability: &ratio}
	require.True(t, sameSnapshotValues(a, b))
	for _, change := range []func(*HealthSnapshot){
		func(s *HealthSnapshot) { s.PendingSince = &next },
		func(s *HealthSnapshot) { s.ObservedAt = &next },
		func(s *HealthSnapshot) { s.PendingSince = nil },
		func(s *HealthSnapshot) { s.Availability = &near },
		func(s *HealthSnapshot) { s.PendingReason = "new" },
		func(s *HealthSnapshot) { s.PolicyVersion = 1 },
	} {
		c := b
		change(&c)
		require.False(t, sameSnapshotValues(a, c))
	}
}
