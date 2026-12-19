package health

import (
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Compare the original one-at-a-time writer with the batch path on each
// dialect. Different primary keys keep both histories in the same fixture.
func checkSnapshotBatchDialect(t *testing.T, repo *storage.Health, db *gorm.DB) {
	const count = 40
	const offset = 10000
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	availability := 0.875
	hold := now.Add(-time.Minute)
	for round := 0; round < 3; round++ {
		at := now.Add(time.Duration(round) * time.Minute)
		var batch []storage.HealthSnapshot
		for i := range count {
			row := storage.HealthSnapshot{
				TargetID: uint(500 + i), State: storage.HealthStateHealthy, Reason: "stable",
				WindowStart: at.Add(-5 * time.Minute), WindowEnd: at, EvaluatedAt: at,
				Availability: &availability, RequestCount: 8, SuccessCount: 7, FailureCount: 1,
				PendingSince: &hold, PendingState: storage.HealthStateDegraded, PendingReason: "checking", ObservedAt: &now, PolicyVersion: 4,
			}
			if round == 2 && i%2 == 0 {
				row.State = storage.HealthStateOpen
				row.Reason = "failed"
				row.PendingSince = nil
				row.PendingState = ""
				row.PendingReason = ""
				row.Availability = nil
				row.ObservedAt = nil
				row.PolicyVersion = 0
				row.RequestCount = 0
				row.SuccessCount = 0
				row.FailureCount = 0
			}
			control := row
			control.TargetID += offset
			_, err := repo.SaveSnapshot(&control)
			require.NoError(t, err)
			batch = append(batch, row)
		}
		changes, err := repo.SaveSnapshots(batch)
		require.NoError(t, err)
		if round == 2 {
			require.Len(t, changes, count/2)
		} else {
			require.Empty(t, changes)
		}
		var got, want []storage.HealthSnapshot
		require.NoError(t, db.Where("target_id >= ? AND target_id < ?", 500, 500+count).Order("target_id").Find(&got).Error)
		require.NoError(t, db.Where("target_id >= ? AND target_id < ?", 500+offset, 500+offset+count).Order("target_id").Find(&want).Error)
		require.Len(t, got, count)
		require.Len(t, want, count)
		for i := range want {
			want[i].TargetID -= offset
			require.Equal(t, want[i], got[i], "snapshot %d round %d", i, round)
			require.True(t, batch[i].StateSince.Equal(want[i].StateSince))
		}
	}
	before, err := repo.Transitions(500+offset, 10)
	require.NoError(t, err)
	after, err := repo.Transitions(500, 10)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Len(t, after, 1)
	require.Equal(t, before[0].FromState, after[0].FromState)
	require.Equal(t, before[0].ToState, after[0].ToState)
	require.Equal(t, before[0].Reason, after[0].Reason)
	require.True(t, before[0].ChangedAt.Equal(after[0].ChangedAt))
}

func checkRecoveryDialect(t *testing.T, repo *storage.Health) {
	start := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i, source := range []string{"upstream", "downstream"} {
		id := uint(9100 + i)
		var rows []storage.HealthObservation
		for n, name := range []string{"failure", "one", "two", "three", "four", "ignored"} {
			at := start.Add(time.Duration(n) * time.Second)
			row := storage.HealthObservation{TargetID: id, Source: source, SourceRecordID: name, StartedAt: at, CollectedAt: at, Success: n > 0 && n < 5}
			if source == "upstream" {
				row.MatchConfidence = "active_probe"
				if n == 0 {
					row.StartedAt = start.Add(-time.Second)
				}
			}
			if name == "ignored" {
				row.FailureOrigin = "unknown_outcome"
			}
			rows = append(rows, row)
		}
		_, err := repo.UpsertObservations(rows)
		require.NoError(t, err)
		got, err := repo.RecoveryObservations(id, start, start.Add(time.Minute), storage.DefaultHealthThresholdPolicy())
		require.NoError(t, err)
		require.Len(t, got, 5)
		require.Equal(t, "failure", got[0].SourceRecordID)
		require.Equal(t, "four", got[4].SourceRecordID)
	}
}
