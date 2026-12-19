package health

import (
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestSnapshotRefreshHalfOpenHistoryWithDefaultFailureLimit(t *testing.T) {
	repo := openBackfillTestRepo(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	since := now.Add(-time.Hour)
	require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "probe", Enabled: true, RemoteStatus: 1},
		{DownstreamChannelID: 20, Name: "passive", Enabled: true, RemoteStatus: 1},
		{DownstreamChannelID: 30, Name: "control", Enabled: true, RemoteStatus: 1},
	}, since))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 3)
	for _, target := range targets {
		require.Zero(t, target.EffectiveThresholds.HalfOpen.MaximumFailures)
		_, err := repo.SaveSnapshot(&storage.HealthSnapshot{
			TargetID: target.ID, State: storage.HealthStateHalfOpen, StateSince: since, EvaluatedAt: since,
		})
		require.NoError(t, err)
		save := func(id string, at time.Time, success bool) {
			t.Helper()
			row := storage.HealthObservation{
				TargetID: target.ID, Source: "upstream", SourceRecordID: id, MatchConfidence: "active_probe",
				StartedAt: at, CollectedAt: at, Success: success,
			}
			if target.Name == "passive" {
				row.Source, row.MatchConfidence = "downstream", ""
			}
			require.NoError(t, repo.SaveObservation(&row))
		}
		failureAt := since
		if target.Name == "control" {
			failureAt = since.Add(-time.Second)
		}
		save("failure", failureAt, false)
		// Fill the entire historical streak before the metric query starts.
		for i := range 4 {
			save(fmt.Sprint(i), since.Add(time.Duration(i+1)*time.Minute), true)
		}
		if target.Name == "passive" {
			require.NoError(t, repo.SaveObservation(&storage.HealthObservation{
				TargetID: target.ID, Source: "upstream", SourceRecordID: "invalid", MatchConfidence: "active_probe",
				StartedAt: since.Add(5 * time.Minute), FailureOrigin: "probe_unavailable",
			}))
		}
		save("fresh", now.Add(-time.Second), true)
	}

	require.NoError(t, NewService(repo, nil, nil, nil).refreshSnapshots(t.Context(), now))
	for _, target := range targets {
		got, err := repo.Snapshot(target.ID)
		require.NoError(t, err)
		require.Equal(t, 1, got.RequestCount, target.Name)
		require.Zero(t, got.FailureCount, target.Name)
		if target.Name == "control" {
			require.Equal(t, storage.HealthStateHealthy, got.State)
			continue
		}
		require.Equal(t, storage.HealthStateOpen, got.State, target.Name)
		require.Equal(t, "恢复观察期间再次失败", got.Reason, target.Name)
		require.True(t, got.StateSince.Equal(now))
	}
}
