package health

import (
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestPreviewRecoveryUsesProposedFailureLimits(t *testing.T) {
	repo := openBackfillTestRepo(t)
	svc := NewService(repo, nil, nil, nil)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	svc.clock = func() time.Time { return now }
	since := now.Add(-time.Hour)
	require.NoError(t, repo.SyncTargets(1, []storage.HealthTarget{
		{DownstreamChannelID: 10, Name: "inherited", Enabled: true, RemoteStatus: 1},
		{DownstreamChannelID: 20, Name: "override", Enabled: true, RemoteStatus: 1},
		{DownstreamChannelID: 30, Name: "below-limit", Enabled: true, RemoteStatus: 1},
	}, since))
	targets, settings, err := repo.LoadHealthTargets(false, -1, nil)
	require.NoError(t, err)
	require.Len(t, targets, 3)
	require.Zero(t, settings.Thresholds.HalfOpen.MaximumFailures)
	settings.Thresholds.HalfOpen.MaximumFailures = 2
	var updates []storage.HealthTargetSettingsUpdate
	for _, target := range targets {
		if target.Name != "inherited" {
			override := settings.Thresholds
			override.HalfOpen.MaximumFailures = 3
			updates = append(updates, storage.HealthTargetSettingsUpdate{
				ID: target.ID, Enabled: true, ThresholdOverrides: &override,
			})
		}
		_, err := repo.SaveSnapshot(&storage.HealthSnapshot{
			TargetID: target.ID, State: storage.HealthStateHalfOpen, StateSince: since, EvaluatedAt: since,
		})
		require.NoError(t, err)
		failures := 2
		if target.Name == "override" {
			failures = 3
		}
		// All failures precede a full historical streak and the fresh probe.
		for i := range failures + 5 {
			at := since.Add(time.Duration(i+1) * time.Minute)
			if i == failures+4 {
				at = now.Add(-time.Second)
			}
			require.NoError(t, repo.SaveObservation(&storage.HealthObservation{
				TargetID: target.ID, Source: "upstream", SourceRecordID: fmt.Sprint(i), MatchConfidence: "active_probe",
				StartedAt: at, CollectedAt: at, Success: i >= failures,
			}))
		}
	}

	preview, err := svc.PreviewSettings(*settings, updates)
	require.NoError(t, err)
	require.Len(t, preview.Items, 3)
	require.Equal(t, 2, preview.Open)
	require.Equal(t, 1, preview.Healthy)
	require.NoError(t, svc.UpdateSettings(*settings, updates))
	require.NoError(t, svc.refreshSnapshots(t.Context(), now))
	for _, item := range preview.Items {
		saved, err := repo.Snapshot(item.TargetID)
		require.NoError(t, err)
		require.Equal(t, storage.HealthStateHalfOpen, item.BeforeState)
		require.Equal(t, saved.State, item.AfterState, item.Name)
		require.Equal(t, saved.Reason, item.Reason, item.Name)
	}
}
