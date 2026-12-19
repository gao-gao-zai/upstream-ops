package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSelectedHealthReadsRetainScopeAndAvoidEmptyScans(t *testing.T) {
	repo := openHealthTestDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	rows := []HealthTarget{
		{ID: 1, DownstreamID: 2, DownstreamChannelID: 8, Name: "disabled", UpstreamChannelID: 3, UpstreamKeyID: 4},
		{ID: 2, DownstreamID: 2, DownstreamChannelID: 9, Name: "retired", RetiredAt: &now, UpstreamChannelID: 3},
		{ID: 3, DownstreamID: 1, DownstreamChannelID: 8, Name: "other downstream", UpstreamChannelID: 3},
		{ID: 4, DownstreamID: 2, DownstreamChannelID: 10, Name: "other account", UpstreamChannelID: 99},
		{ID: 5, DownstreamID: 2, DownstreamChannelID: 11, Name: "other gateway", UpstreamChannelID: 3},
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	for _, row := range rows {
		_, err := repo.SaveSnapshot(&HealthSnapshot{TargetID: row.ID, State: HealthStateHealthy, Reason: "private", EvaluatedAt: now, WindowStart: now, WindowEnd: now})
		require.NoError(t, err)
	}
	scoped := repo.WithNativeReadScope(NativeReadScope{DownstreamID: 2, GatewayIDs: []int64{8, 9, 10}, UpstreamIDs: []uint{3}}).ReadOnly()
	reads := 0
	require.NoError(t, repo.db.Callback().Query().Before("gorm:query").Register("test:health-select", func(tx *gorm.DB) { reads++ }))
	targets, policy, err := scoped.LoadHealthTargets(true, -1, []uint{})
	require.NoError(t, err)
	require.Empty(t, targets)
	require.Nil(t, policy)
	_, err = scoped.ListSnapshotsByTargetIDs(nil)
	require.NoError(t, err)
	_, err = scoped.LiveTargetsByChannels(2, nil)
	require.NoError(t, err)
	_, err = scoped.SnapshotStates(nil)
	require.NoError(t, err)
	require.Zero(t, reads, "empty sets must not select all targets")
	live, err := scoped.LiveTargetsByChannels(2, []int64{8, 8, 9, 10, 11})
	require.NoError(t, err)
	require.Equal(t, 1, reads, "passive ingestion must not fetch settings")
	require.Equal(t, []HealthTarget{{ID: 1, DownstreamChannelID: 8, Name: "disabled", UpstreamChannelID: 3, UpstreamKeyID: 4}}, live)
	wrong, err := scoped.LiveTargetsByChannels(1, []int64{8})
	require.NoError(t, err)
	require.Empty(t, wrong)
	ids := []uint{5, 4, 2, 3, 1, 1}
	targets, policy, err = scoped.LoadHealthTargets(true, -1, ids)
	require.NoError(t, err)
	require.Equal(t, []uint{1, 2}, SortedTargetIDs(targets))
	require.NotNil(t, policy)
	require.Equal(t, policy.Thresholds, targets[0].EffectiveThresholds)
	limited, _, err := scoped.LoadHealthTargets(true, 1, ids)
	require.NoError(t, err)
	require.Equal(t, []uint{1}, SortedTargetIDs(limited))
	selected, _, err := scoped.LoadHealthTargets(false, -1, []uint{2})
	require.NoError(t, err)
	require.Empty(t, selected)
	snapshots, err := scoped.ListSnapshotsByTargetIDs([]uint{2, 3, 4, 5})
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.EqualValues(t, 2, snapshots[0].TargetID)
	require.Empty(t, snapshots[0].Reason)
	states, err := scoped.SnapshotStates(ids)
	require.NoError(t, err)
	require.Equal(t, map[uint]HealthState{1: HealthStateHealthy, 2: HealthStateHealthy}, states)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = scoped.WithContext(ctx).SnapshotStates(ids)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSelectedHealthReadsPreserveLegacyOverridesBeforeMigration(t *testing.T) {
	repo := openHealthTestDB(t)
	require.NoError(t, repo.db.Delete(&HealthSettings{}, 1).Error)
	legacy := HealthTarget{DownstreamID: 1, DownstreamChannelID: 9, Name: "legacy", BackfillDelaySeconds: 120, StaleAfterSeconds: 900, AvailabilityDegraded: 0.91, AvailabilityOpen: 0.72, TTFTDegradedMS: 9500, PollIntervalSeconds: 70}
	require.NoError(t, repo.db.Create(&legacy).Error)
	read, _, err := repo.ReadOnly().LoadHealthTargets(false, -1, nil)
	require.NoError(t, err)
	require.Len(t, read, 1)
	require.Equal(t, 900, read[0].EffectiveThresholds.Unknown.StaleAfterSeconds)
	require.NotNil(t, read[0].BackfillDelaySecondsOverride)
	require.NotNil(t, read[0].PollIntervalSecondsOverride)
	var count int64
	require.NoError(t, repo.db.Model(&HealthSettings{}).Count(&count).Error)
	require.Zero(t, count)
	var raw HealthTarget
	require.NoError(t, repo.db.First(&raw, legacy.ID).Error)
	require.Nil(t, raw.StaleAfterSecondsOverride)
	_, err = repo.Settings()
	require.NoError(t, err)
	migrated, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, migrated, 1)
	// Migration also updates UpdatedAt; compare only the actual policy.
	require.Equal(t, migrated[0].EffectiveThresholds, read[0].EffectiveThresholds)
	require.Equal(t, migrated[0].BackfillDelaySecondsOverride, read[0].BackfillDelaySecondsOverride)
	require.Equal(t, migrated[0].PollIntervalSecondsOverride, read[0].PollIntervalSecondsOverride)
}

func TestLoadHealthTargetsUsesWinningMigration(t *testing.T) {
	t.Run("competing initializer", func(t *testing.T) {
		checkWinningMigration(t, false, "health_settings")
	})
	t.Run("read only before target query", func(t *testing.T) {
		checkWinningMigration(t, true, "health_settings")
	})
	t.Run("read only after target query", func(t *testing.T) {
		checkWinningMigration(t, true, "health_targets")
	})
}

func checkWinningMigration(t *testing.T, readOnly bool, after string) {
	t.Helper()
	repo := openHealthTestDB(t)
	require.NoError(t, repo.db.Delete(&HealthSettings{}, 1).Error)
	legacy := HealthTarget{DownstreamID: 1, DownstreamChannelID: 9, Name: "legacy", StaleAfterSeconds: 900}
	require.NoError(t, repo.db.Create(&legacy).Error)
	require.NoError(t, repo.db.Create(&HealthTarget{DownstreamID: 1, DownstreamChannelID: 10, Name: "excluded"}).Error)

	// Another writer initializes and edits the defaults after our initial
	// lookup misses. We must neither fail on the duplicate nor reuse defaults.
	migrated := false
	require.NoError(t, repo.db.Callback().Query().After("gorm:query").Register("test:concurrent-initializer", func(tx *gorm.DB) {
		if migrated || tx.Statement.Table != after {
			return
		}
		migrated = true
		settings, err := repo.Settings()
		require.NoError(t, err)
		settings.BackfillDelaySeconds = 150
		require.NoError(t, repo.UpdateSettings(*settings, nil))
	}))
	reader := repo
	if readOnly {
		reader = reader.ReadOnly()
	}
	targets, settings, err := reader.LoadHealthTargets(false, -1, []uint{legacy.ID})
	require.NoError(t, err)
	require.True(t, migrated)
	require.Equal(t, 150, settings.BackfillDelaySeconds)
	require.Len(t, targets, 1)
	require.Equal(t, 150, targets[0].BackfillDelaySeconds)
	require.Nil(t, targets[0].BackfillDelaySecondsOverride)
	require.Equal(t, &legacy.StaleAfterSeconds, targets[0].StaleAfterSecondsOverride)
	require.Equal(t, 900, targets[0].EffectiveThresholds.Unknown.StaleAfterSeconds)
}

func TestFindAndEnabledTargetsReadLegacyOverridesWithoutInitialization(t *testing.T) {
	repo := openHealthTestDB(t)
	require.NoError(t, repo.db.Delete(&HealthSettings{}, 1).Error)
	now := time.Now()
	rows := []HealthTarget{
		{ID: 1, DownstreamID: 1, DownstreamChannelID: 10, Enabled: true, RemoteStatus: 1, Name: "z", StaleAfterSeconds: 900},
		{ID: 2, DownstreamID: 1, DownstreamChannelID: 11, Enabled: true, RemoteStatus: 1, Name: "a"},
		{ID: 3, DownstreamID: 1, DownstreamChannelID: 12, Enabled: true, RemoteStatus: 1, Name: "outside scope"},
		{ID: 4, DownstreamID: 1, DownstreamChannelID: 13, Enabled: true, RemoteStatus: 1, Name: "retired", RetiredAt: &now},
		{ID: 5, DownstreamID: 1, DownstreamChannelID: 14, Enabled: true, RemoteStatus: 2, Name: "offline"},
		{ID: 6, DownstreamID: 1, DownstreamChannelID: 15, Enabled: false, RemoteStatus: 1, Name: "disabled"},
	}
	require.NoError(t, repo.db.Create(&rows).Error)
	scoped := repo.WithNativeReadScope(NativeReadScope{DownstreamID: 1, GatewayIDs: []int64{10, 11, 13, 14, 15}, AllUpstreams: true})
	_, err := scoped.FindTarget(3)
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	found, err := scoped.FindTarget(1)
	require.NoError(t, err)
	require.Equal(t, 900, found.EffectiveThresholds.Unknown.StaleAfterSeconds)
	_, err = scoped.FindTarget(4)
	require.NoError(t, err, "direct lookups include retired targets")
	enabled, err := scoped.EnabledTargets()
	require.NoError(t, err)
	require.Len(t, enabled, 2)
	require.Equal(t, uint(1), enabled[0].ID)
	require.Equal(t, uint(2), enabled[1].ID)
	require.Equal(t, 900, enabled[0].EffectiveThresholds.Unknown.StaleAfterSeconds)
	var count int64
	require.NoError(t, repo.db.Model(&HealthSettings{}).Count(&count).Error)
	require.Zero(t, count)
	var raw HealthTarget
	require.NoError(t, repo.db.First(&raw, 1).Error)
	require.Nil(t, raw.StaleAfterSecondsOverride)
}
