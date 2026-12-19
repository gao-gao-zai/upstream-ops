package health

import (
	"testing"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestHealthSettingsPreserveLegacyOverridesAcrossFirstMigration(t *testing.T) {
	writer, db := openBackfillTestRepoWithDB(t)
	require.NoError(t, db.Delete(&storage.HealthSettings{}, 1).Error)
	legacy := storage.HealthTarget{
		DownstreamID: 1, DownstreamChannelID: 9, Name: "legacy",
		StaleAfterSeconds: 900, BackfillDelaySeconds: 120, PollIntervalSeconds: 70,
	}
	require.NoError(t, db.Create(&legacy).Error)

	// Commit the real migration between the two reads in either order. The
	// writer uses the original DB so its writes stay out of the reader trace.
	migrated := false
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:migrate-between-reads", func(tx *gorm.DB) {
		if migrated || (tx.Statement.Table != "health_settings" && tx.Statement.Table != "health_targets") {
			return
		}
		migrated = true
		_, err := writer.Settings()
		require.NoError(t, err)
	}))
	trace := &overviewTrace{Interface: logger.Discard}
	reader := storage.NewHealth(db.Session(&gorm.Session{Logger: trace}))
	svc := NewService(reader, nil, nil, nil)
	view, err := svc.Settings(false)
	require.NoError(t, err)
	require.True(t, migrated)
	// The initial settings miss and concurrent migration require reloading
	// both settings and targets. Subsequent requests use the normal path.
	trace.check(t, 6, 2, 0)
	require.Equal(t, 300, view.Defaults.StaleAfterSeconds)
	require.Len(t, view.Targets, 1)
	target := view.Targets[0]
	require.Equal(t, legacy.ID, target.ID)
	require.Equal(t, 900, target.EffectiveThresholds.Unknown.StaleAfterSeconds)
	require.NotNil(t, target.ThresholdOverrides)
	require.Equal(t, 900, target.ThresholdOverrides.Unknown.StaleAfterSeconds)
	require.Equal(t, &legacy.BackfillDelaySeconds, target.BackfillDelaySecondsOverride)
	require.Equal(t, &legacy.PollIntervalSeconds, target.PollIntervalSecondsOverride)

	// The settings sheet submits the policy object and only these two scalar
	// overrides. It does not echo stale_after_seconds as a fallback.
	require.NoError(t, svc.UpdateSettings(view.Defaults, []storage.HealthTargetSettingsUpdate{{
		ID: target.ID, Enabled: true, ThresholdOverrides: target.ThresholdOverrides,
		Overrides: storage.HealthTargetOverrides{
			BackfillDelaySeconds: target.BackfillDelaySecondsOverride,
			PollIntervalSeconds:  target.PollIntervalSecondsOverride,
		},
	}}))
	trace.statements = nil
	saved, err := svc.Settings(false)
	require.NoError(t, err)
	trace.check(t, 4, 1, 0)
	require.Len(t, saved.Targets, 1)
	got := saved.Targets[0]
	require.True(t, got.Enabled)
	require.Equal(t, &legacy.StaleAfterSeconds, got.StaleAfterSecondsOverride)
	require.Equal(t, 900, got.EffectiveThresholds.Unknown.StaleAfterSeconds)
	require.Equal(t, target.ThresholdOverrides, got.ThresholdOverrides)
	require.Equal(t, target.BackfillDelaySecondsOverride, got.BackfillDelaySecondsOverride)
	require.Equal(t, target.PollIntervalSecondsOverride, got.PollIntervalSecondsOverride)
}
