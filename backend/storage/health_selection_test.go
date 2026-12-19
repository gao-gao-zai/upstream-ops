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
