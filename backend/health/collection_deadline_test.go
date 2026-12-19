package health

import (
	"context"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestCollectionReservesFinalRefresh(t *testing.T) {
	for _, tc := range []string{"probe timeout", "caller cancellation"} {
		t.Run(tc, func(t *testing.T) {
			repo := openBackfillTestRepo(t)
			source := &passiveCollectionSource{nativePassiveHealthSource: nativePassiveHealthSource{
				channels: []downstream.RemoteChannel{
					{ID: 10, Name: "probe", Status: 1},
					{ID: 11, Name: "quiet", Status: 1},
					{ID: 12, Name: "traffic", Status: 1},
				},
			}}
			watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(watchdog)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			probe := &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
				close(started)
				if tc == "caller cancellation" {
					cancel()
				}
				// Outlive both the probe budget and the final refresh.
				select {
				case <-release:
				case <-watchdog.Done():
				}
				return nil, context.Canceled
			}}
			svc := NewService(repo, source, probe, nil)
			now := time.Now().UTC().Truncate(time.Second)
			svc.clock = func() time.Time { return now }
			require.NoError(t, svc.IngestNativeLogs(ctx, []downstream.HealthLog{
				{ID: 1, ChannelID: 11, Type: 2, CreatedAt: now},
				{ID: 2, ChannelID: 12, Type: 2, CreatedAt: now},
			}))
			targets, settings, err := repo.LoadHealthTargets(false, -1, nil)
			require.NoError(t, err)
			require.Len(t, targets, 3)
			ids := make(map[int64]uint)
			for _, target := range targets {
				ids[target.DownstreamChannelID] = target.ID
			}
			plan := addProbeUsagePlan(t, repo, 7, 101)
			require.NoError(t, repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{
				{ID: ids[10], Enabled: true, ProbePlanID: &plan.ID},
			}))
			states := func() map[uint]storage.HealthState {
				t.Helper()
				got, err := repo.SnapshotStates(storage.SortedTargetIDs(targets))
				require.NoError(t, err)
				require.Len(t, got, 3)
				return got
			}
			initial := states()
			require.Equal(t, storage.HealthStateHealthy, initial[ids[11]])
			require.Equal(t, storage.HealthStateHealthy, initial[ids[12]])

			now = now.Add(11 * time.Minute) // Beyond the passive grace period.
			for i := int64(1); i <= 3; i++ {
				source.logs = append(source.logs, downstream.HealthLog{
					ID: 2 + i, ChannelID: 12, Type: 5, StatusCode: 503, CreatedAt: now.Add(-time.Duration(i) * time.Second),
				})
			}
			svc.collectTimeout = time.Second
			svc.probeTimeout = time.Minute
			err = svc.Collect(ctx)
			require.NoError(t, watchdog.Err(), "collection waited for the blocked supplier")
			select {
			case <-started:
			default:
				t.Fatalf("blocked probe was never dispatched: %v", err)
			}
			if tc == "caller cancellation" {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, initial, states())
				return
			}
			require.NoError(t, err)
			got := states()
			require.Equal(t, storage.HealthStateUnknown, got[ids[11]])
			require.Equal(t, storage.HealthStateOpen, got[ids[12]])
		})
	}
}
