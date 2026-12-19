package health

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestCollectionBlockedReconciliation(t *testing.T) {
	for _, tc := range []string{"optional timeout", "caller cancellation"} {
		t.Run(tc, func(t *testing.T) {
			now := time.Now().UTC().Truncate(time.Second)
			repo := openBackfillTestRepo(t)
			source := passiveCollectionSource{logs: []downstream.HealthLog{
				{ID: 1, ChannelID: 10, Type: 2, CreatedAt: now.Add(-2 * time.Minute)},
			}}
			usage := &gatedProbeUsage{started: make(chan struct{}), release: make(chan struct{})}
			release := sync.OnceFunc(func() { close(usage.release) })
			defer release()
			svc := NewService(repo, source, usage, nil)
			svc.clock = func() time.Time { return now }
			svc.collectTimeout = time.Second
			require.NoError(t, svc.SyncTargets(t.Context()))
			targets, settings, err := repo.LoadHealthTargets(false, -1, nil)
			require.NoError(t, err)
			require.Len(t, targets, 1)
			id := targets[0].ID
			require.NoError(t, repo.UpdateSettings(*settings, []storage.HealthTargetSettingsUpdate{
				{ID: id, Enabled: true, AutoBackfillEnabled: true},
			}))

			watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(watchdog)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- svc.Collect(ctx) }()
			select {
			case <-usage.started:
			case err := <-done:
				t.Fatalf("collection missed pending observation: %v", err)
			case <-watchdog.Done():
				t.Fatal("reconciliation never started")
			}
			if tc == "caller cancellation" {
				cancel()
			}
			select {
			case err = <-done:
			case <-watchdog.Done():
				t.Fatal("collection waited for supplier after cancellation")
			}
			states, stateErr := repo.SnapshotStates([]uint{id})
			require.NoError(t, stateErr)
			if tc == "caller cancellation" {
				require.ErrorIs(t, err, context.Canceled)
				require.Empty(t, states)
			} else {
				require.NoError(t, err)
				require.Equal(t, storage.HealthStateHealthy, states[id])
			}

			// Even rounds with no passive poll due must refresh without
			// launching additional calls behind the blocked supplier.
			for range 3 {
				require.NoError(t, svc.Collect(watchdog))
			}
			require.EqualValues(t, 1, usage.calls.Load())
			snapshot, err := repo.Snapshot(id)
			require.NoError(t, err)
			require.Equal(t, storage.HealthStateHealthy, snapshot.State)
			release()
			require.Eventually(t, func() bool { return !svc.reconcileBusy.Load() }, time.Second, time.Millisecond)

			// The late empty response must not use up one of the three
			// reconciliation attempts. A fresh lookup can now run normally.
			attempts := func() int {
				t.Helper()
				pending, err := repo.PendingObservations(now, 10)
				require.NoError(t, err)
				require.Len(t, pending, 1)
				return pending[0].ReconcileAttempts
			}
			require.Zero(t, attempts())
			require.NoError(t, svc.Collect(watchdog))
			require.EqualValues(t, 2, usage.calls.Load())
			require.Equal(t, 1, attempts())
		})
	}
}
