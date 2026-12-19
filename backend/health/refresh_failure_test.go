package health

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestPersistenceFailureDrainsCompletedProbeGroups(t *testing.T) {
	for _, tc := range []struct {
		stage     string
		refreshes int
		inserts   int
		requests  int
		tokens    int64
	}{
		{"snapshot refresh", 1, 2, 2, 30},
		{"observation insert", 0, 3, 2, 30},
		{"persistent insert failure", 0, 3, 1, 20},
		{"second retry succeeds", 0, 4, 1, 20},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			repo, db := openBackfillTestRepoWithDB(t)
			targets := make([]storage.HealthTarget, 4)
			for i := range targets {
				plan := addProbeUsagePlan(t, repo, 7, int64(101+i))
				targets[i] = storage.HealthTarget{
					ID: uint(i + 1), DownstreamID: 1, DownstreamChannelID: int64(10 + i),
					Name: plan.Name, Enabled: true, RemoteStatus: 1, ProbePlanID: &plan.ID,
				}
			}
			require.NoError(t, db.Create(&targets).Error)
			now := time.Now().UTC().Truncate(time.Second)
			watchdog, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			thirdStarted, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			var calls atomic.Int32
			upstream := &budgetProbe{call: func() (*connector.HealthProbeResult, error) {
				n := calls.Add(1)
				if n == 3 {
					close(thirdStarted)
					select {
					case <-release:
					case <-watchdog.Done():
					}
					return nil, context.Canceled
				}
				tokens := int64(n) * 10
				return &connector.HealthProbeResult{Success: true, StatusCode: 200, StartedAt: now, PromptTokens: &tokens}, nil
			}}
			svc := NewService(repo, nil, upstream, nil)
			svc.clock = func() time.Time { return now }

			// One slot guarantees that the second result is already queued
			// when the third starts. Group four must never be dispatched.
			injected := errors.New("first group persistence failed")
			fail := func(tx *gorm.DB) {
				select {
				case <-thirdStarted:
					tx.AddError(injected)
				case <-watchdog.Done():
					t.Fatal("third probe never started")
				}
			}
			inserts, refreshes := 0, 0
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:fail-insert", func(tx *gorm.DB) {
				if tx.Statement.Table == "health_observations" {
					inserts++
					if (inserts == 1 && tc.stage == "observation insert") ||
						(tc.stage == "persistent insert failure" && inserts != 2) ||
						(tc.stage == "second retry succeeds" && inserts < 4) {
						fail(tx)
					}
				}
			}))
			require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:fail-refresh", func(tx *gorm.DB) {
				if tx.Statement.Table == "health_targets" {
					refreshes++
					if refreshes == 1 && tc.stage == "snapshot refresh" {
						fail(tx)
					}
				}
			}))
			err := svc.backfillStaleTargets(watchdog, targets, now, storage.HealthSettings{ProbeConcurrency: 1})
			require.ErrorIs(t, err, injected)
			require.NoError(t, watchdog.Err(), "backfill waited for a blocked supplier")
			require.EqualValues(t, 3, calls.Load())
			require.Equal(t, tc.inserts, inserts)
			require.Equal(t, tc.refreshes, refreshes)
			rows, err := repo.ProbeConsumptionObservations(now.Add(-time.Minute), now.Add(time.Minute))
			require.NoError(t, err)
			total := aggregateProbeConsumptionAggregates(rows, nil, nil).Total
			require.Equal(t, tc.requests, total.RequestCount)
			require.Equal(t, tc.tokens, total.TotalTokens)
		})
	}
}
