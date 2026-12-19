package health

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSnapshotRefreshAtomicPassiveReplay(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	ctx := t.Context()
	// Target order is by name, not ID or the order of arriving logs.
	source := nativePassiveHealthSource{channels: []downstream.RemoteChannel{
		{ID: 10, Name: "z-quiet", Status: 1},
		{ID: 20, Name: "a-active", Status: 1, Binding: &storage.DownstreamKeyBinding{UpstreamChannelID: 7, UpstreamKeyID: 8}},
		{ID: 30, Name: "b-waiting", Status: 1},
		{ID: 40, Name: "c-disabled", Status: 2},
		{ID: 50, Name: "d-missing", Status: 1},
	}}
	base := time.Date(2026, 10, 20, 8, 30, 30, 0, time.UTC)
	now := base
	svc := NewService(repo, source, nil, nil)
	svc.clock = func() time.Time { return now }
	recorder := &healthEventRecorder{}
	svc.SetEventPublisher(recorder)
	require.NoError(t, svc.IngestNativeLogs(ctx, []downstream.HealthLog{
		{ID: 1, ChannelID: 10, CreatedAt: base, HealthOutcome: "success"},
		{ID: 2, ChannelID: 20, CreatedAt: base, HealthOutcome: "success"},
		{ID: 3, ChannelID: 40, CreatedAt: base, HealthOutcome: "success"},
	}))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 5)
	active, waiting, disabled, missing, quiet := targets[0], targets[1], targets[2], targets[3], targets[4]
	get := func(target storage.HealthTarget) storage.HealthSnapshot {
		t.Helper()
		got, err := repo.Snapshot(target.ID)
		require.NoError(t, err)
		return *got
	}
	require.Equal(t, storage.HealthStateManualOff, get(disabled).State)
	require.Empty(t, recorder.events)
	// Simulate a retained circuit waiting for recovery and an enabled plan
	// with no data. Neither condition is a state transition on its own.
	require.NoError(t, db.Model(&storage.HealthSnapshot{}).Where("target_id = ?", waiting.ID).
		Updates(map[string]any{"state": storage.HealthStateOpen, "reason": "等待连续成功探测"}).Error)
	plan := storage.HealthProbePlan{Name: "fixture", Enabled: true, UpstreamChannelID: 7, UpstreamKeyID: 8}
	require.NoError(t, db.Create(&plan).Error)
	require.NoError(t, db.Model(&storage.HealthTarget{}).Where("id = ?", missing.ID).Update("probe_plan_id", plan.ID).Error)
	require.NoError(t, svc.refreshSnapshots(ctx, base.Add(time.Second), missing.ID))

	// The inclusive passive grace boundary still retains the healthy state.
	// A targeted refresh must not move a different channel's evaluation time.
	now = base.Add(600 * time.Second)
	require.NoError(t, svc.refreshSnapshots(ctx, now, quiet.ID, quiet.ID))
	require.Equal(t, storage.HealthStateHealthy, get(quiet).State)
	require.True(t, get(active).EvaluatedAt.Equal(base))
	require.True(t, get(quiet).EvaluatedAt.Equal(now))
	require.NoError(t, svc.refreshSnapshots(ctx, base, quiet.ID))
	require.True(t, get(quiet).EvaluatedAt.Equal(now), "an older tick must not move the window back")

	now = now.Add(time.Second)
	var logs []downstream.HealthLog
	for i := range 3 {
		for _, id := range []int64{30, 20} {
			logs = append(logs, downstream.HealthLog{ID: id + int64(i), ChannelID: id, CreatedAt: now,
				HealthOutcome: "failure", StatusCode: 503})
		}
	}
	// Fail the last transition after a different target has already changed.
	// The caller must see an error so that the log page can be retried.
	require.NoError(t, db.Exec(fmt.Sprintf("CREATE TRIGGER reject_quiet BEFORE INSERT ON health_state_transitions WHEN NEW.target_id = %d BEGIN SELECT RAISE(ABORT, 'test rollback'); END", quiet.ID)).Error)
	require.ErrorContains(t, svc.IngestNativeLogs(ctx, logs), "test rollback")
	require.Empty(t, recorder.events)
	require.False(t, svc.missingProbes[missing.ID].reported)
	require.Equal(t, storage.HealthStateHealthy, get(active).State)
	require.Equal(t, storage.HealthStateHealthy, get(quiet).State)
	require.NoError(t, db.Exec("DROP TRIGGER reject_quiet").Error)

	for range 2 {
		require.NoError(t, svc.IngestNativeLogs(ctx, logs))
	}
	require.Len(t, recorder.events, 4)
	for i, expected := range []struct{ channel, kind string }{
		{"20", "state_changed"}, {"30", "fault_confirmed"}, {"50", "probe_missing"}, {"10", "state_changed"},
	} {
		require.Equal(t, expected.channel, recorder.events[i].AggregateID)
		require.Equal(t, "health.channel."+expected.kind, recorder.events[i].Type)
	}
	require.Equal(t, 3, recorder.events[0].Data["failure_count"])
	require.NotContains(t, recorder.events[1].Data, "from")
	require.True(t, get(waiting).StateSince.Equal(base))
	require.True(t, get(disabled).EvaluatedAt.Equal(now))
	require.True(t, get(disabled).StateSince.Equal(base))
	require.Equal(t, storage.HealthStateUnknown, get(quiet).State)
	require.Equal(t, storage.HealthStateOpen, get(active).State)
	require.Equal(t, 3, get(active).RequestCount)
	for _, target := range targets {
		history, err := repo.Transitions(target.ID, 10)
		require.NoError(t, err)
		if target.ID == active.ID || target.ID == quiet.ID {
			require.Len(t, history, 1)
			require.Equal(t, storage.HealthStateHealthy, history[0].FromState)
			require.Equal(t, get(target).State, history[0].ToState)
			require.True(t, history[0].ChangedAt.Equal(now))
		} else {
			require.Empty(t, history)
		}
	}
	rows, err := repo.Observations([]uint{active.ID}, now.Add(-time.Second), now.Add(time.Second))
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, active.Name, rows[0].ChannelName)
	require.Equal(t, active.UpstreamChannelID, rows[0].UpstreamChannelID)
	require.Equal(t, active.UpstreamKeyID, rows[0].UpstreamKeyID)
}

func TestSnapshotRefreshTargetedReadAndSilentLatencyHold(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	ctx := t.Context()
	now := time.Date(2026, 10, 20, 8, 30, 30, 0, time.UTC)
	source := nativePassiveHealthSource{channels: []downstream.RemoteChannel{
		{ID: 10, Name: "a-slow", Status: 1}, {ID: 20, Name: "b-replay", Status: 1},
	}}
	svc := NewService(repo, source, nil, nil)
	svc.clock = func() time.Time { return now }
	recorder := &healthEventRecorder{}
	svc.SetEventPublisher(recorder)
	replay := downstream.HealthLog{ID: 2, ChannelID: 20, CreatedAt: now, HealthOutcome: "success"}
	require.NoError(t, svc.IngestNativeLogs(ctx, []downstream.HealthLog{
		{ID: 1, ChannelID: 10, CreatedAt: now, HealthOutcome: "success"}, replay,
	}))
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 2)
	slow := targets[0]
	plan := storage.HealthProbePlan{Name: "slow", Enabled: true, UpstreamChannelID: 7, UpstreamKeyID: 8}
	require.NoError(t, db.Create(&plan).Error)
	require.NoError(t, db.Model(&storage.HealthTarget{}).Where("id = ?", slow.ID).Update("probe_plan_id", plan.ID).Error)
	for i := range 3 {
		at := now.Add(time.Duration(i-2) * time.Second)
		require.NoError(t, repo.SaveObservation(&storage.HealthObservation{
			TargetID: slow.ID, Source: "upstream", SourceRecordID: fmt.Sprint(i), ProbePlanID: &plan.ID,
			MatchConfidence: "active_probe", StartedAt: at, CollectedAt: at, Success: true, FirstTokenMS: int64Ptr(25000),
		}))
	}

	// Checking only the final state would not catch a full read followed by
	// in-memory filtering. Observe the actual result sizes of targeted queries.
	var targetReads, snapshotReads []int64
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:targeted_refresh", func(q *gorm.DB) {
		switch q.Statement.Table {
		case "health_targets":
			targetReads = append(targetReads, q.RowsAffected)
		case "health_snapshots":
			snapshotReads = append(snapshotReads, q.RowsAffected)
		}
	}))
	require.NoError(t, svc.refreshSnapshots(ctx, now, slow.ID))
	require.Equal(t, []int64{1}, targetReads)
	require.NotEmpty(t, snapshotReads)
	for _, n := range snapshotReads {
		require.EqualValues(t, 1, n)
	}
	require.Empty(t, recorder.events)
	// Correct a prior success without adding a new sample. The unrelated
	// channel's slow probe series has reached its hold time on this tick.
	now = now.Add(minTTFTHold * time.Second)
	replay.HealthOutcome = "unknown"
	require.NoError(t, svc.IngestNativeLogs(ctx, []downstream.HealthLog{replay}))
	require.Len(t, recorder.events, 2)
	require.Equal(t, storage.HealthStateDegraded, recorder.events[0].Data["to"])
	require.Equal(t, probeTTFTDegradation, recorder.events[0].Data["reason"])
	require.Equal(t, 3, recorder.events[0].Data["request_count"])
	require.Equal(t, 3, recorder.events[0].Data["slow_samples"])
	require.Equal(t, int64(25000), recorder.events[0].Data["ttft_p95_ms"])
	require.Equal(t, storage.HealthStateUnknown, recorder.events[1].Data["to"])
	snapshot, err := repo.Snapshot(slow.ID)
	require.NoError(t, err)
	require.Equal(t, 1, snapshot.RequestCount, "the snapshot still describes downstream traffic")
}

func TestSnapshotRefreshCanceledBeforeWork(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	svc := &Service{}
	require.ErrorIs(t, svc.refreshSnapshots(ctx, time.Now()), context.Canceled)
	require.ErrorIs(t, svc.IngestNativeLogs(ctx, nil), context.Canceled)
}
