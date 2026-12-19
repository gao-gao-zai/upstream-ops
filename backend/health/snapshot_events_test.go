package health

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// A late insert failure must leave both channels eligible for replay. A
// restarted durable consumer must see each transition exactly once.
func TestSnapshotEventRollbackAndReplay(t *testing.T) {
	repo, db := openBackfillTestRepoWithDB(t)
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	source := nativePassiveHealthSource{channels: []downstream.RemoteChannel{
		{ID: 10, Name: "first", Status: 1},
		{ID: 20, Name: "second", Status: 1},
	}}
	now := time.Date(2026, 12, 7, 8, 0, 0, 0, time.UTC)
	svc := NewService(repo, source, nil, nil)
	svc.clock = func() time.Time { return now }
	log := storage.NewEvents(db)
	bus := eventbus.New(log, nil)
	svc.SetEventPublisher(bus)
	require.NoError(t, svc.IngestNativeLogs(ctx, []downstream.HealthLog{
		{ID: 1, Type: 2, ChannelID: 10, CreatedAt: now, HealthOutcome: "success"},
		{ID: 2, Type: 2, ChannelID: 20, CreatedAt: now, HealthOutcome: "success"},
	}))
	now = now.Add(11 * time.Minute)
	live, cancel := bus.Stream(8)
	defer cancel()
	require.NoError(t, db.Exec("CREATE TRIGGER reject_event BEFORE INSERT ON event_logs WHEN NEW.aggregate_id = '20' BEGIN SELECT RAISE(ABORT, 'event rejected'); END").Error)
	require.ErrorContains(t, svc.refreshSnapshots(ctx, now), "event rejected")
	rows, err := repo.ListSnapshots()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.Equal(t, storage.HealthStateHealthy, row.State)
		history, err := repo.Transitions(row.TargetID, 10)
		require.NoError(t, err)
		require.Empty(t, history)
	}
	seq, err := log.HighWatermark()
	require.NoError(t, err)
	require.Zero(t, seq)
	require.NoError(t, db.Exec("DROP TRIGGER reject_event").Error)
	require.NoError(t, svc.refreshSnapshots(ctx, now))
	require.NoError(t, svc.refreshSnapshots(ctx, now))
	require.NoError(t, bus.Publish(ctx, eventbus.Event{Type: "test.barrier", Source: "test"}))
	restarted := eventbus.New(storage.NewEvents(db), nil)
	history, err := restarted.Replay(0, 0, 10)
	require.NoError(t, err)
	require.Len(t, history, 3)
	for i, id := range []string{"10", "20", ""} {
		require.Equal(t, uint64(i+1), history[i].Sequence)
		require.Equal(t, id, history[i].AggregateID)
		if i < 2 {
			require.Equal(t, "health.channel.state_changed", history[i].Type)
			require.Equal(t, "healthy", history[i].Data["from"])
			require.Equal(t, "unknown", history[i].Data["to"])
		}
		select {
		case event := <-live:
			require.Equal(t, history[i].ID, event.ID)
			require.Equal(t, history[i].Sequence, event.Sequence)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

// Exercise multiple event INSERT chunks with real database sequence counters.
func checkAtomicSnapshotEvents(t *testing.T, repo *storage.Health, db *gorm.DB) {
	const n = 53
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	var rows []storage.HealthSnapshot
	r := snapshotRefresh{now: now, previous: make(map[uint]*storage.HealthSnapshot)}
	for i := range n {
		id := uint(3000 + i)
		row := storage.HealthSnapshot{TargetID: id, State: storage.HealthStateHealthy, EvaluatedAt: now.Add(-time.Hour), WindowStart: now.Add(-time.Hour), WindowEnd: now.Add(-time.Minute)}
		rows = append(rows, row)
		r.previous[id] = &row
		r.targets = append(r.targets, storage.HealthTarget{ID: id, DownstreamChannelID: int64(id)})
		next := row
		next.State, next.EvaluatedAt = storage.HealthStateOpen, now
		r.snapshots = append(r.snapshots, next)
	}
	_, err := repo.SaveSnapshots(rows)
	require.NoError(t, err)
	log := storage.NewEvents(db)
	bus := eventbus.New(log, nil)
	ctx := t.Context()
	require.NoError(t, bus.Publish(ctx, eventbus.Event{Type: "test.before", Source: "test"}))
	require.NoError(t, r.commit(ctx, NewService(repo, nil, nil, nil), repo, bus))
	require.NoError(t, bus.Publish(ctx, eventbus.Event{Type: "test.after", Source: "test"}))
	got, err := bus.Replay(0, 0, 100)
	require.NoError(t, err)
	require.Len(t, got, n+2)
	for i, event := range got {
		require.Equal(t, uint64(i+1), event.Sequence)
		if i > 0 && i <= n {
			require.Equal(t, fmt.Sprint(2999+i), event.AggregateID)
			require.Equal(t, "health.channel.state_changed", event.Type)
		}
	}
}
