package margin

import (
	"context"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestSettlementSnapshotWindowBounds(t *testing.T) {
	hour := time.Date(2025, 6, 1, 10, 0, 0, 0, shanghai)
	now := hour.Add(30 * time.Minute)
	for _, tc := range []struct {
		name                             string
		from, until, wantFrom, wantUntil time.Duration
	}{
		{"history", -90 * time.Minute, -10 * time.Minute, -2 * time.Hour, 0},
		{"aligned end", -30 * time.Minute, 0, -time.Hour, 0},
		{"current", time.Minute, 10 * time.Minute, 0, 30 * time.Minute},
		{"through future boundary", -time.Hour, time.Hour, -time.Hour, 30 * time.Minute},
		{"entirely future", 40 * time.Minute, time.Hour, 40 * time.Minute, 40 * time.Minute},
		{"empty", time.Minute, time.Minute, time.Minute, time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, end := settlementWindow(hour.Add(tc.from).UTC(), hour.Add(tc.until).UTC(), now.UTC())
			require.Equal(t, hour.Add(tc.wantFrom), start)
			require.Equal(t, hour.Add(tc.wantUntil), end)
		})
	}
}

type recordingMarginLogs struct {
	*fakeDownstream
	start, end time.Time
}

func (d *recordingMarginLogs) MarginLogs(ctx context.Context, start, end time.Time) ([]downstream.MarginLog, error) {
	d.start, d.end = start, end
	return d.fakeDownstream.MarginLogs(ctx, start, end)
}

func TestSettlementSnapshotStandaloneAdjacentHours(t *testing.T) {
	f := newSettlementSnapshot(t, false)
	source := &recordingMarginLogs{fakeDownstream: f.down}
	f.svc.downstream = source
	ctx := context.Background()
	end := f.start.Add(2 * time.Hour)
	second := f.start.Add(time.Hour)
	extra, previous := f.down.logs[1], f.down.logs[0]
	extra.CreatedAt = second.Add(time.Minute)
	previous.CreatedAt = f.start.Add(-time.Second)
	f.down.logs = append(f.down.logs, extra, previous)
	f.sample(t, 0, 10)
	f.sample(t, 2*time.Hour, 11.25)
	require.NoError(t, f.svc.Settle(ctx, f.start, end, false))
	read := func() []storage.MarginFact {
		t.Helper()
		rows, err := f.svc.repo.ListFacts(1, f.start.Add(-time.Hour), end)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		return rows
	}
	before := read()
	require.Equal(t, 6.0, before[1].Revenue)
	require.Equal(t, 1.25, before[0].Cost+before[1].Cost)

	// An inclusive downstream endpoint returns the 11:00 log as well, but
	// leaves out 11:01. Neither the 11:00 revenue nor cost may be replaced.
	f.down.logs = f.down.logs[:2]
	require.NoError(t, f.svc.Settle(ctx, f.start.Add(15*time.Minute).UTC(), f.start.Add(30*time.Minute).UTC(), false))
	require.Equal(t, f.start, source.start)
	require.Equal(t, second, source.end)
	after := read()
	require.Equal(t, before[0].Cost, after[0].Cost)
	require.Equal(t, before[0].Revenue, after[0].Revenue)
	require.Equal(t, before[1], after[1])
}

func TestSettlementSnapshotStandaloneRecordBounds(t *testing.T) {
	start := time.Date(2025, 6, 1, 10, 0, 0, 0, shanghai)
	end := start.Add(30 * time.Minute)
	result := &connector.MarginUsageResult{QuotaPerUnit: 100, Records: []connector.MarginUsageRecord{
		{CreatedAt: start.Add(-time.Second), Quota: 90},
		{CreatedAt: start, Quota: 10},
		{CreatedAt: end.Add(-time.Second), Quota: 40},
		{CreatedAt: end, Quota: 80},
	}}
	usage := standaloneRecords(result, &storage.Channel{}, start, end)
	require.Len(t, usage.byBucket, 1)
	require.Equal(t, hourlyCharge{cost: 0.5, quota: 50}, usage.byBucket[start])
}
