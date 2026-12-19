package health

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/stretchr/testify/require"
)

type interruptedPoll struct {
	nativePassiveHealthSource
	rows []downstream.HealthLog
	err  error
}

func (s *interruptedPoll) HealthLogsPartial(context.Context, time.Time, time.Time) ([]downstream.HealthLog, bool, error) {
	return s.rows, s.err == nil, s.err
}

func TestCollectionInterruptedPoll(t *testing.T) {
	repo := openBackfillTestRepo(t)
	source := &interruptedPoll{
		nativePassiveHealthSource: nativePassiveHealthSource{channels: []downstream.RemoteChannel{{ID: 10, Name: "poll", Status: 1}}},
		err:                       errors.New("private downstream response"),
	}
	var logs bytes.Buffer
	svc := NewService(repo, source, &fakeHealthUpstream{}, slog.New(slog.NewJSONHandler(&logs, nil)))
	now := time.Now().Truncate(time.Second)
	svc.clock = func() time.Time { return now }
	ctx := t.Context()

	// With no usable data, the error must reach the caller and leave the cursor intact.
	require.ErrorIs(t, svc.CollectNow(ctx), source.err)
	targets, err := repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.Nil(t, targets[0].LastCollectedAt)

	// Keep progress when a later page fails. Replaying the same page never
	// duplicates health evidence, even if the second poll completes normally.
	source.rows = []downstream.HealthLog{{ID: 42, Type: 2, ChannelID: 10, CreatedAt: now.Add(-time.Second), HealthOutcome: "success"}}
	require.NoError(t, svc.CollectNow(ctx))
	require.Contains(t, logs.String(), "health collect partially completed")
	require.NotContains(t, logs.String(), source.err.Error())
	targets, err = repo.ListTargets(false)
	require.NoError(t, err)
	require.Len(t, targets, 1)
	require.NotNil(t, targets[0].LastCollectedAt)
	require.True(t, targets[0].LastCollectedAt.Equal(now))

	source.err = nil
	logs.Reset()
	now = now.Add(time.Minute)
	require.NoError(t, svc.CollectNow(ctx))
	require.NotContains(t, logs.String(), "health collect partially completed")
	rows, err := repo.Observations([]uint{targets[0].ID}, now.Add(-2*time.Minute), now)
	require.NoError(t, err)
	require.Len(t, filterSource(rows, "downstream"), 1)
}
