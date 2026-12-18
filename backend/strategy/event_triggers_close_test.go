package strategy

import (
	"context"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

// stuckEventTriggerTarget blocks Evaluate until its context ends, like an
// evaluation stuck behind slow queries or upstream calls.
type stuckEventTriggerTarget struct {
	fakeEventTriggerTarget
	started chan struct{}
	ctxErr  chan error
}

func (f *stuckEventTriggerTarget) Evaluate(ctx context.Context, _ string) (*PlanDetail, error) {
	close(f.started)
	<-ctx.Done()
	f.ctxErr <- ctx.Err()
	return nil, ctx.Err()
}

func TestEventTriggerManagerCloseCancelsRunningEvaluation(t *testing.T) {
	target := &stuckEventTriggerTarget{
		fakeEventTriggerTarget: fakeEventTriggerTarget{
			policy: storage.StrategyPolicy{
				Enabled: true, EventTriggers: []string{EventTriggerUpstreamRate}, EventDebounceSecs: 0,
			},
			bound: map[uint]bool{9: true},
		},
		started: make(chan struct{}),
		ctxErr:  make(chan error, 1),
	}
	manager := NewEventTriggerManager(target, eventbus.NopPublisher{}, nil)
	manager.closeGrace = 50 * time.Millisecond
	manager.closeCancelWait = 5 * time.Second

	require.NoError(t, manager.HandleEvent(context.Background(), eventbus.Event{
		Type: "monitor.rate.changed", Data: map[string]any{"channel_id": uint(9)},
	}))
	select {
	case <-target.started:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "evaluation did not start")
	}

	begin := time.Now()
	manager.Close()
	require.Less(t, time.Since(begin), 2*time.Second, "running evaluation should be cancelled")
	select {
	case err := <-target.ctxErr:
		require.ErrorIs(t, err, context.Canceled)
	default:
		require.FailNow(t, "evaluation did not observe cancellation before Close returned")
	}
}
