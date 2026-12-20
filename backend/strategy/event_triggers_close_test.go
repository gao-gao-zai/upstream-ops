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

type controlledReplaySource struct {
	fakeReliableEventSource
	replay func(after, through uint64, limit int) ([]eventbus.Event, error)
}

func (s *controlledReplaySource) Replay(after, through uint64, limit int) ([]eventbus.Event, error) {
	return s.replay(after, through, limit)
}

func TestEventTriggerManagerCloseBoundsBlockedReplay(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	source := &controlledReplaySource{
		replay: func(_, _ uint64, _ int) ([]eventbus.Event, error) {
			close(started)
			<-release // Replay has no context and can block inside the database driver.
			return []eventbus.Event{{Sequence: 1}}, nil
		},
	}
	offsets := &fakeEventOffsetStore{offsets: make(map[string]uint64)}
	manager := NewEventTriggerManager(&fakeEventTriggerTarget{}, nil, nil)
	manager.closeGrace, manager.closeCancelWait = 20*time.Millisecond, 20*time.Millisecond
	require.NoError(t, manager.Start(t.Context(), source, offsets, "test"))
	defer func() {
		close(release)
		manager.Close()
		require.True(t, waitGroupWithin(&manager.running, 2*time.Second))
		offset, err := offsets.ConsumerOffset("test")
		require.NoError(t, err)
		require.Zero(t, offset, "a late replay result must not be acknowledged")
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("replay did not start")
	}
	done := make(chan struct{})
	go func() {
		manager.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close blocked on a replay that ignored cancellation")
	}
}

type cancelOnAckStore struct {
	fakeEventOffsetStore
	cancelAt uint64
	cancel   context.CancelFunc
}

func (s *cancelOnAckStore) AcknowledgeStrategyEvent(consumer string, sequence uint64, item *storage.StrategyTriggerInbox, wait time.Duration) error {
	err := s.fakeEventOffsetStore.AcknowledgeStrategyEvent(consumer, sequence, item, wait)
	if sequence == s.cancelAt {
		s.cancel()
	}
	return err
}

func TestEventTriggerManagerCancellationStopsReplay(t *testing.T) {
	for _, cancelAt := range []uint64{1, 256} {
		ctx, cancel := context.WithCancel(t.Context())
		store := &cancelOnAckStore{cancelAt: cancelAt, cancel: cancel}
		store.offsets = make(map[string]uint64)
		source := &controlledReplaySource{}
		for i := uint64(1); i <= 257; i++ {
			source.Add(eventbus.Event{Sequence: i})
		}
		pages := 0
		source.replay = func(after, through uint64, limit int) ([]eventbus.Event, error) {
			pages++
			return source.fakeReliableEventSource.Replay(after, through, limit)
		}
		manager := NewEventTriggerManager(&fakeEventTriggerTarget{}, nil, nil)
		var last uint64
		err := manager.consumeSession(ctx, source, store, "test", &last)
		cancel()
		manager.Close()
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, cancelAt, last)
		require.Equal(t, 1, pages, "no additional replay page after cancellation")
	}
}
