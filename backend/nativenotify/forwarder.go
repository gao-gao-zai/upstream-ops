// Package nativenotify forwards the Ops events that need attention to the
// NewAPI ticket notification system over the private host-data socket. It is
// a durable consumer of the event log: the offset only moves past an event
// once the host acknowledged it, or once it was filtered out, so delivery is
// at least once and the host deduplicates by event id.
package nativenotify

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
)

// Consumer is the durable consumer offset name of the forwarder.
const Consumer = "newapi_notify_v1"

const (
	maxBatchEvents = 32
	// maxPending bounds the events read ahead of the batch being sent.
	maxPending = 4 * maxBatchEvents
	// maxBatchBody stays below the host's 64 KiB request limit.
	maxBatchBody = 60 << 10
	replayLimit  = 256
)

// EventSource is the Ops event bus: Replay reads the durable log, Subscribe
// only wakes the forwarder early.
type EventSource interface {
	Subscribe(string, eventbus.Subscriber) func()
	Replay(after, through uint64, limit int) ([]eventbus.Event, error)
	EarliestSequence() (uint64, error)
}

// OffsetStore keeps the durable consumer offset. LoadConsumerOffset reports
// whether an offset was saved at all.
type OffsetStore interface {
	LoadConsumerOffset(string) (uint64, bool, error)
	SaveConsumerOffset(string, uint64) error
	HighWatermark() (uint64, error)
}

// SourceStore keeps the stream identity sent with every batch.
type SourceStore interface {
	SourceID() (string, error)
}

// Pusher posts one encoded batch and returns the host status code.
type Pusher interface {
	PushNotifyEvents(context.Context, []byte) (int, error)
}

type Options struct {
	Events             EventSource
	Offsets            OffsetStore
	States             SourceStore
	Channels           ChannelReader
	Client             Pusher
	NativeDownstreamID func() uint
	Log                *slog.Logger
	// Called only for a single permanently rejected recovery. Empty job
	// means only login changed. The producer must ignore superseded IDs.
	OnChannelRecoveryRejected func(channelID uint, eventID, job string, login bool)
}

// BridgeStatus describes the runtime delivery health of the native notify
// forwarder for operator visibility and delegation checks.
type BridgeStatus struct {
	Enabled         bool
	Healthy         bool
	PendingCount    int
	LastAckAt       time.Time
	LastErrorAt     time.Time
	LastErrorStatus int
}

type Forwarder struct {
	events  EventSource
	offsets OffsetStore
	states  SourceStore
	client  Pusher
	project *projector
	log     *slog.Logger

	onChannelRecoveryRejected func(uint, string, string, bool)

	flushDelay   time.Duration
	idlePoll     time.Duration
	saveEvery    time.Duration
	backoffMin   time.Duration
	backoffMax   time.Duration
	backlogLimit time.Duration
	maxBody      int

	statusMu     sync.RWMutex
	status       BridgeStatus
	replayFailed bool

	wake      chan struct{}
	cancel    context.CancelFunc
	done      chan struct{}
	closeOnce sync.Once
}

func newForwarder(options Options) (*Forwarder, error) {
	if options.Events == nil || options.Offsets == nil || options.States == nil || options.Client == nil {
		return nil, errors.New("native notify forwarder dependencies are required")
	}
	log := options.Log
	if log == nil {
		log = slog.Default()
	}
	return &Forwarder{
		events: options.Events, offsets: options.Offsets, states: options.States, client: options.Client,
		project: newProjector(options.Channels, options.NativeDownstreamID), log: log,
		onChannelRecoveryRejected: options.OnChannelRecoveryRejected,

		flushDelay: time.Second, idlePoll: 5 * time.Second, saveEvery: 5 * time.Second,
		backoffMin: time.Second, backoffMax: time.Minute, backlogLimit: 6 * time.Hour, maxBody: maxBatchBody,
		status: BridgeStatus{Enabled: true, Healthy: true},
		wake:   make(chan struct{}, 1), done: make(chan struct{}),
	}, nil
}

// Start establishes the durable first-run boundary before launching the
// forwarder. Subsequent storage and host failures are retried in the background.
func Start(ctx context.Context, options Options) (*Forwarder, error) {
	forwarder, err := newForwarder(options)
	if err != nil {
		return nil, err
	}
	// Capture the first-run boundary before the caller starts producing
	// health events. In particular a saved zero survives an immediate restart.
	// Do not let a background retry skip events produced during startup.
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; ; attempt++ {
		if _, err = forwarder.initialOffset(); err == nil {
			break
		}
		if attempt == 2 {
			return nil, err
		}
		if !wait(ctx, time.Duration(attempt+1)*100*time.Millisecond, nil) {
			return nil, ctx.Err()
		}
	}
	forwarder.start(ctx)
	return forwarder, nil
}

func (f *Forwarder) start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, f.cancel = context.WithCancel(ctx)
	unsubscribe := f.events.Subscribe("native-notify", func(context.Context, eventbus.Event) error {
		select {
		case f.wake <- struct{}{}:
		default:
		}
		return nil
	})
	go func() {
		defer close(f.done)
		defer unsubscribe()
		f.run(ctx)
	}()
}

// Status returns a point-in-time snapshot of the forwarder's bridge delivery state.
func (f *Forwarder) Status() BridgeStatus {
	if f == nil {
		return BridgeStatus{}
	}
	f.statusMu.RLock()
	defer f.statusMu.RUnlock()
	status := f.status
	// A successful log read clears a storage outage, but only an ACK
	// can clear a failed delivery (including one without an HTTP status).
	status.Healthy = status.Healthy && !f.replayFailed
	return status
}

func (f *Forwarder) recordReplay(pending int, err error) {
	f.statusMu.Lock()
	defer f.statusMu.Unlock()
	f.status.PendingCount = pending
	f.replayFailed = err != nil
	if err != nil {
		f.status.LastErrorAt = time.Now()
	}
}

func (f *Forwarder) recordPending(count int) {
	f.statusMu.Lock()
	f.status.PendingCount = count
	f.statusMu.Unlock()
}

func (f *Forwarder) recordAck(pending int) {
	now := time.Now()
	f.statusMu.Lock()
	f.status.Healthy = true
	f.status.PendingCount = pending
	f.status.LastAckAt = now
	f.status.LastErrorStatus = 0
	f.statusMu.Unlock()
}

func (f *Forwarder) recordError(pending int, status int) {
	now := time.Now()
	f.statusMu.Lock()
	f.status.Healthy = false
	f.status.PendingCount = pending
	f.status.LastErrorAt = now
	f.status.LastErrorStatus = status
	f.statusMu.Unlock()
}

// Close stops the forwarder and saves the offset reached; an unacknowledged
// batch is sent again by the next process.
func (f *Forwarder) Close() {
	if f == nil {
		return
	}
	f.closeOnce.Do(func() {
		if f.cancel != nil {
			f.cancel()
			<-f.done
		}
	})
}

func (f *Forwarder) run(ctx context.Context) {
	s, ok := f.open(ctx)
	if !ok {
		return
	}
	defer f.saveOffset(s, true)
	replayBackoff, pushBackoff := f.backoffMin, f.backoffMin
	for ctx.Err() == nil {
		more, err := f.fill(s)
		f.recordReplay(len(s.pending), err)
		if err != nil {
			f.log.Warn("native notify replay failed", "sequence", s.cursor, "err", err)
			if !wait(ctx, replayBackoff, nil) {
				return
			}
			replayBackoff = f.nextBackoff(replayBackoff)
			continue
		}
		// Even an empty read ends a storage outage. Delivery retries keep
		// their own delay across intervening reads and storage failures.
		replayBackoff = f.backoffMin
		advanced := false
		if f.due(s) {
			result := f.push(ctx, s)
			if result == pushRetry {
				if !wait(ctx, pushBackoff, nil) {
					return
				}
				pushBackoff = f.nextBackoff(pushBackoff)
				continue
			}
			advanced = result == pushAccepted || result == pushSkipped
			pushBackoff = f.backoffMin
		}
		f.saveOffset(s, advanced)
		if more || advanced || f.due(s) {
			continue
		}
		delay := f.idlePoll
		if len(s.pending) > 0 {
			delay = f.flushDelay - time.Since(s.pending[0].readAt)
		}
		if s.last > s.saved {
			delay = min(delay, f.saveEvery-time.Since(s.lastSave))
		}
		if !wait(ctx, delay, f.wake) {
			return
		}
	}
}

// open loads the source id and the offset, retrying storage failures.
func (f *Forwarder) open(ctx context.Context) (*stream, bool) {
	backoff := f.backoffMin
	for {
		s, err := f.load()
		if err == nil {
			return s, true
		}
		f.recordReplay(0, err)
		f.log.Warn("native notify forwarder unavailable; retrying", "err", err)
		if !wait(ctx, backoff, nil) {
			return nil, false
		}
		backoff = f.nextBackoff(backoff)
	}
}

func (f *Forwarder) nextBackoff(current time.Duration) time.Duration {
	return min(current*2, f.backoffMax)
}

// wait sleeps for delay, returning early on wake; false when ctx ended.
func wait(ctx context.Context, delay time.Duration, wake <-chan struct{}) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	case <-wake:
		return true
	}
}
