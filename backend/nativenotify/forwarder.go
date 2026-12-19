// Package nativenotify forwards the Ops events that need attention to the
// NewAPI ticket notification system over the private host-data socket. It is
// a durable consumer of the event log: the offset only moves past an event
// once the host acknowledged it, or once it was filtered out, so delivery is
// at least once and the host deduplicates by event id.
package nativenotify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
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

	flushDelay   time.Duration
	idlePoll     time.Duration
	saveEvery    time.Duration
	backoffMin   time.Duration
	backoffMax   time.Duration
	backlogLimit time.Duration
	maxBody      int

	statusMu sync.RWMutex
	status   BridgeStatus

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
	return f.status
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

type pendingEvent struct {
	sequence  uint64
	occurred  time.Time
	readAt    time.Time
	eventType string
	raw       json.RawMessage
}

// stream is the forwarder state of one process. Every event at or below last
// was acknowledged by the host or filtered out; cursor is the last event read
// and projected, so no event is projected twice.
type stream struct {
	source   string
	last     uint64
	cursor   uint64
	saved    uint64
	lastSave time.Time

	pending []pendingEvent
	// batch is the size of the batch already sent once; retries resend the
	// same events in the same order. split sends them one at a time.
	batch int
	split bool
	// gap: pending holds only the synthetic gap event.
	gap bool
}

func (f *Forwarder) run(ctx context.Context) {
	s, ok := f.open(ctx)
	if !ok {
		return
	}
	defer f.saveOffset(s, true)
	backoff := f.backoffMin
	for ctx.Err() == nil {
		if err := f.checkExpired(s); err != nil {
			f.log.Warn("native notify gap check failed", "err", err)
		}
		more := false
		if !s.gap && len(s.pending) < maxPending {
			var err error
			if more, err = f.read(s); err != nil {
				f.log.Warn("native notify replay failed", "sequence", s.cursor, "err", err)
				if !wait(ctx, backoff, nil) {
					return
				}
				backoff = f.nextBackoff(backoff)
				continue
			}
		}
		f.checkBacklog(s)
		acked := false
		if f.due(s) {
			var retry bool
			acked, retry = f.push(ctx, s)
			if retry {
				if !wait(ctx, backoff, nil) {
					return
				}
				backoff = f.nextBackoff(backoff)
				continue
			}
			backoff = f.backoffMin
		}
		f.saveOffset(s, acked)
		if more || acked || f.due(s) {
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
		f.log.Warn("native notify forwarder unavailable; retrying", "err", err)
		if !wait(ctx, backoff, nil) {
			return nil, false
		}
		backoff = f.nextBackoff(backoff)
	}
}

// load starts a first run (no saved offset) at the high watermark instead of
// replaying the whole event retention. A saved 0 is an offset like any other.
func (f *Forwarder) load() (*stream, error) {
	source, err := f.states.SourceID()
	if err != nil {
		return nil, fmt.Errorf("load native notify source: %w", err)
	}
	last, err := f.initialOffset()
	if err != nil {
		return nil, err
	}
	return &stream{source: source, last: last, cursor: last, saved: last, lastSave: time.Now()}, nil
}

func (f *Forwarder) initialOffset() (uint64, error) {
	last, found, err := f.offsets.LoadConsumerOffset(Consumer)
	if err != nil {
		return 0, fmt.Errorf("load native notify offset: %w", err)
	}
	if !found {
		if last, err = f.offsets.HighWatermark(); err != nil {
			return 0, fmt.Errorf("load event high watermark: %w", err)
		}
		if err := f.offsets.SaveConsumerOffset(Consumer, last); err != nil {
			return 0, fmt.Errorf("save native notify offset: %w", err)
		}
	}
	return last, nil
}

// read projects the next events of the log. It reports whether the log may
// hold more events right away.
func (f *Forwarder) read(s *stream) (bool, error) {
	events, err := f.events.Replay(s.cursor, 0, replayLimit)
	if err != nil {
		return false, err
	}
	for _, event := range events {
		if len(s.pending) >= maxPending {
			return false, nil
		}
		if event.Sequence <= s.cursor {
			continue
		}
		if wire, ok := f.project.project(event); ok {
			raw, err := json.Marshal(wire)
			if err != nil {
				return false, err
			}
			s.pending = append(s.pending, pendingEvent{sequence: event.Sequence, occurred: event.OccurredAt, readAt: time.Now(), eventType: event.Type, raw: raw})
		}
		s.cursor = event.Sequence
	}
	if len(s.pending) == 0 {
		s.last = s.cursor
	}
	f.recordPending(len(s.pending))
	return len(events) == replayLimit, nil
}

// due reports whether the batch is sent now: a full batch at once, a partial
// one a moment after its first event, so a burst shares one request.
func (f *Forwarder) due(s *stream) bool {
	if len(s.pending) == 0 {
		return false
	}
	return s.batch > 0 || s.gap || len(s.pending) >= maxBatchEvents || f.batchCount(s) < len(s.pending) ||
		time.Since(s.pending[0].readAt) >= f.flushDelay
}

// batchCount is the number of leading events that fit one request; a single
// event is always sent.
func (f *Forwarder) batchCount(s *stream) int {
	size := 0
	for index, event := range s.pending {
		size += len(event.raw)
		if index > 0 && (index >= maxBatchEvents || batchSize(s.source, size, index+1) > f.maxBody) {
			return index
		}
	}
	return min(len(s.pending), maxBatchEvents)
}

// checkExpired folds the log into a gap when unread events were already
// removed by retention.
func (f *Forwarder) checkExpired(s *stream) error {
	if s.gap {
		return nil
	}
	earliest, err := f.events.EarliestSequence()
	if err != nil {
		return err
	}
	if earliest > s.cursor+1 {
		f.foldGap(s, "expired")
	}
	return nil
}

// checkBacklog folds the log into a gap when the oldest waiting event is too
// old to be worth a push of its own.
func (f *Forwarder) checkBacklog(s *stream) {
	if !s.gap && len(s.pending) > 0 && !s.pending[0].occurred.IsZero() && time.Since(s.pending[0].occurred) > f.backlogLimit {
		f.foldGap(s, "backlog")
	}
}

// foldGap drops everything after last up to the high watermark and replaces
// it with one synthetic event. Its id is derived from the range, so a resent
// gap is a duplicate for the host; a gap folded again after a restart covers
// a longer range under a new id, and the host ignores the part it already
// announced. The success filter forgets what the dropped events taught it.
func (f *Forwarder) foldGap(s *stream, reason string) {
	through, err := f.offsets.HighWatermark()
	if err != nil || through < s.cursor {
		through = s.cursor
	}
	if through <= s.last {
		return
	}
	oldest := int64(0)
	if len(s.pending) > 0 && !s.pending[0].occurred.IsZero() {
		oldest = s.pending[0].occurred.Unix()
	}
	from := s.last + 1
	sum := sha256.Sum256(fmt.Appendf(nil, "%s|%d|%d", s.source, from, through))
	now := time.Now()
	wire := wireEvent{
		ID: "gap-" + hex.EncodeToString(sum[:16]), Sequence: int64(through), Type: "notify.event_gap", OccurredAt: now.Unix(),
		Data: wireData{FromSequence: int64(from), ThroughSequence: int64(through), Skipped: int64(through - s.last), Reason: reason, OldestUnix: oldest},
	}
	raw, _ := json.Marshal(wire)
	f.log.Warn("native notify events folded into a gap", "reason", reason, "from", from, "through", through)
	s.pending = []pendingEvent{{sequence: through, occurred: now, readAt: now, eventType: wire.Type, raw: raw}}
	s.cursor = through
	f.project.forget()
	s.batch, s.split, s.gap = 0, false, true
}

// push sends the batch, or its first event after a deterministic rejection.
// It reports whether events were acknowledged and whether to back off.
func (f *Forwarder) push(ctx context.Context, s *stream) (acked, retry bool) {
	if s.batch == 0 {
		s.batch = f.batchCount(s)
	}
	count := s.batch
	if s.split {
		count = 1
	}
	status, err := f.client.PushNotifyEvents(ctx, encodeBatch(s.source, s.pending[:count]))
	switch {
	case err != nil:
		if ctx.Err() == nil {
			f.log.Warn("native notify push unavailable", "sequence", s.pending[0].sequence, "events", count)
			f.recordError(len(s.pending), 0)
		}
		return false, true
	case status >= 200 && status < 300:
		f.acknowledge(s, count)
		f.recordAck(len(s.pending))
		return true, false
	case status == http.StatusBadRequest || status == http.StatusForbidden:
		if count > 1 {
			// Find the rejected event by sending them one at a time.
			s.split = true
			return false, false
		}
		f.log.Warn("native notify event rejected; skipped", "type", s.pending[0].eventType, "sequence", s.pending[0].sequence, "status", status)
		// A skipped success never reached the host; forward the next one.
		f.project.forget()
		f.acknowledge(s, 1)
		f.recordPending(len(s.pending))
		return true, false
	default:
		// 401/404 mean a capability or generation mismatch, 503 a paused host:
		// never skip; the backlog rule folds a long outage into a gap.
		f.log.Warn("native notify push rejected; retrying", "sequence", s.pending[0].sequence, "events", count, "status", status)
		f.recordError(len(s.pending), status)
		return false, true
	}
}

func (f *Forwarder) acknowledge(s *stream, count int) {
	s.pending = s.pending[count:]
	s.batch -= count
	if s.batch <= 0 {
		s.batch, s.split = 0, false
	}
	s.gap = false
	if len(s.pending) == 0 {
		s.pending = nil
		s.last = s.cursor
		return
	}
	s.last = s.pending[0].sequence - 1
}

// saveOffset persists last after an acknowledgement, and otherwise at most
// every saveEvery while only filtered events pass.
func (f *Forwarder) saveOffset(s *stream, force bool) {
	if s.last <= s.saved || (!force && time.Since(s.lastSave) < f.saveEvery) {
		return
	}
	// A failed save is retried after saveEvery, never in a tight loop.
	s.lastSave = time.Now()
	if err := f.offsets.SaveConsumerOffset(Consumer, s.last); err != nil {
		f.log.Warn("save native notify offset failed", "sequence", s.last, "err", err)
		return
	}
	s.saved = s.last
}

func (f *Forwarder) nextBackoff(current time.Duration) time.Duration {
	return min(current*2, f.backoffMax)
}

const batchPrefix = `{"version":1,"source":`

func encodeBatch(source string, events []pendingEvent) []byte {
	encodedSource, _ := json.Marshal(source)
	body := make([]byte, 0, batchSize(source, 0, len(events)))
	body = append(body, batchPrefix...)
	body = append(body, encodedSource...)
	body = append(body, `,"events":[`...)
	for index, event := range events {
		if index > 0 {
			body = append(body, ',')
		}
		body = append(body, event.raw...)
	}
	return append(body, "]}"...)
}

// batchSize is the encoded size of a batch whose events take eventBytes.
func batchSize(source string, eventBytes, count int) int {
	size := len(batchPrefix) + len(source) + 2 + len(`,"events":[`) + eventBytes + len("]}")
	if count > 1 {
		size += count - 1
	}
	return size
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
