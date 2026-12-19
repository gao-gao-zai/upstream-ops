package nativenotify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeBus is an in-memory durable log with the bus and offset store contract.
type fakeBus struct {
	mu       sync.Mutex
	events   []eventbus.Event
	next     uint64
	earliest uint64
	handler  eventbus.Subscriber
	offsets  map[string]uint64
	saves    int
}

func newFakeBus() *fakeBus { return &fakeBus{offsets: map[string]uint64{}} }

func (b *fakeBus) Subscribe(_ string, handler eventbus.Subscriber) func() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handler = handler
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.handler = nil
	}
}

func (b *fakeBus) Replay(after, through uint64, limit int) ([]eventbus.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := []eventbus.Event{}
	for _, event := range b.events {
		if event.Sequence > after && (through == 0 || event.Sequence <= through) && event.Sequence >= b.earliest {
			out = append(out, event)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (b *fakeBus) EarliestSequence() (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, event := range b.events {
		if event.Sequence >= b.earliest {
			return event.Sequence, nil
		}
	}
	return 0, nil
}

func (b *fakeBus) HighWatermark() (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.next, nil
}

func (b *fakeBus) ConsumerOffset(consumer string) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.offsets[consumer], nil
}

func (b *fakeBus) LoadConsumerOffset(consumer string) (uint64, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	value, found := b.offsets[consumer]
	return value, found, nil
}

func (b *fakeBus) SaveConsumerOffset(consumer string, sequence uint64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.saves++
	if current, found := b.offsets[consumer]; !found || sequence > current {
		b.offsets[consumer] = sequence
	}
	return nil
}

func (b *fakeBus) offset() uint64 {
	value, _ := b.ConsumerOffset(Consumer)
	return value
}

// publish appends an event and wakes subscribers, like eventbus.Bus.
func (b *fakeBus) publish(event eventbus.Event) uint64 {
	b.mu.Lock()
	b.next++
	event.Sequence = b.next
	if event.ID == "" {
		event.ID = eventbus.NewID()
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now()
	}
	b.events = append(b.events, event)
	handler := b.handler
	b.mu.Unlock()
	if handler != nil {
		_ = handler(context.Background(), event)
	}
	return event.Sequence
}

func (b *fakeBus) publishForwardable(count int) {
	for index := range count {
		b.publish(eventbus.Event{Type: "downstream.connection.failed", Data: map[string]any{"downstream_id": uint(index + 1), "error": "dial tcp 203.0.113.9:443: connection refused"}})
	}
}

func (b *fakeBus) publishFiltered(count int) {
	for range count {
		b.publish(eventbus.Event{Type: "monitor.balance.changed", Data: map[string]any{"channel_id": uint(3), "balance": 1.5}})
	}
}

type fakeSource struct{}

var testSource = strings.Repeat("ab", 32)

func (fakeSource) SourceID() (string, error) { return testSource, nil }

type decodedBatch struct {
	Version int         `json:"version"`
	Source  string      `json:"source"`
	Events  []wireEvent `json:"events"`
}

type fakePusher struct {
	mu      sync.Mutex
	bodies  [][]byte
	respond func(decodedBatch) int
}

func (p *fakePusher) PushNotifyEvents(_ context.Context, body []byte) (int, error) {
	var batch decodedBatch
	if err := json.Unmarshal(body, &batch); err != nil {
		return 0, err
	}
	p.mu.Lock()
	p.bodies = append(p.bodies, append([]byte(nil), body...))
	respond := p.respond
	p.mu.Unlock()
	if respond == nil {
		return 200, nil
	}
	return respond(batch), nil
}

func (p *fakePusher) batches(t *testing.T) []decodedBatch {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]decodedBatch, 0, len(p.bodies))
	for _, body := range p.bodies {
		var batch decodedBatch
		require.NoError(t, json.Unmarshal(body, &batch))
		out = append(out, batch)
	}
	return out
}

func (p *fakePusher) calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.bodies)
}

func sequences(batch decodedBatch) []int64 {
	out := make([]int64, 0, len(batch.Events))
	for _, event := range batch.Events {
		out = append(out, event.Sequence)
	}
	return out
}

func startForwarder(t *testing.T, bus *fakeBus, pusher *fakePusher, configure ...func(*Forwarder)) *Forwarder {
	t.Helper()
	forwarder, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: pusher, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, err)
	forwarder.flushDelay = 5 * time.Millisecond
	forwarder.idlePoll = 20 * time.Millisecond
	forwarder.saveEvery = 20 * time.Millisecond
	forwarder.backoffMin = 2 * time.Millisecond
	forwarder.backoffMax = 8 * time.Millisecond
	for _, apply := range configure {
		apply(forwarder)
	}
	forwarder.start(context.Background())
	t.Cleanup(forwarder.Close)
	return forwarder
}

const eventually = 3 * time.Second

func TestForwarderStartsAtHighWatermark(t *testing.T) {
	bus := newFakeBus()
	bus.publishForwardable(3)
	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 3 }, eventually, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, pusher.calls(), "history before the first start is not replayed")

	bus.publishForwardable(1)
	require.Eventually(t, func() bool { return bus.offset() == 4 }, eventually, time.Millisecond)
	batches := pusher.batches(t)
	require.Len(t, batches, 1)
	require.Equal(t, []int64{4}, sequences(batches[0]))
	require.Equal(t, 1, batches[0].Version)
	require.Equal(t, testSource, batches[0].Source)
}

// A first start on an empty log saves offset 0; a restart before anything was
// acknowledged replays from there instead of jumping to the high watermark.
func TestForwarderRestartKeepsSavedZeroOffset(t *testing.T) {
	bus := newFakeBus()
	paused := &fakePusher{respond: func(decodedBatch) int { return 503 }}
	first := startForwarder(t, bus, paused)
	require.Eventually(t, func() bool {
		_, found, _ := bus.LoadConsumerOffset(Consumer)
		return found
	}, eventually, time.Millisecond)
	bus.publishForwardable(2)
	require.Eventually(t, func() bool { return paused.calls() >= 2 }, eventually, time.Millisecond)
	first.Close()
	require.Zero(t, bus.offset())

	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 2 }, eventually, time.Millisecond)
	batches := pusher.batches(t)
	require.NotEmpty(t, batches)
	require.Equal(t, []int64{1, 2}, sequences(batches[0]), "the unacknowledged events are delivered after the restart")
}

func TestForwarderAdvancesOffsetOnlyAfter2xx(t *testing.T) {
	for _, status := range []int{503, 500, 401, 404, 409} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			bus := newFakeBus()
			bus.publishFiltered(1)
			bus.offsets[Consumer] = 1
			bus.publishForwardable(2)
			var open atomic.Bool
			pusher := &fakePusher{respond: func(decodedBatch) int {
				if open.Load() {
					return 200
				}
				return status
			}}
			startForwarder(t, bus, pusher)
			require.Eventually(t, func() bool { return pusher.calls() >= 4 }, eventually, time.Millisecond)
			require.EqualValues(t, 1, bus.offset(), "a rejected batch never moves the offset")
			pusher.mu.Lock()
			for _, body := range pusher.bodies {
				require.Equal(t, string(pusher.bodies[0]), string(body), "retries resend the same batch")
			}
			pusher.mu.Unlock()
			open.Store(true)
			require.Eventually(t, func() bool { return bus.offset() == 3 }, eventually, time.Millisecond)
			last := pusher.batches(t)
			require.Equal(t, []int64{2, 3}, sequences(last[len(last)-1]))
		})
	}
}

func TestForwarderBacksOffBetweenRetries(t *testing.T) {
	forwarder, err := newForwarder(Options{Events: newFakeBus(), Offsets: newFakeBus(), States: fakeSource{}, Client: &fakePusher{}})
	require.NoError(t, err)
	delay := forwarder.backoffMin
	require.Equal(t, time.Second, delay)
	var steps []time.Duration
	for range 8 {
		delay = forwarder.nextBackoff(delay)
		steps = append(steps, delay)
	}
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute, time.Minute}, steps)

	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	bus.publishForwardable(1)
	var stamps []time.Time
	var mu sync.Mutex
	pusher := &fakePusher{respond: func(decodedBatch) int {
		mu.Lock()
		defer mu.Unlock()
		stamps = append(stamps, time.Now())
		return 503
	}}
	startForwarder(t, bus, pusher, func(f *Forwarder) { f.backoffMin, f.backoffMax = 20*time.Millisecond, 80*time.Millisecond })
	require.Eventually(t, func() bool { return pusher.calls() >= 4 }, eventually, time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	require.GreaterOrEqual(t, stamps[1].Sub(stamps[0]), 20*time.Millisecond)
	require.GreaterOrEqual(t, stamps[3].Sub(stamps[2]), 80*time.Millisecond, "backoff doubles up to its cap")
	require.EqualValues(t, 1, bus.offset())
}

func TestForwarderBatchLimits(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	bus.publishForwardable(40)
	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 41 }, eventually, time.Millisecond)
	batches := pusher.batches(t)
	require.Len(t, batches, 2)
	require.Len(t, batches[0].Events, 32)
	require.Len(t, batches[1].Events, 8)
	require.EqualValues(t, 2, batches[0].Events[0].Sequence)
	require.EqualValues(t, 34, batches[1].Events[0].Sequence)

	bus = newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	bus.publishForwardable(20)
	pusher = &fakePusher{}
	startForwarder(t, bus, pusher, func(f *Forwarder) { f.maxBody = 700 })
	require.Eventually(t, func() bool { return bus.offset() == 21 }, eventually, time.Millisecond)
	var delivered []int64
	pusher.mu.Lock()
	for _, body := range pusher.bodies {
		require.LessOrEqual(t, len(body), 700)
	}
	pusher.mu.Unlock()
	batches = pusher.batches(t)
	require.Greater(t, len(batches), 4)
	for _, batch := range batches {
		delivered = append(delivered, sequences(batch)...)
	}
	want := make([]int64, 0, 20)
	for sequence := int64(2); sequence <= 21; sequence++ {
		want = append(want, sequence)
	}
	require.Equal(t, want, delivered, "every event once, in order")
}

func TestForwarderSplitsAndSkipsRejectedEvents(t *testing.T) {
	for _, status := range []int{400, 403} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			bus := newFakeBus()
			bus.publishFiltered(1)
			bus.offsets[Consumer] = 1
			bus.publishForwardable(3)
			pusher := &fakePusher{respond: func(batch decodedBatch) int {
				if len(batch.Events) > 1 || batch.Events[0].Sequence == 3 {
					return status
				}
				return 200
			}}
			startForwarder(t, bus, pusher)
			require.Eventually(t, func() bool { return bus.offset() == 4 }, eventually, time.Millisecond)
			var sent [][]int64
			for _, batch := range pusher.batches(t) {
				sent = append(sent, sequences(batch))
			}
			assert.Equal(t, [][]int64{{2, 3, 4}, {2}, {3}, {4}}, sent, "a rejected event is skipped after splitting the batch")
		})
	}
}

func TestForwarderSavesOffsetPastFilteredEvents(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	bus.publishFiltered(5)
	require.Eventually(t, func() bool { return bus.offset() == 6 }, eventually, time.Millisecond)
	require.Zero(t, pusher.calls())
}

func gapID(from, through uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d", testSource, from, through)))
	return "gap-" + hex.EncodeToString(sum[:])[:32]
}

func TestForwarderFoldsExpiredEventsIntoGap(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(5)
	bus.offsets[Consumer] = 5
	bus.publishForwardable(7)
	bus.earliest = 10 // 6..9 were removed by retention
	var calls atomic.Int32
	pusher := &fakePusher{respond: func(decodedBatch) int {
		if calls.Add(1) == 1 {
			return 503
		}
		return 200
	}}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 12 }, eventually, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	batches := pusher.batches(t)
	require.Len(t, batches, 2)
	require.Equal(t, batches[0], batches[1], "a retried gap is the same event")
	require.Len(t, batches[0].Events, 1)
	gap := batches[0].Events[0]
	require.Equal(t, gapID(6, 12), gap.ID)
	require.Len(t, gap.ID, 36)
	require.Equal(t, "notify.event_gap", gap.Type)
	require.EqualValues(t, 12, gap.Sequence)
	require.Equal(t, wireData{FromSequence: 6, ThroughSequence: 12, Skipped: 7, Reason: "expired"}, gap.Data)
	require.InDelta(t, time.Now().Unix(), gap.OccurredAt, 5)
}

func TestForwarderFoldsBacklogIntoGap(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	old := time.Now().Add(-7 * time.Hour).Truncate(time.Second)
	bus.publish(eventbus.Event{Type: "downstream.connection.failed", OccurredAt: old, Data: map[string]any{"downstream_id": uint(1)}})
	bus.publish(eventbus.Event{Type: "downstream.connection.failed", OccurredAt: old.Add(time.Minute), Data: map[string]any{"downstream_id": uint(2)}})
	bus.publishFiltered(1)
	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 4 }, eventually, time.Millisecond)
	bus.publishForwardable(1)
	require.Eventually(t, func() bool { return bus.offset() == 5 }, eventually, time.Millisecond)
	batches := pusher.batches(t)
	require.Len(t, batches, 2)
	gap := batches[0].Events[0]
	require.Equal(t, "notify.event_gap", gap.Type)
	require.Equal(t, gapID(2, 4), gap.ID)
	require.Equal(t, wireData{FromSequence: 2, ThroughSequence: 4, Skipped: 3, Reason: "backlog", OldestUnix: old.Unix()}, gap.Data)
	require.Equal(t, []int64{5}, sequences(batches[1]), "live events follow the gap")
}

func TestEncodeBatchMatchesSize(t *testing.T) {
	events := []pendingEvent{{raw: json.RawMessage(`{"a":1}`)}, {raw: json.RawMessage(`{"b":2}`)}}
	body := encodeBatch(testSource, events)
	require.Len(t, body, batchSize(testSource, len(events[0].raw)+len(events[1].raw), 2))
	var decoded map[string]any
	require.NoError(t, json.Unmarshal(body, &decoded))
	require.EqualValues(t, 1, decoded["version"])
	require.Equal(t, testSource, decoded["source"])
}

// A success the gap fold dropped never reached the host, so the success filter
// forgets it and forwards the next one.
func TestForwarderForwardsSuccessAfterGapDroppedOne(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	var mode atomic.Int32
	pusher := &fakePusher{respond: func(batch decodedBatch) int {
		switch mode.Load() {
		case 1:
			if batch.Events[0].Type != "notify.event_gap" {
				return 503
			}
			mode.Store(2)
		}
		return 200
	}}
	startForwarder(t, bus, pusher, func(f *Forwarder) { f.backlogLimit = 50 * time.Millisecond })
	bus.publish(eventbus.Event{Type: "margin.sync.failed", Data: map[string]any{"job": "collect", "error": "status 502"}})
	require.Eventually(t, func() bool { return bus.offset() == 2 }, eventually, time.Millisecond)
	mode.Store(1)
	bus.publish(eventbus.Event{Type: "margin.sync.completed", Data: map[string]any{"job": "collect"}})
	require.Eventually(t, func() bool { return mode.Load() == 2 && bus.offset() == 3 }, eventually, time.Millisecond)
	bus.publish(eventbus.Event{Type: "margin.sync.completed", Data: map[string]any{"job": "collect"}})
	require.Eventually(t, func() bool {
		for _, batch := range pusher.batches(t) {
			for _, event := range batch.Events {
				if event.Sequence == 4 && event.Type == "margin.sync.completed" && event.Data.Job == "margin_collect" {
					return true
				}
			}
		}
		return false
	}, eventually, time.Millisecond)
}

// A success skipped after a deterministic rejection did not reach the host
// either.
func TestForwarderForwardsSuccessAfterSkippedOne(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	pusher := &fakePusher{respond: func(batch decodedBatch) int {
		if batch.Events[0].Sequence == 3 {
			return 400
		}
		return 200
	}}
	startForwarder(t, bus, pusher)
	bus.publish(eventbus.Event{Type: "scheduler.job.failed", Data: map[string]any{"job": "strategy", "error": "boom"}})
	require.Eventually(t, func() bool { return bus.offset() == 2 }, eventually, time.Millisecond)
	bus.publish(eventbus.Event{Type: "scheduler.job.completed", Data: map[string]any{"job": "strategy"}})
	require.Eventually(t, func() bool { return bus.offset() == 3 }, eventually, time.Millisecond)
	bus.publish(eventbus.Event{Type: "scheduler.job.completed", Data: map[string]any{"job": "strategy"}})
	require.Eventually(t, func() bool { return bus.offset() == 4 }, eventually, time.Millisecond)
	last := pusher.batches(t)
	require.Equal(t, []int64{4}, sequences(last[len(last)-1]))
}

func TestForwarderStatusTracksRetryAndAck(t *testing.T) {
	bus := newFakeBus()
	bus.publishFiltered(1)
	bus.offsets[Consumer] = 1
	var failFirst atomic.Bool
	failFirst.Store(true)
	pusher := &fakePusher{respond: func(decodedBatch) int {
		if failFirst.Load() {
			return 503
		}
		return 200
	}}
	forwarder := startForwarder(t, bus, pusher)
	bus.publish(eventbus.Event{Type: "scheduler.job.failed", Data: map[string]any{"job": "strategy", "error": "boom"}})
	require.Eventually(t, func() bool {
		st := forwarder.Status()
		return st.Enabled && !st.Healthy && st.LastErrorStatus == 503 && st.PendingCount == 1
	}, eventually, time.Millisecond)

	failFirst.Store(false)
	require.Eventually(t, func() bool {
		st := forwarder.Status()
		return st.Enabled && st.Healthy && st.PendingCount == 0 && !st.LastAckAt.IsZero() && st.LastErrorStatus == 0
	}, eventually, time.Millisecond)
}

func TestStartSavesOffsetBeforeFirstHealthBatch(t *testing.T) {
	bus := newFakeBus()
	bus.publishForwardable(3)
	f, err := Start(t.Context(), Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: &fakePusher{respond: func(decodedBatch) int { return 503 }}})
	require.NoError(t, err)
	defer f.Close()
	last, found, err := bus.LoadConsumerOffset(Consumer)
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 3, last)

	bus.publishForwardable(2)
	f.Close()
	require.EqualValues(t, 3, bus.offset())
	pusher := &fakePusher{}
	startForwarder(t, bus, pusher)
	require.Eventually(t, func() bool { return bus.offset() == 5 }, eventually, time.Millisecond)
	require.Equal(t, []int64{4, 5}, sequences(pusher.batches(t)[0]))
}

type failingInitialOffset struct {
	*fakeBus
	failures int
}

func (o *failingInitialOffset) SaveConsumerOffset(consumer string, seq uint64) error {
	if o.failures > 0 {
		o.failures--
		return fmt.Errorf("offset unavailable")
	}
	return o.fakeBus.SaveConsumerOffset(consumer, seq)
}

func TestStartRequiresDurableOffset(t *testing.T) {
	for _, failures := range []int{1, 3} {
		bus := newFakeBus()
		offsets := &failingInitialOffset{fakeBus: bus, failures: failures}
		f, err := Start(t.Context(), Options{Events: bus, Offsets: offsets, States: fakeSource{}, Client: &fakePusher{}})
		if failures == 3 {
			require.ErrorContains(t, err, "offset unavailable")
			require.Nil(t, f)
			continue
		}
		require.NoError(t, err)
		f.Close()
		last, found, err := bus.LoadConsumerOffset(Consumer)
		require.NoError(t, err)
		require.True(t, found)
		require.Zero(t, last)
	}
}
