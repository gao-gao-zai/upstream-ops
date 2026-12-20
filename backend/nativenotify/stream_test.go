package nativenotify

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/stretchr/testify/require"
)

// Drive one process synchronously so each simulated crash is exactly between
// durable writes, with no graceful shutdown checkpoint or background retries.
func replayForTest(t *testing.T, bus *fakeBus, offsets OffsetStore, client Pusher) (*Forwarder, *stream) {
	t.Helper()
	f, err := newForwarder(Options{Events: bus, Offsets: offsets, States: fakeSource{}, Client: client})
	require.NoError(t, err)
	s, err := f.load()
	require.NoError(t, err)
	_, err = f.read(s)
	require.NoError(t, err)
	return f, s
}

func TestForwarderRestartAfterPartialSplitKeepsUnsettledTail(t *testing.T) {
	bus := newFakeBus()
	bus.offsets[Consumer] = 0
	bus.publishForwardable(1)
	bus.publishFiltered(2)
	bus.publishForwardable(2)
	status := 503
	client := &fakePusher{respond: func(decodedBatch) int { return status }}
	f, s := replayForTest(t, bus, bus, client)
	require.Equal(t, pushRetry, f.push(t.Context(), s))

	// Reading ahead cannot add events to an uncertain request or move its checkpoint.
	bus.publishForwardable(1)
	bus.publishFiltered(1)
	_, err := f.read(s)
	require.NoError(t, err)
	status = 400
	require.Equal(t, pushSplit, f.push(t.Context(), s))
	require.Equal(t, client.bodies[0], client.bodies[1])
	require.Zero(t, s.last)
	require.Zero(t, bus.offset())
	status = 204
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.EqualValues(t, 3, bus.offset(), "the first two filtered events are covered")
	status = 503
	require.Equal(t, pushRetry, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.EqualValues(t, 3, bus.offset())
	batches := client.batches(t)
	require.Equal(t, []int64{1, 4, 5}, sequences(batches[0]))
	require.Equal(t, []int64{1}, sequences(batches[2]))
	require.Equal(t, []int64{4}, sequences(batches[3]))

	restarted := &fakePusher{}
	f, s = replayForTest(t, bus, bus, restarted)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	replay := restarted.batches(t)[0]
	require.Equal(t, []int64{4, 5, 6}, sequences(replay))
	require.Equal(t, batches[3].Events[0].ID, replay.Events[0].ID)
	require.EqualValues(t, 7, bus.offset(), "the trailing filtered event is covered after the last ACK")
}

func TestForwarderRestartAfterCheckpointFailureReusesEventIdentity(t *testing.T) {
	bus := newFakeBus()
	bus.offsets[Consumer] = 0
	bus.publishForwardable(2)
	client := &fakePusher{}
	offsets := &failingInitialOffset{fakeBus: bus, failures: 1}
	f, s := replayForTest(t, bus, offsets, client)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.EqualValues(t, 2, s.last)
	require.Zero(t, s.saved)
	require.Zero(t, bus.offset())

	bus.publishForwardable(1)
	f, s = replayForTest(t, bus, bus, client)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	batches := client.batches(t)
	require.Len(t, batches, 2)
	require.Equal(t, []int64{1, 2, 3}, sequences(batches[1]))
	require.Equal(t, batches[0].Source, batches[1].Source)
	require.Equal(t, batches[0].Events, batches[1].Events[:2], "the host can deduplicate already acknowledged events")
	require.EqualValues(t, 3, bus.offset())
}

func TestReplayMonitorSuccessAfterStandaloneLoginFailure(t *testing.T) {
	bus := newFakeBus()
	bus.offsets[Consumer] = 0
	login := map[string]any{"channel_id": uint(3)}
	success := eventbus.Event{Type: "monitor.channel.succeeded", Data: map[string]any{"channel_id": uint(3), "job": "balance"}}
	for _, event := range []eventbus.Event{
		success,
		{Type: "channel.login.failed", Data: login},
		{Type: "channel.login.failed", Data: login},
		success,
		{Type: "channel.login.succeeded", Data: login},
		success,
	} {
		bus.publish(replayed(t, event))
	}
	client := &fakePusher{}
	f, s := replayForTest(t, bus, bus, client)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.Equal(t, []int64{1, 2, 3, 4}, sequences(client.batches(t)[0]))
	require.EqualValues(t, 6, bus.offset())
}

func TestRejectedMonitorSuccessUndoesOnlyNewRecoveries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix []string
		job    string
		login  bool
		want   []int64
	}{
		{"both", nil, "balance", true, []int64{2, 3}},
		{"job only", []string{"channel.login.succeeded"}, "balance", false, []int64{4}},
		{"login only", []string{"monitor.channel.succeeded", "channel.login.failed"}, "", true, []int64{4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := newFakeBus()
			bus.offsets[Consumer] = 0
			publish := func(kind string) {
				bus.publish(eventbus.Event{Type: kind, Data: map[string]any{"channel_id": uint(3), "job": "balance"}})
			}
			for _, kind := range tc.prefix {
				publish(kind)
			}
			client := &fakePusher{}
			f, s := replayForTest(t, bus, bus, client)
			if len(tc.prefix) > 0 {
				require.Equal(t, pushAccepted, f.push(t.Context(), s))
			}
			publish("monitor.channel.succeeded")
			publish("channel.login.succeeded")
			publish("monitor.channel.succeeded")
			_, err := f.read(s)
			require.NoError(t, err)
			require.Len(t, s.pending, 1)
			var rearmed bool
			f.onChannelRecoveryRejected = func(channelID uint, eventID, job string, login bool) {
				require.Equal(t, uint(3), channelID)
				require.Equal(t, bus.events[len(tc.prefix)].ID, eventID)
				require.Equal(t, tc.job, job)
				require.Equal(t, tc.login, login)
				rearmed = true
			}
			client.respond = func(decodedBatch) int { return 403 }
			require.Equal(t, pushSkipped, f.push(t.Context(), s))
			require.True(t, rearmed)
			require.EqualValues(t, len(tc.prefix)+1, s.last)
			_, err = f.read(s)
			require.NoError(t, err)
			require.NotEmpty(t, s.pending)
			client.respond = nil
			require.Equal(t, pushAccepted, f.push(t.Context(), s))
			batches := client.batches(t)
			require.Equal(t, tc.want, sequences(batches[len(batches)-1]))
		})
	}
}

func TestRejectedRecoveryReconsidersReadAhead(t *testing.T) {
	for _, status := range []int{400, 403} {
		for _, restart := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d/restart=%t", status, restart), func(t *testing.T) {
				bus := newFakeBus()
				bus.offsets[Consumer] = 0
				job := map[string]any{"job": "strategy"}
				bus.publish(eventbus.Event{Type: "scheduler.job.failed", Data: job})
				client := &fakePusher{respond: func(batch decodedBatch) int {
					if batch.Events[0].Sequence == 2 {
						return status
					}
					return 204
				}}
				f, s := replayForTest(t, bus, bus, client)
				require.Equal(t, pushAccepted, f.push(t.Context(), s))
				f.saveOffset(s, true)
				completed := eventbus.Event{Type: "scheduler.job.completed", Data: job}
				bus.publish(completed)
				bus.publish(completed)
				_, err := f.read(s)
				require.NoError(t, err)
				require.Len(t, s.pending, 1)
				require.EqualValues(t, 3, s.cursor)
				require.Equal(t, pushSkipped, f.push(t.Context(), s))
				f.saveOffset(s, true)
				require.EqualValues(t, 2, bus.offset())
				if restart {
					f, s = replayForTest(t, bus, bus, client)
				} else {
					_, err = f.read(s)
					require.NoError(t, err)
				}
				require.Len(t, s.pending, 1)
				require.Equal(t, pushAccepted, f.push(t.Context(), s))
				bus.publish(completed)
				_, err = f.read(s)
				require.NoError(t, err)
				require.Empty(t, s.pending, "a confirmed recovery suppresses subsequent completions")
				f.saveOffset(s, true)
				require.EqualValues(t, 4, bus.offset())
				batches := client.batches(t)
				require.Len(t, batches, 3)
				for i, batch := range batches {
					require.Equal(t, []int64{int64(i + 1)}, sequences(batch))
				}
			})
		}
	}
}

func TestSplitRecoveryRollbackPreservesAcknowledgedKeysAndOrder(t *testing.T) {
	bus := newFakeBus()
	bus.offsets[Consumer] = 0
	publish := func(job, state string) {
		bus.publish(eventbus.Event{Type: "scheduler.job." + state, Data: map[string]any{"job": job}})
	}
	publish("health_collect", "completed") // accepted in the split prefix
	publish("strategy", "completed")       // rejected
	publish("health_collect", "completed") // still covered by event 1
	publish("strategy", "completed")       // required after event 2 is rejected
	publish("health_collect", "failed")
	publish("health_collect", "completed")
	publish("strategy", "completed")
	client := &fakePusher{respond: func(batch decodedBatch) int {
		if len(batch.Events) > 1 || batch.Events[0].Sequence == 2 {
			return 400
		}
		return 204
	}}
	f, s := replayForTest(t, bus, bus, client)
	require.Equal(t, pushSplit, f.push(t.Context(), s))
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	require.Equal(t, pushSkipped, f.push(t.Context(), s))
	require.EqualValues(t, 2, s.last)
	_, err := f.read(s)
	require.NoError(t, err)
	require.Len(t, s.pending, 3)
	for range 3 {
		require.Equal(t, pushAccepted, f.push(t.Context(), s))
	}
	f.saveOffset(s, true)
	require.EqualValues(t, 7, bus.offset())
	var sent [][]int64
	for _, batch := range client.batches(t) {
		sent = append(sent, sequences(batch))
	}
	require.Equal(t, [][]int64{{1, 2, 5, 6}, {1}, {2}, {4}, {5}, {6}}, sent)
}

func TestAcceptedRecoveryIncludesReadAheadInCheckpoint(t *testing.T) {
	bus := newFakeBus()
	bus.offsets[Consumer] = 0
	for range 3 {
		bus.publish(eventbus.Event{Type: "scheduler.job.completed", Data: map[string]any{"job": "strategy"}})
	}
	client := &fakePusher{}
	f, s := replayForTest(t, bus, bus, client)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.EqualValues(t, 3, bus.offset())
	require.Equal(t, []int64{1}, sequences(client.batches(t)[0]))
	_, s = replayForTest(t, bus, bus, client)
	require.Empty(t, s.pending)
}

type retentionBus struct {
	*fakeBus
	failEarliest  atomic.Bool
	failWatermark bool
	pruneTo       uint64
	reads         atomic.Int32
}

func (b *retentionBus) EarliestSequence() (uint64, error) {
	if b.failEarliest.Load() {
		return 0, fmt.Errorf("earliest unavailable")
	}
	return b.fakeBus.EarliestSequence()
}

func (b *retentionBus) HighWatermark() (uint64, error) {
	if b.failWatermark {
		return 0, fmt.Errorf("watermark unavailable")
	}
	return b.fakeBus.HighWatermark()
}

func (b *retentionBus) Replay(after, through uint64, limit int) ([]eventbus.Event, error) {
	b.reads.Add(1)
	if b.pruneTo != 0 {
		b.earliest, b.pruneTo = b.pruneTo, 0
	}
	return b.fakeBus.Replay(after, through, limit)
}

func TestRetentionLookupFailuresCannotSkipTheGap(t *testing.T) {
	bus := &retentionBus{fakeBus: newFakeBus(), failWatermark: true}
	bus.failEarliest.Store(true)
	bus.publishForwardable(12)
	bus.earliest = 10
	bus.offsets[Consumer] = 5
	client := &fakePusher{}
	f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
	require.NoError(t, err)
	s, err := f.load()
	require.NoError(t, err)
	_, err = f.fill(s)
	require.ErrorContains(t, err, "earliest unavailable")
	bus.failEarliest.Store(false)
	_, err = f.fill(s)
	require.ErrorContains(t, err, "watermark unavailable")
	require.Zero(t, bus.reads.Load())
	require.Empty(t, s.pending)
	require.EqualValues(t, 5, s.cursor)
	f.saveOffset(s, true)
	require.EqualValues(t, 5, bus.offset())

	bus.failWatermark = false
	_, err = f.fill(s)
	require.NoError(t, err)
	require.True(t, s.gap)
	require.EqualValues(t, 5, s.last)
	require.Equal(t, pushAccepted, f.push(t.Context(), s))
	f.saveOffset(s, true)
	require.EqualValues(t, 12, bus.offset())
	require.Equal(t, gapID(6, 12), client.batches(t)[0].Events[0].ID)
}

func TestReplayRechecksOnlyConfirmedRetentionGaps(t *testing.T) {
	for _, prune := range []bool{false, true} {
		t.Run(fmt.Sprintf("prune=%t", prune), func(t *testing.T) {
			bus := &retentionBus{fakeBus: newFakeBus()}
			bus.publishFiltered(5)
			bus.offsets[Consumer] = 5
			if prune {
				bus.publishForwardable(4)
				bus.pruneTo = 10 // retention races the first earliest-sequence check
			} else {
				bus.next = 9 // explicitly assigned sparse sequences, no retention
			}
			bus.publishFiltered(2)
			bus.publishForwardable(1)
			client := &fakePusher{}
			f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
			require.NoError(t, err)
			s, err := f.load()
			require.NoError(t, err)
			_, err = f.fill(s)
			require.NoError(t, err)
			require.Equal(t, prune, s.gap)
			require.Equal(t, pushAccepted, f.push(t.Context(), s))
			event := client.batches(t)[0].Events[0]
			require.EqualValues(t, 12, event.Sequence)
			if prune {
				require.Equal(t, gapID(6, 12), event.ID)
			} else {
				require.Equal(t, "downstream.connection.failed", event.Type)
			}
		})
	}
}

func TestBacklogWatermarkFailurePreservesPendingBatch(t *testing.T) {
	bus := &retentionBus{fakeBus: newFakeBus(), failWatermark: true}
	bus.offsets[Consumer] = 0
	bus.publish(eventbus.Event{
		Type: "scheduler.job.failed", Data: map[string]any{"job": "strategy"},
		OccurredAt: time.Now().Add(-24 * time.Hour),
	})
	f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: &fakePusher{}})
	require.NoError(t, err)
	s, err := f.load()
	require.NoError(t, err)
	_, err = f.fill(s)
	require.ErrorContains(t, err, "watermark unavailable")
	require.Zero(t, s.last)
	require.False(t, s.gap)
	require.Len(t, s.pending, 1)
	require.Equal(t, "scheduler.job.failed", s.pending[0].eventType)
	bus.failWatermark = false
	_, err = f.fill(s)
	require.NoError(t, err)
	require.True(t, s.gap)
	require.Zero(t, s.last)
	require.Equal(t, "notify.event_gap", s.pending[0].eventType)
}
