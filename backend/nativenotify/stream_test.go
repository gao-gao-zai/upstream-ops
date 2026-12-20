package nativenotify

import (
	"testing"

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
