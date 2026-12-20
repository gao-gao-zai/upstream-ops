package nativenotify

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReplayHealthRecoversWithoutInventingAcknowledgement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bus := &retentionBus{fakeBus: newFakeBus()}
		bus.failEarliest.Store(true)
		bus.offsets[Consumer] = 0
		bus.publishFiltered(1)
		client := &fakePusher{}
		f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
		require.NoError(t, err)
		f.start(context.Background())
		defer f.Close()
		synctest.Wait()
		first := f.Status()
		require.True(t, first.Enabled)
		require.False(t, first.Healthy)
		require.False(t, first.LastErrorAt.IsZero())
		require.Zero(t, first.LastErrorStatus)
		require.Zero(t, bus.reads.Load())

		time.Sleep(time.Second)
		synctest.Wait()
		second := f.Status()
		require.Equal(t, time.Second, second.LastErrorAt.Sub(first.LastErrorAt))
		bus.failEarliest.Store(false)
		time.Sleep(time.Second)
		synctest.Wait()
		require.False(t, f.Status().Healthy, "second retry waits two seconds")
		require.Zero(t, bus.reads.Load())

		time.Sleep(time.Second)
		synctest.Wait()
		recovered := f.Status()
		require.True(t, recovered.Healthy)
		require.Equal(t, second.LastErrorAt, recovered.LastErrorAt)
		require.True(t, recovered.LastAckAt.IsZero())
		require.EqualValues(t, 1, bus.reads.Load())
		require.Zero(t, client.calls())
	})
}

func TestEmptyReplayResetsStorageBackoffBeforeNextOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bus := &retentionBus{fakeBus: newFakeBus()}
		bus.offsets[Consumer] = 0
		bus.failEarliest.Store(true)
		client := &fakePusher{}
		f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
		require.NoError(t, err)
		f.start(context.Background())
		defer f.Close()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		bus.failEarliest.Store(false)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.True(t, f.Status().Healthy)
		require.EqualValues(t, 1, bus.reads.Load())
		require.Zero(t, client.calls())

		bus.failEarliest.Store(true)
		bus.publishFiltered(1)
		synctest.Wait()
		require.False(t, f.Status().Healthy)
		bus.failEarliest.Store(false)
		time.Sleep(time.Second)
		synctest.Wait()
		require.True(t, f.Status().Healthy, "a fresh storage outage starts at the minimum delay")
		require.EqualValues(t, 2, bus.reads.Load())
		require.Zero(t, client.calls())
	})
}

func TestReplayRecoveryDoesNotClearPendingDeliveryFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bus := &retentionBus{fakeBus: newFakeBus()}
		bus.offsets[Consumer] = 0
		bus.publishForwardable(1)
		client := &fakePusher{}
		f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
		require.NoError(t, err)
		f.flushDelay = 0
		var beforeAck BridgeStatus
		client.respond = func(decodedBatch) int {
			if client.calls() <= 2 {
				return 503
			}
			beforeAck = f.Status()
			return 204
		}
		f.start(context.Background())
		defer f.Close()
		synctest.Wait()
		require.Equal(t, 503, f.Status().LastErrorStatus)
		bus.failEarliest.Store(true)
		time.Sleep(time.Second)
		synctest.Wait()
		require.False(t, f.Status().Healthy)
		require.Equal(t, 1, f.Status().PendingCount)
		require.Equal(t, 1, client.calls())
		require.Zero(t, bus.offset())

		bus.failEarliest.Store(false)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, 2, client.calls(), "storage starts at one second despite the previous 503")
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, 2, client.calls(), "the second 503 still waits two seconds")
		time.Sleep(time.Second)
		synctest.Wait()
		require.Equal(t, 3, client.calls())
		require.False(t, beforeAck.Healthy)
		require.Equal(t, 503, beforeAck.LastErrorStatus)
		require.True(t, beforeAck.LastAckAt.IsZero())
		acked := f.Status()
		require.True(t, acked.Healthy)
		require.False(t, acked.LastAckAt.IsZero())
		require.Zero(t, acked.LastErrorStatus)
		require.Zero(t, acked.PendingCount)
		require.EqualValues(t, 1, bus.offset())
	})
}
