package nativenotify

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// Place an append precisely between the forwarder's storage reads.
type emptyLogBus struct {
	*fakeBus
	checks      int
	appendAfter string
	failConfirm bool
}

func (b *emptyLogBus) HighWatermark() (uint64, error) {
	through, err := b.fakeBus.HighWatermark()
	if b.appendAfter == "watermark" {
		b.publishForwardable(1)
	}
	return through, err
}

func (b *emptyLogBus) EarliestSequence() (uint64, error) {
	b.checks++
	if b.failConfirm && b.checks == 2 {
		return 0, errors.New("confirmation unavailable")
	}
	earliest, err := b.fakeBus.EarliestSequence()
	if (b.checks == 1 && b.appendAfter == "first read") || (b.checks == 2 && b.appendAfter == "confirmation") {
		b.publishForwardable(1)
	}
	return earliest, err
}

func TestEmptyLogGapNeedsCommittedUnreadHistory(t *testing.T) {
	for _, tc := range []struct {
		name        string
		saved, high uint64
		appendAfter string
		wantGap     bool
	}{
		{"empty startup", 0, 0, "", false},
		{"caught up before pruning", 9, 9, "", false},
		{"first append before watermark", 0, 0, "first read", false},
		{"append after caught-up pruning", 9, 9, "first read", false},
		{"pruned unread history", 5, 9, "", true},
		{"append after empty confirmation", 5, 9, "confirmation", true},
		{"append between watermark and confirmation", 5, 9, "watermark", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bus := &emptyLogBus{fakeBus: newFakeBus(), appendAfter: tc.appendAfter}
			bus.publishForwardable(int(tc.high))
			bus.earliest = tc.high + 1
			bus.offsets[Consumer] = tc.saved
			client := &fakePusher{}
			f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: client})
			require.NoError(t, err)
			s, err := f.load()
			require.NoError(t, err)
			_, err = f.fill(s)
			require.NoError(t, err)
			require.Equal(t, tc.wantGap, s.gap)
			require.Equal(t, tc.saved, s.last)
			if tc.wantGap {
				require.Equal(t, pushAccepted, f.push(t.Context(), s))
				f.saveOffset(s, true)
				require.Equal(t, tc.high, bus.offset())
				gap := client.batches(t)[0].Events[0]
				require.Equal(t, gapID(tc.saved+1, tc.high), gap.ID)
				require.Equal(t, "expired", gap.Data.Reason)
				_, err = f.fill(s)
				require.NoError(t, err)
			}
			if tc.appendAfter == "" {
				require.Empty(t, s.pending)
				return
			}
			require.Len(t, s.pending, 1)
			require.Equal(t, "downstream.connection.failed", s.pending[0].eventType)
			require.Equal(t, tc.high+1, s.pending[0].sequence)
		})
	}
}

func TestEmptyLogConfirmationErrorDoesNotAdvance(t *testing.T) {
	bus := &emptyLogBus{fakeBus: newFakeBus(), failConfirm: true}
	bus.publishForwardable(3)
	bus.earliest = 4
	bus.offsets[Consumer] = 1
	f, err := newForwarder(Options{Events: bus, Offsets: bus, States: fakeSource{}, Client: &fakePusher{}})
	require.NoError(t, err)
	s, err := f.load()
	require.NoError(t, err)
	_, err = f.fill(s)
	require.ErrorContains(t, err, "confirmation unavailable")
	require.Empty(t, s.pending)
	require.EqualValues(t, 1, s.cursor)
	require.EqualValues(t, 1, s.last)
	_, err = f.fill(s)
	require.NoError(t, err)
	require.True(t, s.gap)
	require.EqualValues(t, 3, s.cursor)
}
