package nativenotify

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

type pendingEvent struct {
	sequence  uint64
	occurred  time.Time
	readAt    time.Time
	eventType string
	raw       json.RawMessage
	undo      filterChange
}

// stream tracks three positions: saved <= last <= cursor. The durable store
// only knows saved. Events through last are acknowledged, explicitly skipped,
// or filtered. Events through cursor have been read and projected.
type stream struct {
	source   string
	last     uint64
	cursor   uint64
	saved    uint64
	lastSave time.Time

	pending []pendingEvent
	// batch is the size of the batch already sent once; retries resend the
	// same events in the same order. Split through the original last sequence
	// even if a rejected recovery forces the tail to be projected again.
	batch        int
	splitThrough uint64
	// gap: pending holds only the synthetic gap event.
	gap bool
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

// fill must settle the retention boundary before allowing replay or delivery.
// A failed boundary lookup follows the same backoff as a failed log read.
func (f *Forwarder) fill(s *stream) (bool, error) {
	if err := f.checkExpired(s); err != nil {
		return false, err
	}
	more := false
	if !s.gap && len(s.pending) < maxPending {
		var err error
		if more, err = f.read(s); err != nil {
			return false, err
		}
	}
	if !s.gap && len(s.pending) > 0 && !s.pending[0].occurred.IsZero() && time.Since(s.pending[0].occurred) > f.backlogLimit {
		return false, f.foldGap(s, "backlog", s.cursor)
	}
	return more, nil
}

// read projects the next events of the log. It reports whether the log may
// hold more events right away.
func (f *Forwarder) read(s *stream) (bool, error) {
	events, err := f.events.Replay(s.cursor, 0, replayLimit)
	if err != nil {
		return false, err
	}
	// Retention can run between checkExpired and Replay. A jump in the
	// raw log warrants a recheck, not a gap by itself: explicit sequence
	// numbers may be sparse. Never infer expiry from filtered notifications.
	if len(events) > 0 && events[0].Sequence > s.cursor+1 {
		if err := f.checkExpired(s); err != nil || s.gap {
			return false, err
		}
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
			s.pending = append(s.pending, pendingEvent{
				sequence: event.Sequence, occurred: event.OccurredAt, readAt: time.Now(),
				eventType: event.Type, raw: raw, undo: f.project.undo,
			})
		}
		s.cursor = event.Sequence
	}
	if len(s.pending) == 0 {
		s.last = s.cursor
	}
	f.recordPending(len(s.pending))
	return len(events) == replayLimit, nil
}

// checkExpired folds the log into a gap when unread events were already
// removed by retention.
func (f *Forwarder) checkExpired(s *stream) error {
	if s.gap {
		return nil
	}
	earliest, err := f.events.EarliestSequence()
	if err != nil {
		return fmt.Errorf("read earliest event sequence: %w", err)
	}
	if earliest == 0 {
		// The allocator commits with the event rows and survives retention.
		// Confirm the log is still empty AFTER sampling it: an append between
		// the first read and the watermark must be replayed normally.
		through, err := f.offsets.HighWatermark()
		if err != nil {
			return fmt.Errorf("read empty log high watermark: %w", err)
		}
		if through <= s.cursor {
			return nil
		}
		earliest, err = f.events.EarliestSequence()
		if err != nil {
			return fmt.Errorf("confirm empty event log: %w", err)
		}
		if earliest == 0 || earliest > through {
			// No records through this watermark survive. Any later appends
			// belong to the next replay, even if already visible here.
			f.replaceWithGap(s, "expired", through)
			return nil
		}
	}
	if earliest > s.cursor+1 {
		return f.foldGap(s, "expired", earliest-1)
	}
	return nil
}

// foldGap drops everything after last up to the high watermark and replaces
// it with one synthetic event. Its id is derived from the range, so a resent
// gap is a duplicate for the host; a gap folded again after a restart covers
// a longer range under a new id, and the host ignores the part it already
// announced. The success filter forgets what the dropped events taught it.
func (f *Forwarder) foldGap(s *stream, reason string, knownThrough uint64) error {
	through, err := f.offsets.HighWatermark()
	if err != nil {
		return fmt.Errorf("read %s gap high watermark: %w", reason, err)
	}
	// Explicitly sequenced records can be ahead of the allocator. Cover
	// at least the known expired prefix or the backlog we have read.
	f.replaceWithGap(s, reason, max(through, knownThrough))
	return nil
}

func (f *Forwarder) replaceWithGap(s *stream, reason string, through uint64) {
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
	s.batch, s.splitThrough, s.gap = 0, 0, true
}

// skipRecovery settles only the rejected success. It may have suppressed
// later successes that were already read. Undo speculative changes in reverse
// order and replay strictly after the rejection, keeping the accepted prefix.
func (f *Forwarder) skipRecovery(s *stream) {
	for i := len(s.pending) - 1; i >= 0; i-- {
		undo := s.pending[i].undo
		if undo.recovered != "" {
			delete(f.project.successes, undo.recovered)
		}
		for _, key := range undo.reopened {
			f.project.successes[key] = true
		}
	}
	s.last = s.pending[0].sequence
	s.cursor = s.last
	s.pending = nil
	s.batch = 0
}

// advance settles a contiguous prefix. Filtered events before the next pending
// event are safe to checkpoint, but the read cursor can be ahead of that point.
func (s *stream) advance(count int) {
	s.pending = s.pending[count:]
	s.batch -= count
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
