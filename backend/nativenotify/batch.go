package nativenotify

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"time"
)

// due reports whether the batch is sent now: a full batch at once, a partial
// one a moment after its first event, so a burst shares one request.
func (f *Forwarder) due(s *stream) bool {
	if len(s.pending) == 0 {
		return false
	}
	return s.batch > 0 || s.pending[0].sequence <= s.splitThrough || s.gap || len(s.pending) >= maxBatchEvents || f.batchCount(s) < len(s.pending) ||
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

// A split retries immediately without settling anything. A single rejected
// event advances the checkpoint but must not look like a host acknowledgement.
type pushResult uint8

const (
	pushRetry pushResult = iota
	pushSplit
	pushSkipped
	pushAccepted
)

func (f *Forwarder) nextBatch(s *stream) []pendingEvent {
	if s.batch == 0 {
		if s.pending[0].sequence <= s.splitThrough {
			s.batch = 1
		} else {
			s.batch = f.batchCount(s)
		}
	}
	// Replay may append events between attempts. Keep the original prefix fixed.
	return s.pending[:s.batch]
}

func (f *Forwarder) push(ctx context.Context, s *stream) pushResult {
	events := f.nextBatch(s)
	count := len(events)
	status, err := f.client.PushNotifyEvents(ctx, encodeBatch(s.source, events))
	switch {
	case err != nil:
		if ctx.Err() == nil {
			f.log.Warn("native notify push unavailable", "sequence", s.pending[0].sequence, "events", count)
			f.recordError(len(s.pending), 0)
		}
		return pushRetry
	case status >= 200 && status < 300:
		s.advance(count)
		f.recordAck(len(s.pending))
		return pushAccepted
	case status == http.StatusBadRequest || status == http.StatusForbidden:
		if count > 1 {
			// Find the rejected event by sending them one at a time.
			s.splitThrough = events[count-1].sequence
			s.batch = 0
			return pushSplit
		}
		f.log.Warn("native notify event rejected; skipped", "type", s.pending[0].eventType, "sequence", s.pending[0].sequence, "status", status)
		if len(events[0].undo.recovered) > 0 {
			f.skipRecovery(s)
			f.rearmChannelRecovery(events[0])
		} else {
			s.advance(1)
		}
		f.recordPending(len(s.pending))
		return pushSkipped
	default:
		// 401/404 mean a capability or generation mismatch, 503 a paused host:
		// never skip; the backlog rule folds a long outage into a gap.
		f.log.Warn("native notify push rejected; retrying", "sequence", s.pending[0].sequence, "events", count, "status", status)
		f.recordError(len(s.pending), status)
		return pushRetry
	}
}

// Only decode on a permanent rejection. A monitor success may have changed
// just one condition, so don't rearm the other one at the producer.
func (f *Forwarder) rearmChannelRecovery(pending pendingEvent) {
	if f.onChannelRecoveryRejected == nil {
		return
	}
	var event wireEvent
	if json.Unmarshal(pending.raw, &event) != nil || event.Data.UpstreamChannelID == 0 {
		return
	}
	channel := strconv.FormatInt(event.Data.UpstreamChannelID, 10)
	login := slices.Contains(pending.undo.recovered, "login:"+channel)
	job := event.Data.Job
	if !slices.Contains(pending.undo.recovered, "monitor:"+channel+":"+job) {
		job = ""
	}
	if login || job != "" {
		f.onChannelRecoveryRejected(uint(event.Data.UpstreamChannelID), event.ID, job, login)
	}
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
