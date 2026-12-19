package downstream

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

const (
	nativeLogReportInterval = 30 * time.Second
	nativeLogSlowRead       = 6 * time.Second // The source can long poll for five seconds.
	nativeLogSlowStage      = time.Second
	nativeLogOldestWarnAge  = 30 // Seconds, at the source's read snapshot.
)

type nativeLogFeedStage uint8

const (
	nativeLogRead nativeLogFeedStage = iota
	nativeLogEmptyPoll
	nativeLogSave
	nativeLogIngest
	nativeLogAck
	nativeLogMarkDrained
	nativeLogPrune
	nativeLogBlock
	nativeLogRetryWait
	nativeLogStageCount
)

var nativeLogStageNames = [nativeLogStageCount]string{
	"read", "empty_poll", "save", "ingest", "ack", "mark_drained", "prune", "block", "retry_wait",
}

type nativeLogStageTiming struct {
	calls, failures, timeouts int
	total, peak               time.Duration
}

// Owned by the feed goroutine. The hot path only updates counters and timings.
type nativeLogFeedWindow struct {
	startedAt                           time.Time
	stages                              [nativeLogStageCount]nativeLogStageTiming
	pages, items, ackedItems, morePages int
	latestMore, anomalous               bool
	oldestLogAgeSeconds, gapCount       int64
}

func (w *nativeLogFeedWindow) record(stage nativeLogFeedStage, elapsed time.Duration, err error) {
	timing := &w.stages[stage]
	timing.calls++
	timing.total += elapsed
	timing.peak = max(timing.peak, elapsed)
	if err != nil {
		timing.failures++
		if errors.Is(err, context.DeadlineExceeded) {
			timing.timeouts++
		}
		w.anomalous = true
	}
	switch stage {
	case nativeLogRead, nativeLogEmptyPoll:
		w.anomalous = w.anomalous || elapsed >= nativeLogSlowRead
	case nativeLogRetryWait:
		// A fixed pause after a failed page is expected.
	default:
		w.anomalous = w.anomalous || elapsed >= nativeLogSlowStage
	}
}

func (w *nativeLogFeedWindow) receive(page *nativedata.LogEvents) {
	w.pages++
	w.items += len(page.Items)
	w.latestMore = page.More
	w.gapCount = page.GapCount
	if page.More {
		w.morePages++
	}
	for _, item := range page.Items {
		if item.Log.CreatedAt > 0 {
			// Both timestamps come from the source. Worker clock skew cannot
			// turn an idle feed into a stale one.
			w.oldestLogAgeSeconds = max(w.oldestLogAgeSeconds, page.ObservedAt-item.Log.CreatedAt)
		}
	}
	w.anomalous = w.anomalous || w.oldestLogAgeSeconds >= nativeLogOldestWarnAge
}

type nativeLogFeedObserver struct {
	logger       *slog.Logger
	downstreamID uint
	lastWarning  time.Time
	window       nativeLogFeedWindow
}

func (o *nativeLogFeedObserver) report(ctx context.Context, now time.Time) {
	level := slog.LevelDebug
	w := &o.window
	switch {
	case ctx.Err() != nil:
		return
	case w.anomalous:
		if !o.lastWarning.IsZero() && now.Sub(o.lastWarning) < nativeLogReportInterval {
			return
		}
		o.lastWarning = now
		level = slog.LevelWarn
	case now.Sub(w.startedAt) < nativeLogReportInterval:
		return
	case w.items > 0:
		level = slog.LevelInfo
	}
	if o.logger.Enabled(ctx, level) {
		attrs := []slog.Attr{
			slog.Uint64("downstream_id", uint64(o.downstreamID)),
			slog.Int64("window_ms", now.Sub(w.startedAt).Milliseconds()),
			slog.Int("received_pages", w.pages),
			slog.Int("received_items", w.items),
			slog.Int("acked_items", w.ackedItems),
			slog.Int("more_pages", w.morePages),
			slog.Int64("oldest_log_age_at_snapshot_seconds", w.oldestLogAgeSeconds),
		}
		if w.pages > 0 {
			attrs = append(attrs, slog.Bool("latest_page_more", w.latestMore), slog.Int64("source_gap_count", w.gapCount))
		}
		for stage, timing := range w.stages {
			if timing.calls == 0 {
				continue
			}
			attrs = append(attrs, slog.GroupAttrs(nativeLogStageNames[stage],
				slog.Int("calls", timing.calls), slog.Int("failures", timing.failures), slog.Int("timeouts", timing.timeouts),
				slog.Int64("total_ms", timing.total.Milliseconds()), slog.Int64("max_ms", timing.peak.Milliseconds()),
			))
		}
		o.logger.LogAttrs(ctx, level, "native log feed timing", attrs...)
	}
	*w = nativeLogFeedWindow{startedAt: now}
}
