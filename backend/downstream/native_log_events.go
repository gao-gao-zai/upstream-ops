package downstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	nativeLogPruneInterval        = time.Second
	nativeLogCatchUpPruneInterval = 100 * time.Millisecond
	nativeLogPruneTimeout         = time.Second
	nativeLogPruneBatchSize       = 128 // One storage.NativeLogs.Prune batch.
)

func nativeHealthLog(row nativedata.Log) HealthLog {
	return HealthLog{ID: row.ID, Type: row.Type, UserID: fmt.Sprint(row.UserID), CreatedAt: time.Unix(row.CreatedAt, 0), ChannelID: row.ChannelID, GroupName: row.Group, ModelName: row.ModelName, RequestID: row.RequestID, StatusCode: row.StatusCode, PromptTokens: row.PromptTokens, CompletionTokens: row.CompletionTokens, CacheTokens: row.CacheTokens, FirstTokenMS: row.FirstTokenMS, TotalLatencyMS: row.TotalLatencyMS, ErrorClass: row.ErrorClass, HealthOutcome: row.HealthOutcome, GenerationMS: row.GenerationMS, TextMetrics: row.TextMetrics}
}

// StartNativeLogEvents starts the log feed before the scheduled readers.
func (s *Service) StartNativeLogEvents(ctx context.Context, repo *storage.NativeLogs, ingest func(context.Context, []HealthLog) error) (func(), error) {
	return s.StartNativeLogEventsWithLogger(ctx, repo, ingest, slog.Default())
}

// StartNativeLogEventsWithLogger uses the caller's logging policy without
// changing the process-wide default used by other packages.
func (s *Service) StartNativeLogEventsWithLogger(ctx context.Context, repo *storage.NativeLogs, ingest func(context.Context, []HealthLog) error, logger *slog.Logger) (func(), error) {
	if logger == nil {
		logger = slog.Default()
	}
	if s.native == nil {
		return func() {}, nil
	}
	caps, err := s.native.Capabilities(ctx)
	if err != nil {
		return nil, err
	}
	if !caps.LogEventsEnabled {
		return func() {}, nil
	}
	reader, ok := s.native.(nativedata.EventsReader)
	if !ok || !reader.CanAckLogEvents() || repo == nil || ingest == nil {
		return nil, errors.New("native event protocol unavailable")
	}
	s.nativeLogsRepo = repo
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runNativeLogEvents(ctx, reader, repo, ingest, logger)
	}()
	return func() { cancel(); <-done }, nil
}

func (s *Service) runNativeLogEvents(ctx context.Context, reader nativedata.EventsReader, repo *storage.NativeLogs, ingest func(context.Context, []HealthLog) error, logger *slog.Logger) {
	lastPrune := time.Now()
	observer := nativeLogFeedObserver{logger: logger, downstreamID: s.nativeID, window: nativeLogFeedWindow{startedAt: lastPrune}}
	window := &observer.window
	pruneFailed := false
	eventsPendingPrune := 0
	for ctx.Err() == nil {
		started := time.Now()
		page, err := reader.LogEvents(ctx)
		elapsed := time.Since(started)
		stage := nativeLogRead
		if err == nil && len(page.Items) == 0 && !page.More {
			stage = nativeLogEmptyPoll
		}
		window.record(stage, elapsed, err)
		if err == nil {
			window.receive(page)
			err = s.consumeNativeLogEventPage(ctx, reader, repo, page, ingest, window)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			started = time.Now()
			repo.Block(ctx, s.nativeID)
			window.record(nativeLogBlock, time.Since(started), nil)
			started = time.Now()
			retry := time.After(2 * time.Second)
			observer.report(ctx, started)
			select {
			case <-ctx.Done():
				return
			case <-retry:
				window.record(nativeLogRetryWait, time.Since(started), nil)
				continue
			}
		}

		// Keep cleanup between successful pages so SQLite writes stay serialized
		// and an expired batch awaiting replay keeps its persisted inbox evidence.
		eventsPendingPrune += len(page.Items)
		interval := nativeLogPruneInterval
		if !pruneFailed && (page.More || eventsPendingPrune >= nativeLogPruneBatchSize) {
			interval = nativeLogCatchUpPruneInterval
		}
		if time.Since(lastPrune) >= interval {
			started = time.Now()
			pruneCtx, cancel := context.WithTimeout(ctx, nativeLogPruneTimeout)
			pruneErr := repo.Prune(pruneCtx)
			cancel()
			lastPrune = time.Now()
			window.record(nativeLogPrune, lastPrune.Sub(started), pruneErr)
			pruneFailed = pruneErr != nil
			if !pruneFailed {
				eventsPendingPrune = max(eventsPendingPrune-nativeLogPruneBatchSize, 0)
			}
		}
		observer.report(ctx, time.Now())
	}
}

func (s *Service) consumeNativeLogEventPage(ctx context.Context, reader nativedata.EventsReader, repo *storage.NativeLogs, page *nativedata.LogEvents, ingest func(context.Context, []HealthLog) error, window *nativeLogFeedWindow) error {
	started := time.Now()
	err := repo.Save(ctx, s.nativeID, page)
	window.record(nativeLogSave, time.Since(started), err)
	if err != nil {
		return err
	}
	if len(page.Items) == 0 {
		return nil
	}
	started = time.Now()
	logs := make([]HealthLog, 0, len(page.Items))
	ids := make([]int64, 0, len(page.Items))
	for _, item := range page.Items {
		logs = append(logs, nativeHealthLog(item.Log))
		ids = append(ids, item.ID)
	}
	err = ingest(ctx, logs)
	window.record(nativeLogIngest, time.Since(started), err)
	if err != nil {
		return err
	}
	started = time.Now()
	err = reader.AckLogEvents(ctx, page.SourceID, ids)
	window.record(nativeLogAck, time.Since(started), err)
	if err != nil {
		return err
	}
	window.ackedItems += len(ids)
	// A final nonempty batch is complete at the host's read snapshot too. Do
	// not require an idle stream: sustained traffic might never yield an empty page.
	if !page.More {
		started = time.Now()
		err = repo.MarkDrained(ctx, s.nativeID, page.SourceID)
		window.record(nativeLogMarkDrained, time.Since(started), err)
	}
	return err
}
