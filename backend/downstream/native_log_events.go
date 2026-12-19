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
		s.runNativeLogEvents(ctx, reader, repo, ingest)
	}()
	return func() { cancel(); <-done }, nil
}

func (s *Service) runNativeLogEvents(ctx context.Context, reader nativedata.EventsReader, repo *storage.NativeLogs, ingest func(context.Context, []HealthLog) error) {
	lastPrune := time.Now()
	pruneFailed := false
	eventsPendingPrune := 0
	for ctx.Err() == nil {
		page, err := reader.LogEvents(ctx)
		if err == nil {
			err = s.consumeNativeLogEvents(ctx, reader, repo, page, ingest)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			repo.Block(ctx, s.nativeID)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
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
		if time.Since(lastPrune) < interval {
			continue
		}
		pruneCtx, cancel := context.WithTimeout(ctx, nativeLogPruneTimeout)
		pruneErr := repo.Prune(pruneCtx)
		cancel()
		lastPrune = time.Now()
		pruneFailed = pruneErr != nil
		if !pruneFailed {
			eventsPendingPrune = max(eventsPendingPrune-nativeLogPruneBatchSize, 0)
		} else if ctx.Err() == nil {
			slog.WarnContext(ctx, "native log inbox cleanup failed", "downstream_id", s.nativeID, "error_type", fmt.Sprintf("%T", pruneErr), "timeout", errors.Is(pruneErr, context.DeadlineExceeded))
		}
	}
}

func (s *Service) consumeNativeLogEvents(ctx context.Context, reader nativedata.EventsReader, repo *storage.NativeLogs, page *nativedata.LogEvents, ingest func(context.Context, []HealthLog) error) error {
	if err := repo.Save(ctx, s.nativeID, page); err != nil {
		return err
	}
	if len(page.Items) == 0 {
		return nil
	}
	logs := make([]HealthLog, 0, len(page.Items))
	ids := make([]int64, 0, len(page.Items))
	for _, item := range page.Items {
		logs = append(logs, nativeHealthLog(item.Log))
		ids = append(ids, item.ID)
	}
	if err := ingest(ctx, logs); err != nil {
		return err
	}
	if err := reader.AckLogEvents(ctx, page.SourceID, ids); err != nil {
		return err
	}
	// A final nonempty batch is complete at the host's read snapshot too. Do
	// not require an idle stream: sustained traffic might never yield an empty page.
	if !page.More {
		return repo.MarkDrained(ctx, s.nativeID, page.SourceID)
	}
	return nil
}
