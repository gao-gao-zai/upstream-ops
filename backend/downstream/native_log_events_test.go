package downstream

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func newNativeLogTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Path: filepath.Join(t.TempDir(), "inbox.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	require.NoError(t, db.AutoMigrate(&storage.NativeLogInbox{}, &storage.NativeLogFeedState{}))
	return db
}

type nativeLogEventReader struct {
	nativeReaderFixture
	read func(context.Context) (*nativedata.LogEvents, error)
	ack  func(context.Context, string, []int64) error
}

func (*nativeLogEventReader) Capabilities(context.Context) (*nativedata.Capabilities, error) {
	return &nativedata.Capabilities{LogEventsEnabled: true}, nil
}

func (*nativeLogEventReader) CanAckLogEvents() bool { return true }

func (r *nativeLogEventReader) LogEvents(ctx context.Context) (*nativedata.LogEvents, error) {
	return r.read(ctx)
}

func (r *nativeLogEventReader) AckLogEvents(ctx context.Context, source string, ids []int64) error {
	return r.ack(ctx, source, ids)
}

func (s *Service) consumeNativeLogEvents(ctx context.Context, reader nativedata.EventsReader, repo *storage.NativeLogs, page *nativedata.LogEvents, ingest func(context.Context, []HealthLog) error) error {
	return s.consumeNativeLogEventPage(ctx, reader, repo, page, ingest, &nativeLogFeedWindow{})
}

func TestNativeLogEventFailuresAndReplay(t *testing.T) {
	db := newNativeLogTestDB(t)
	repo := storage.NewNativeLogs(db)
	svc := &Service{nativeID: 1}
	ctx := t.Context()
	now := time.Now().Unix()
	page := &nativedata.LogEvents{
		SourceID:     "log-source",
		StartedAt:    now - 60,
		RetainedFrom: now - 60,
		ObservedAt:   now,
	}
	require.NoError(t, repo.Save(ctx, svc.nativeID, page))
	page.Items = []nativedata.LogEvent{{ID: 101, Log: nativedata.Log{ID: 9, Type: 2, CreatedAt: now, RequestID: "request-id"}}}

	var steps []string
	var ingestErr, ackErr error
	ingest := func(_ context.Context, logs []HealthLog) error {
		steps = append(steps, "ingest")
		var saved storage.NativeLogInbox
		require.NoError(t, db.First(&saved).Error)
		require.EqualValues(t, 9, saved.LogID, "the inbox is persisted before health ingest starts")
		require.Len(t, logs, 1)
		require.Equal(t, "request-id", logs[0].RequestID)
		return ingestErr
	}
	reader := &nativeLogEventReader{ack: func(_ context.Context, source string, ids []int64) error {
		steps = append(steps, "ack")
		require.Equal(t, page.SourceID, source)
		require.Equal(t, []int64{101}, ids, "ACK uses the outbox event ID")
		return ackErr
	}}
	wrongSource := *page
	wrongSource.SourceID = "wrong-source"
	require.Error(t, svc.consumeNativeLogEvents(ctx, reader, repo, &wrongSource, ingest))
	require.Empty(t, steps)

	ingestErr = assert.AnError
	require.ErrorIs(t, svc.consumeNativeLogEvents(ctx, reader, repo, page, ingest), ingestErr)
	require.Equal(t, []string{"ingest"}, steps)

	steps = nil
	ingestErr = nil
	ackErr = assert.AnError
	require.ErrorIs(t, svc.consumeNativeLogEvents(ctx, reader, repo, page, ingest), ackErr)
	require.Equal(t, []string{"ingest", "ack"}, steps)
	_, _, handled, err := repo.Read(ctx, svc.nativeID, now-60, now, []int{2})
	require.Error(t, err, "a failed ACK leaves the final page undrained")
	require.True(t, handled)

	steps = nil
	ackErr = nil
	reopened := storage.NewNativeLogs(db)
	restarted := &Service{nativeID: svc.nativeID}
	require.NoError(t, restarted.consumeNativeLogEvents(ctx, reader, reopened, page, ingest))
	require.Equal(t, []string{"ingest", "ack"}, steps)
	logs, complete, handled, err := reopened.Read(ctx, restarted.nativeID, now-60, now, []int{2})
	require.NoError(t, err)
	require.True(t, complete)
	require.True(t, handled)
	require.Equal(t, []nativedata.Log{page.Items[0].Log}, logs, "replaying a persisted page keeps one inbox entry")
}

func TestNativeLogFeedPruneFailureAndCadence(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := newNativeLogTestDB(t)
		repo := storage.NewNativeLogs(db)
		start := time.Now()
		page := nativedata.LogEvents{SourceID: "log-source", StartedAt: start.Unix(), RetainedFrom: start.Unix()}
		expired := storage.NativeLogInbox{SourceID: page.SourceID, LogID: 1, CreatedAt: start.Add(-storage.NativeLogRetention - time.Hour).Unix()}
		require.NoError(t, db.Create(&expired).Error)
		var attempts []time.Time
		require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("fail_first_prune", func(tx *gorm.DB) {
			attempts = append(attempts, time.Now())
			if len(attempts) == 1 {
				_ = tx.AddError(assert.AnError)
			}
		}))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		reads := 0
		reader := &nativeLogEventReader{
			read: func(ctx context.Context) (*nativedata.LogEvents, error) {
				reads++
				page.More = false
				page.Items = nil
				switch reads {
				case 1:
					time.Sleep(nativeLogPruneInterval)
				case 2:
					assert.Len(t, attempts, 1)
					_, complete, handled, err := repo.Read(ctx, 1, start.Unix(), page.ObservedAt, []int{2})
					assert.NoError(t, err, "a failed prune leaves the successful feed readable")
					assert.True(t, complete)
					assert.True(t, handled)
				case 3:
					assert.Len(t, attempts, 1, "successive pages do not trigger repeated cleanup")
					time.Sleep(nativeLogCatchUpPruneInterval)
					page.More = true
					page.Items = []nativedata.LogEvent{{ID: 102, Log: nativedata.Log{ID: 10, Type: 2, CreatedAt: time.Now().Unix()}}}
				case 4:
					assert.Len(t, attempts, 1, "a failed cleanup waits the regular interval even while catching up")
					time.Sleep(nativeLogPruneInterval - nativeLogCatchUpPruneInterval)
				case 5:
					if assert.Len(t, attempts, 2) {
						assert.Equal(t, nativeLogPruneInterval, attempts[1].Sub(attempts[0]))
					}
					var count int64
					assert.NoError(t, db.Model(&storage.NativeLogInbox{}).Where("id = ?", expired.ID).Count(&count).Error)
					assert.Zero(t, count, "the later cleanup retries and removes expired rows")
					expired.ID = 0
					assert.NoError(t, db.Create(&expired).Error)
					time.Sleep(nativeLogCatchUpPruneInterval)
					page.More = true
					page.Items = []nativedata.LogEvent{{ID: 103, Log: nativedata.Log{ID: 11, Type: 2, CreatedAt: time.Now().Unix()}}}
				case 6:
					if assert.Len(t, attempts, 3) {
						assert.Equal(t, nativeLogCatchUpPruneInterval, attempts[2].Sub(attempts[1]))
					}
					cancel()
					return nil, ctx.Err()
				}
				page.ObservedAt = time.Now().Unix()
				return &page, nil
			},
			ack: func(context.Context, string, []int64) error { return nil },
		}
		svc := &Service{native: reader, nativeID: 1}
		stop, err := svc.StartNativeLogEvents(ctx, repo, func(context.Context, []HealthLog) error { return nil })
		require.NoError(t, err)
		<-ctx.Done()
		stop()
		require.Equal(t, 6, reads)
	})
}

func TestNativeLogFeedPrunesAcrossPartialPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := newNativeLogTestDB(t)
		repo := storage.NewNativeLogs(db)
		svc := &Service{nativeID: 1}
		start := time.Now()
		page := nativedata.LogEvents{SourceID: "log-source", StartedAt: start.Unix(), RetainedFrom: start.Unix()}
		expiredAt := start.Add(-storage.NativeLogRetention - time.Hour).Unix()
		expired := make([]storage.NativeLogInbox, nativeLogPruneBatchSize+1)
		for i := range expired {
			expired[i] = storage.NativeLogInbox{SourceID: page.SourceID, LogID: int64(i + 1), CreatedAt: expiredAt}
		}
		require.NoError(t, db.Create(&expired).Error)

		batches := []struct {
			size              int
			wait              time.Duration
			wantExpiredBefore int64
		}{
			{80, nativeLogCatchUpPruneInterval, 129},
			{47, 0, 129},
			{2, 0, 129},
			{127, nativeLogCatchUpPruneInterval, 1},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		nextID := int64(len(expired) + 1)
		reads := 0
		reader := &nativeLogEventReader{
			read: func(ctx context.Context) (*nativedata.LogEvents, error) {
				var remaining int64
				require.NoError(t, db.Model(&storage.NativeLogInbox{}).Where("created_at = ?", expiredAt).Count(&remaining).Error)
				if reads == len(batches) {
					require.Zero(t, remaining, "the one event above the first batch threshold carries over")
					cancel()
					return nil, ctx.Err()
				}
				batch := batches[reads]
				require.Equal(t, batch.wantExpiredBefore, remaining, "expired rows before read %d", reads+1)
				reads++
				time.Sleep(batch.wait)
				page.ObservedAt = time.Now().Unix()
				page.Items = make([]nativedata.LogEvent, batch.size)
				for i := range page.Items {
					page.Items[i] = nativedata.LogEvent{ID: nextID, Log: nativedata.Log{ID: nextID, Type: 2, CreatedAt: page.ObservedAt}}
					nextID++
				}
				return &page, nil
			},
			ack: func(context.Context, string, []int64) error { return nil },
		}
		svc.runNativeLogEvents(ctx, reader, repo, func(context.Context, []HealthLog) error { return nil }, slog.Default())
		require.Equal(t, len(batches), reads)
	})
}

func TestNativeLogFeedReportsStageTimings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := newNativeLogTestDB(t)
		repo := storage.NewNativeLogs(db)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var output bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		start := time.Now()
		const source = "sensitive-source"
		require.NoError(t, db.Create(&storage.NativeLogInbox{SourceID: source, LogID: 1, CreatedAt: start.Add(-storage.NativeLogRetention - time.Hour).Unix()}).Error)
		require.NoError(t, db.Callback().Create().Before("gorm:create").Register("time_inbox_save", func(tx *gorm.DB) {
			if tx.Statement.Schema.Name == "NativeLogInbox" {
				time.Sleep(120 * time.Millisecond)
			}
		}))
		require.NoError(t, db.Callback().Update().Before("gorm:update").Register("time_mark_drained", func(tx *gorm.DB) {
			if fields, ok := tx.Statement.Dest.(map[string]any); ok && fields["drained"] == true {
				time.Sleep(90 * time.Millisecond)
			}
		}))
		require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("time_prune", func(*gorm.DB) {
			time.Sleep(40 * time.Millisecond)
		}))
		reads := 0
		reader := &nativeLogEventReader{
			read: func(ctx context.Context) (*nativedata.LogEvents, error) {
				reads++
				page := &nativedata.LogEvents{SourceID: source, StartedAt: start.Unix(), RetainedFrom: start.Unix(), GapCount: 2}
				switch reads {
				case 1:
					time.Sleep(5 * time.Second)
				case 2, 3:
					require.Empty(t, output.String(), "normal long polling and a fresh partial page do not warn")
					time.Sleep(50 * time.Millisecond)
					page.More = reads == 2
					createdAt := time.Now().Unix()
					if reads == 3 {
						createdAt -= 100
					}
					page.Items = []nativedata.LogEvent{{ID: int64(reads), Log: nativedata.Log{ID: int64(reads), CreatedAt: createdAt, RequestID: "sensitive-request"}}}
				default:
					cancel()
					return nil, ctx.Err()
				}
				page.ObservedAt = time.Now().Unix()
				return page, nil
			},
			ack: func(context.Context, string, []int64) error {
				time.Sleep(300 * time.Millisecond)
				return nil
			},
		}
		svc := &Service{nativeID: 1}
		svc.runNativeLogEvents(ctx, reader, repo, func(context.Context, []HealthLog) error {
			if reads == 3 {
				time.Sleep(1700 * time.Millisecond)
			}
			return nil
		}, logger)
		require.Equal(t, 4, reads)
		require.NotContains(t, output.String(), "sensitive-")
		var report map[string]any
		require.NoError(t, json.Unmarshal(output.Bytes(), &report))
		assert.Equal(t, "WARN", report["level"])
		assert.EqualValues(t, 2, report["received_items"])
		assert.EqualValues(t, 2, report["acked_items"])
		assert.EqualValues(t, 1, report["more_pages"])
		assert.Equal(t, false, report["latest_page_more"])
		assert.EqualValues(t, 100, report["oldest_log_age_at_snapshot_seconds"])
		assert.EqualValues(t, 2, report["source_gap_count"])
		for stage, wantMS := range map[string]float64{
			"read": 50, "empty_poll": 5000, "save": 120, "ingest": 1700, "ack": 300, "mark_drained": 90, "prune": 40,
		} {
			timing, ok := report[stage].(map[string]any)
			require.True(t, ok, "%s timing is missing", stage)
			assert.Equal(t, wantMS, timing["max_ms"], stage)
		}
	})
}

func TestNativeLogFeedUsesConfiguredLogger(t *testing.T) {
	for _, level := range []slog.Level{slog.LevelWarn, slog.LevelError} {
		t.Run(level.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				repo := storage.NewNativeLogs(newNativeLogTestDB(t))
				var output bytes.Buffer
				logger := slog.New(slog.NewJSONHandler(&output, &slog.HandlerOptions{Level: level})).With("component", "worker")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				reads := 0
				reader := &nativeLogEventReader{read: func(ctx context.Context) (*nativedata.LogEvents, error) {
					reads++
					if reads == 1 {
						return nil, assert.AnError
					}
					cancel()
					return nil, ctx.Err()
				}}
				svc := &Service{native: reader, nativeID: 7}
				stop, err := svc.StartNativeLogEventsWithLogger(ctx, repo, func(context.Context, []HealthLog) error { return nil }, logger)
				require.NoError(t, err)
				<-ctx.Done()
				stop()
				require.Equal(t, 2, reads)
				if level == slog.LevelError {
					require.Empty(t, output.String())
					return
				}
				var event map[string]any
				require.NoError(t, json.Unmarshal(output.Bytes(), &event))
				require.Equal(t, "worker", event["component"])
				require.Equal(t, "WARN", event["level"])
				require.EqualValues(t, 7, event["downstream_id"])
				require.Equal(t, "native log feed timing", event["msg"])
			})
		})
	}
}

func TestNativeLogFeedWarningRateAndSanitization(t *testing.T) {
	var output bytes.Buffer
	start := time.Now()
	observer := nativeLogFeedObserver{
		logger: slog.New(slog.NewJSONHandler(&output, nil)), window: nativeLogFeedWindow{startedAt: start},
	}
	ctx := t.Context()
	err := fmt.Errorf("sensitive error detail: %w", context.DeadlineExceeded)
	observer.window.record(nativeLogAck, time.Second, err)
	observer.report(ctx, start.Add(time.Second))
	initial := output.String()
	require.NotEmpty(t, initial)
	for i := 2; i <= 30; i++ {
		observer.window.record(nativeLogAck, time.Second, err)
		observer.report(ctx, start.Add(time.Duration(i)*time.Second))
	}
	require.Equal(t, initial, output.String())
	observer.window.record(nativeLogAck, time.Second, err)
	observer.report(ctx, start.Add(31*time.Second))
	require.NotContains(t, output.String(), "sensitive error detail")
	require.Contains(t, output.String()[len(initial):], `"ack":{"calls":30,"failures":30,"timeouts":30,"total_ms":30000,"max_ms":1000}`)
}
