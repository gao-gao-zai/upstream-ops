package eventbus

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
)

func testBus(t *testing.T) *Bus {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "events.db"),
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("sql db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return New(storage.NewEvents(db), slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestConcurrentPublishDeliversInSequenceOrder(t *testing.T) {
	bus := testBus(t)
	stream, cancel := bus.Stream(128)
	defer cancel()

	const count = 50
	var group sync.WaitGroup
	for i := 0; i < count; i++ {
		group.Add(1)
		go func(value int) {
			defer group.Done()
			if err := bus.Publish(context.Background(), Event{
				Type: "monitor.balance.sampled", Source: "monitor",
				Data: map[string]any{"value": value},
			}); err != nil {
				t.Errorf("publish: %v", err)
			}
		}(i)
	}
	group.Wait()

	var previous uint64
	for i := 0; i < count; i++ {
		select {
		case event := <-stream:
			if event.Sequence <= previous {
				t.Fatalf("sequence %d after %d", event.Sequence, previous)
			}
			previous = event.Sequence
		case <-time.After(3 * time.Second):
			t.Fatalf("received %d/%d events", i, count)
		}
	}
}

func TestReliableStreamSignalsOverflowAndReplayUsesSequence(t *testing.T) {
	bus := testBus(t)
	live, overflow, watermark, cancel, err := bus.ReliableStream(1)
	if err != nil {
		t.Fatalf("ReliableStream: %v", err)
	}
	defer cancel()
	_ = live // 故意不消费，制造慢消费者。
	if watermark != 0 {
		t.Fatalf("watermark = %d", watermark)
	}

	for i := 0; i < 20; i++ {
		if err := bus.Publish(context.Background(), Event{
			Type: "monitor.balance.sampled", Source: "monitor",
		}); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	select {
	case <-overflow:
	case <-time.After(2 * time.Second):
		t.Fatal("reliable stream did not signal overflow")
	}

	replayed, err := bus.Replay(5, 10, 100)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(replayed) != 5 || replayed[0].Sequence != 6 || replayed[4].Sequence != 10 {
		t.Fatalf("replayed = %#v", replayed)
	}
}

func TestPublishPersistsMetadataAndStreams(t *testing.T) {
	bus := testBus(t)
	stream, cancel := bus.Stream(1)
	defer cancel()

	ctx := WithMetadata(context.Background(), &Actor{Type: "user", ID: "admin"}, "trace-1", "correlation-1", "")
	if err := bus.Publish(ctx, Event{
		Type:          "channel.created",
		Source:        "channel",
		AggregateType: "channel",
		AggregateID:   "7",
		Summary:       "created",
		Data:          map[string]any{"name": "primary"},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case event := <-stream:
		if event.TraceID != "trace-1" || event.CorrelationID != "correlation-1" {
			t.Fatalf("metadata = %#v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not receive event")
	}

	events, total, err := bus.List(storage.EventFilter{Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if total != 1 || len(events) != 1 {
		t.Fatalf("events=%d total=%d", len(events), total)
	}
	if events[0].Actor == nil || events[0].Actor.ID != "admin" {
		t.Fatalf("actor = %#v", events[0].Actor)
	}
	if events[0].Data["name"] != "primary" {
		t.Fatalf("data = %#v", events[0].Data)
	}
}

func TestListFiltersEvents(t *testing.T) {
	bus := testBus(t)
	for _, event := range []Event{
		{Type: "monitor.balance.changed", Source: "monitor", Severity: SeverityInfo},
		{Type: "strategy.execution.failed", Source: "strategy", Severity: SeverityError},
	} {
		if err := bus.Publish(context.Background(), event); err != nil {
			t.Fatalf("publish: %v", err)
		}
	}
	events, total, err := bus.List(storage.EventFilter{Source: "strategy", Severity: "error", Page: 1, PageSize: 10})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if total != 1 || len(events) != 1 || events[0].Type != "strategy.execution.failed" {
		t.Fatalf("events=%#v total=%d", events, total)
	}
}

func TestCommitBatchDeadlineBehindPublisher(t *testing.T) {
	bus := testBus(t)
	bus.publishGate <- struct{}{}
	defer func() { <-bus.publishGate }()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- bus.CommitBatch(ctx, func(*Batch) error {
			t.Error("expired batch reached the database")
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != context.DeadlineExceeded {
			t.Fatalf("expected deadline, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("batch waited for a blocked publisher")
	}
}
