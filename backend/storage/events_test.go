package storage

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

type oldEventRecord struct {
	ID            string    `gorm:"primaryKey;size:36"`
	Type          string    `gorm:"size:128;not null;index"`
	Version       int       `gorm:"not null;default:1"`
	Source        string    `gorm:"size:64;not null;index"`
	AggregateType string    `gorm:"size:64;index:idx_event_aggregate"`
	AggregateID   string    `gorm:"size:128;index:idx_event_aggregate"`
	OccurredAt    time.Time `gorm:"not null;index"`
	Severity      string    `gorm:"size:16;not null;index"`
	Visibility    string    `gorm:"size:16;not null;index"`
	ActorJSON     string    `gorm:"type:text"`
	TraceID       string    `gorm:"size:64;index"`
	CorrelationID string    `gorm:"size:64;index"`
	CausationID   string    `gorm:"size:64;index"`
	Summary       string    `gorm:"size:512"`
	DataJSON      string    `gorm:"type:text;not null"`
	CreatedAt     time.Time
}

func (oldEventRecord) TableName() string { return "event_logs" }

func TestAutoMigrateBackfillsSequencesForExistingEventLog(t *testing.T) {
	db, err := Open(DBConfig{
		Driver: DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "old-events.db"),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })

	if err := db.AutoMigrate(&oldEventRecord{}); err != nil {
		t.Fatalf("create old event_logs: %v", err)
	}
	now := time.Now()
	for _, id := range []string{"old-1", "old-2"} {
		if err := db.Create(&oldEventRecord{
			ID: id, Type: "monitor.balance.sampled", Version: 1, Source: "monitor",
			OccurredAt: now, Severity: "info", Visibility: "internal", DataJSON: "{}",
		}).Error; err != nil {
			t.Fatalf("insert old event: %v", err)
		}
		now = now.Add(time.Second)
	}

	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	repo := NewEvents(db)
	records, err := repo.ListRange(0, 0, 10)
	if err != nil {
		t.Fatalf("ListRange: %v", err)
	}
	if len(records) != 2 || records[0].Sequence != 1 || records[1].Sequence != 2 {
		t.Fatalf("records = %#v", records)
	}
	created := &EventRecord{
		ID: "new-3", Type: "monitor.balance.sampled", Version: 1, Source: "monitor",
		OccurredAt: time.Now(), Severity: "info", Visibility: "internal", DataJSON: "{}",
	}
	if err := repo.Append(created); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if created.Sequence != 3 {
		t.Fatalf("new sequence = %d", created.Sequence)
	}
}

func TestDeleteBeforeOnlyRemovesSequencePrefix(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "retention.db")})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	repo := NewEvents(db)
	now := time.Now()
	for i, occurredAt := range []time.Time{
		now.Add(-72 * time.Hour),
		now.Add(-48 * time.Hour),
		now,
		now.Add(-96 * time.Hour), // 晚写入的回溯事件不能在中间留下 Sequence 缺口。
	} {
		record := &EventRecord{
			ID:   time.Unix(int64(i+1), 0).UTC().Format(time.RFC3339Nano),
			Type: "monitor.balance.sampled", Version: 1, Source: "monitor",
			OccurredAt: occurredAt, Severity: "info", Visibility: "internal", DataJSON: "{}",
		}
		if err := repo.Append(record); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	deleted, err := repo.DeleteBefore(now.Add(-24 * time.Hour))
	if err != nil {
		t.Fatalf("DeleteBefore: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("deleted = %d", deleted)
	}
	records, err := repo.ListRange(0, 0, 10)
	if err != nil {
		t.Fatalf("ListRange: %v", err)
	}
	if len(records) != 2 || records[0].Sequence != 3 || records[1].Sequence != 4 {
		t.Fatalf("records = %#v", records)
	}
	high, err := repo.HighWatermark()
	if err != nil || high != 4 {
		t.Fatalf("high watermark = %d, err=%v", high, err)
	}
}

func TestConsumerOffsetIsDurableAndMonotonic(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "offsets.db")})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	repo := NewEvents(db)

	sequence, err := repo.ConsumerOffset("strategy-event-triggers")
	if err != nil || sequence != 0 {
		t.Fatalf("initial offset = %d, err=%v", sequence, err)
	}
	if err := repo.SaveConsumerOffset("strategy-event-triggers", 12); err != nil {
		t.Fatalf("SaveConsumerOffset: %v", err)
	}
	if err := repo.SaveConsumerOffset("strategy-event-triggers", 7); err != nil {
		t.Fatalf("SaveConsumerOffset backwards: %v", err)
	}
	sequence, err = repo.ConsumerOffset("strategy-event-triggers")
	if err != nil || sequence != 12 {
		t.Fatalf("stored offset = %d, err=%v", sequence, err)
	}
}

func TestStrategyTriggerInboxAcknowledgementAndLifecycle(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "trigger-inbox.db")})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	repo := NewEvents(db)
	consumer := "strategy-event-triggers"
	now := time.Now()
	trigger := &StrategyTriggerInbox{
		EventID: "event-1", TriggerType: "channel_health_changed",
		EventType: "health.channel.state_changed", OccurredAt: now,
		DataJSON: "{}", ReadyAt: now, NextAttemptAt: now,
	}
	if err := repo.AcknowledgeStrategyEvent(consumer, 1, trigger, 2*time.Minute); err != nil {
		t.Fatalf("AcknowledgeStrategyEvent: %v", err)
	}
	if err := repo.AcknowledgeStrategyEvent(consumer, 1, trigger, 2*time.Minute); err != nil {
		t.Fatalf("duplicate AcknowledgeStrategyEvent: %v", err)
	}
	sequence, err := repo.ConsumerOffset(consumer)
	if err != nil || sequence != 1 {
		t.Fatalf("offset = %d, err=%v", sequence, err)
	}
	items, err := repo.OpenStrategyTriggers(consumer, now.Add(time.Second), 10)
	if err != nil || len(items) != 1 {
		t.Fatalf("open items = %#v, err=%v", items, err)
	}

	leaseUntil := now.Add(time.Minute)
	claimed, err := repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-1", now.Add(time.Second), leaseUntil)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claimed = %#v, err=%v", claimed, err)
	}
	if err := repo.CompleteStrategyTriggers(consumer, "wrong-lease", []uint{items[0].ID}, now); !errors.Is(err, ErrStrategyTriggerLeaseLost) {
		t.Fatalf("complete with wrong lease error = %v", err)
	}
	if err := repo.RetryStrategyTriggers(consumer, "wrong-lease", []uint{items[0].ID}, now, "failure"); !errors.Is(err, ErrStrategyTriggerLeaseLost) {
		t.Fatalf("retry with wrong lease error = %v", err)
	}
	claimedAgain, err := repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-2", now.Add(2*time.Second), leaseUntil)
	if err != nil || len(claimedAgain) != 0 {
		t.Fatalf("claimed before lease expiry = %#v, err=%v", claimedAgain, err)
	}
	claimedAgain, err = repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-2", leaseUntil.Add(time.Second), leaseUntil.Add(time.Minute))
	if err != nil || len(claimedAgain) != 1 {
		t.Fatalf("claimed after lease expiry = %#v, err=%v", claimedAgain, err)
	}

	retryAt := leaseUntil.Add(2 * time.Minute)
	if err := repo.RetryStrategyTriggers(consumer, "lease-2", []uint{items[0].ID}, retryAt, "temporary failure"); err != nil {
		t.Fatalf("RetryStrategyTriggers: %v", err)
	}
	claimedAgain, err = repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-3", retryAt.Add(-time.Second), retryAt.Add(time.Minute))
	if err != nil || len(claimedAgain) != 0 {
		t.Fatalf("claimed before retry = %#v, err=%v", claimedAgain, err)
	}
	claimedAgain, err = repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-3", retryAt, retryAt.Add(time.Minute))
	if err != nil || len(claimedAgain) != 1 || claimedAgain[0].Attempts != 1 {
		t.Fatalf("claimed retry = %#v, err=%v", claimedAgain, err)
	}
	processedAt := retryAt.Add(time.Second)
	if err := repo.CompleteStrategyTriggers(consumer, "lease-3", []uint{items[0].ID}, processedAt); err != nil {
		t.Fatalf("CompleteStrategyTriggers: %v", err)
	}
	items, err = repo.OpenStrategyTriggers(consumer, processedAt.Add(time.Hour), 10)
	if err != nil || len(items) != 0 {
		t.Fatalf("completed items = %#v, err=%v", items, err)
	}
}

func TestStrategyTriggerInboxCapsContinuousDebounce(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "trigger-debounce.db")})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	repo := NewEvents(db)
	consumer := "strategy-event-triggers"
	now := time.Now()
	for sequence := uint64(1); sequence <= 2; sequence++ {
		trigger := &StrategyTriggerInbox{
			EventID:     time.Unix(int64(sequence), 0).UTC().Format(time.RFC3339Nano),
			TriggerType: "channel_health_changed", EventType: "health.channel.state_changed",
			OccurredAt: now, DataJSON: "{}", ReadyAt: now.Add(10 * time.Minute),
			NextAttemptAt: now.Add(10 * time.Minute),
		}
		if err := repo.AcknowledgeStrategyEvent(consumer, sequence, trigger, 2*time.Minute); err != nil {
			t.Fatalf("AcknowledgeStrategyEvent %d: %v", sequence, err)
		}
	}
	items, err := repo.OpenStrategyTriggers(consumer, now, 10)
	if err != nil || len(items) != 2 {
		t.Fatalf("items = %#v, err=%v", items, err)
	}
	latestAllowed := items[0].CreatedAt.Add(2*time.Minute + time.Second)
	for _, item := range items {
		if item.ReadyAt.After(latestAllowed) {
			t.Fatalf("ready_at %v exceeds max wait %v", item.ReadyAt, latestAllowed)
		}
	}
}

func TestStrategyTriggerInboxPrioritizesReadyWork(t *testing.T) {
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: filepath.Join(t.TempDir(), "trigger-order.db")})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := AutoMigrate(db); err != nil {
		t.Fatalf("AutoMigrate: %v", err)
	}
	sqlDB, _ := db.DB()
	t.Cleanup(func() { _ = sqlDB.Close() })
	repo := NewEvents(db)
	consumer := "strategy-event-triggers"
	now := time.Now()

	first := &StrategyTriggerInbox{
		EventID: "event-1", TriggerType: "channel_health_changed",
		EventType: "health.channel.state_changed", OccurredAt: now,
		DataJSON: "{}", ReadyAt: now, NextAttemptAt: now,
	}
	if err := repo.AcknowledgeStrategyEvent(consumer, 1, first, 2*time.Minute); err != nil {
		t.Fatalf("acknowledge first event: %v", err)
	}
	items, err := repo.OpenStrategyTriggers(consumer, now.Add(time.Second), 1)
	if err != nil || len(items) != 1 {
		t.Fatalf("open first event = %#v, err=%v", items, err)
	}
	leaseUntil := now.Add(time.Minute)
	claimed, err := repo.ClaimStrategyTriggers(consumer, []uint{items[0].ID}, "lease-1", now.Add(time.Second), leaseUntil)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim first event = %#v, err=%v", claimed, err)
	}
	if err := repo.RetryStrategyTriggers(consumer, "lease-1", []uint{items[0].ID}, now.Add(time.Hour), "retry later"); err != nil {
		t.Fatalf("retry first event: %v", err)
	}

	second := &StrategyTriggerInbox{
		EventID: "event-2", TriggerType: "channel_health_changed",
		EventType: "health.channel.state_changed", OccurredAt: now,
		DataJSON: "{}", ReadyAt: now, NextAttemptAt: now,
	}
	if err := repo.AcknowledgeStrategyEvent(consumer, 2, second, 2*time.Minute); err != nil {
		t.Fatalf("acknowledge second event: %v", err)
	}
	items, err = repo.OpenStrategyTriggers(consumer, now.Add(time.Second), 1)
	if err != nil || len(items) != 1 || items[0].EventSequence != 2 {
		t.Fatalf("next event = %#v, err=%v", items, err)
	}
}
