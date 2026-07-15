package storage

import (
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
