package storage

import (
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// EventRecord 是事件广播系统的持久化记录。
//
// DataJSON 和 ActorJSON 由 eventbus 负责序列化，storage 层只负责查询与保留。
type EventRecord struct {
	Sequence      uint64    `gorm:"not null;default:0;index" json:"sequence"`
	ID            string    `gorm:"primaryKey;size:36" json:"id"`
	Type          string    `gorm:"size:128;not null;index" json:"type"`
	Version       int       `gorm:"not null;default:1" json:"version"`
	Source        string    `gorm:"size:64;not null;index" json:"source"`
	AggregateType string    `gorm:"size:64;index:idx_event_aggregate" json:"aggregate_type,omitempty"`
	AggregateID   string    `gorm:"size:128;index:idx_event_aggregate" json:"aggregate_id,omitempty"`
	OccurredAt    time.Time `gorm:"not null;index" json:"occurred_at"`
	Severity      string    `gorm:"size:16;not null;index" json:"severity"`
	Visibility    string    `gorm:"size:16;not null;index" json:"visibility"`
	ActorJSON     string    `gorm:"type:text" json:"-"`
	TraceID       string    `gorm:"size:64;index" json:"trace_id,omitempty"`
	CorrelationID string    `gorm:"size:64;index" json:"correlation_id,omitempty"`
	CausationID   string    `gorm:"size:64;index" json:"causation_id,omitempty"`
	Summary       string    `gorm:"size:512" json:"summary,omitempty"`
	DataJSON      string    `gorm:"type:text;not null" json:"-"`
	CreatedAt     time.Time `json:"created_at"`
}

func (EventRecord) TableName() string { return "event_logs" }

// EventSequenceCounter 为事件日志分配跨数据库一致的全局序号。
// SQLite 的自增列必须同时是 INTEGER PRIMARY KEY，因此不能直接在保留 UUID 主键的
// event_logs 上增加自增列。使用单行计数器可以同时兼容 SQLite 和 MySQL。
type EventSequenceCounter struct {
	Name      string    `gorm:"primaryKey;size:32"`
	Value     uint64    `gorm:"not null"`
	UpdatedAt time.Time `gorm:"not null"`
}

func (EventSequenceCounter) TableName() string { return "event_sequence_counters" }

// EventConsumerOffset records the last event sequence acknowledged by a
// durable consumer. Offsets are intentionally independent from event logs so
// each consumer can recover after a restart without replaying the whole log.
type EventConsumerOffset struct {
	Consumer     string    `gorm:"primaryKey;size:128"`
	LastSequence uint64    `gorm:"not null"`
	UpdatedAt    time.Time `gorm:"not null"`
}

func (EventConsumerOffset) TableName() string { return "event_consumer_offsets" }

type EventFilter struct {
	NativeScope   *NativeReadScope
	Type          string
	Source        string
	AggregateType string
	AggregateID   string
	Severity      string
	Visibility    string
	// VisibilityAllow 是"可见性白名单"（SQL IN 条件），用于多用户权限过滤：
	// 非超管只能看到 internal+public，admin 事件（含安全细节）不可见。
	// 与 Visibility（单值等值过滤）可叠加；空切片表示不过滤。
	VisibilityAllow []string
	TraceID         string
	CorrelationID   string
	Search          string
	Start           *time.Time
	End             *time.Time
	Page            int
	PageSize        int
}

type Events struct{ db *gorm.DB }

func NewEvents(db *gorm.DB) *Events { return &Events{db: db} }

func (r *Events) ConsumerOffset(consumer string) (uint64, error) {
	sequence, _, err := r.LoadConsumerOffset(consumer)
	return sequence, err
}

// LoadConsumerOffset is ConsumerOffset that also reports whether the consumer
// saved an offset at all, so a saved 0 is not mistaken for a first start.
func (r *Events) LoadConsumerOffset(consumer string) (uint64, bool, error) {
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return 0, false, errors.New("event consumer name is required")
	}
	var offset EventConsumerOffset
	err := r.db.First(&offset, "consumer = ?", consumer).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return offset.LastSequence, true, nil
}

// SaveConsumerOffset advances a consumer offset monotonically. A replayed
// event can therefore never move a consumer backwards.
func (r *Events) SaveConsumerOffset(consumer string, sequence uint64) error {
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return errors.New("event consumer name is required")
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		return saveConsumerOffset(tx, consumer, sequence)
	})
}

func saveConsumerOffset(tx *gorm.DB, consumer string, sequence uint64) error {
	var offset EventConsumerOffset
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		First(&offset, "consumer = ?", consumer).Error
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		return tx.Create(&EventConsumerOffset{
			Consumer: consumer, LastSequence: sequence, UpdatedAt: time.Now(),
		}).Error
	case err != nil:
		return err
	case sequence <= offset.LastSequence:
		return nil
	default:
		return tx.Model(&EventConsumerOffset{}).
			Where("consumer = ?", consumer).
			Updates(map[string]any{"last_sequence": sequence, "updated_at": time.Now()}).Error
	}
}

func (r *Events) Append(record *EventRecord) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if record.Sequence == 0 {
			sequence, err := reserveEventSequences(tx, 1)
			if err != nil {
				return err
			}
			record.Sequence = sequence
		}
		return tx.Create(record).Error
	})
}

// appendEventBatch runs inside the transaction that produced the events.
// All rows have fresh IDs and receive consecutive sequences in emission order.
func appendEventBatch(tx *gorm.DB, rows []EventRecord) error {
	if len(rows) == 0 {
		return nil
	}
	first, err := reserveEventSequences(tx, uint64(len(rows)))
	if err != nil {
		return err
	}
	for i := range rows {
		rows[i].Sequence = first + uint64(i)
	}
	return tx.CreateInBatches(&rows, 48).Error
}

func reserveEventSequences(tx *gorm.DB, count uint64) (uint64, error) {
	var counter EventSequenceCounter
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		First(&counter, "name = ?", "events").Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		var high uint64
		if err := tx.Model(&EventRecord{}).Select("COALESCE(MAX(sequence), 0)").Scan(&high).Error; err != nil {
			return 0, err
		}
		counter = EventSequenceCounter{Name: "events", Value: high}
		if err := tx.Create(&counter).Error; err != nil {
			return 0, err
		}
	} else if err != nil {
		return 0, err
	}
	first := counter.Value + 1
	counter.Value += count
	if err := tx.Model(&EventSequenceCounter{}).
		Where("name = ?", counter.Name).
		Updates(map[string]any{"value": counter.Value, "updated_at": time.Now()}).Error; err != nil {
		return 0, err
	}
	return first, nil
}

func (r *Events) Find(id string) (*EventRecord, error) {
	var record EventRecord
	if err := r.db.First(&record, "id = ?", strings.TrimSpace(id)).Error; err != nil {
		return nil, err
	}
	return &record, nil
}

func (r *Events) List(filter EventFilter) ([]EventRecord, int64, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize <= 0 {
		filter.PageSize = 50
	}
	if filter.PageSize > 200 {
		filter.PageSize = 200
	}

	query := filter.NativeScope.events(r.db.Model(&EventRecord{}))
	if value := strings.TrimSpace(filter.Type); value != "" {
		query = query.Where("type = ?", value)
	}
	if value := strings.TrimSpace(filter.Source); value != "" {
		query = query.Where("source = ?", value)
	}
	if value := strings.TrimSpace(filter.AggregateType); value != "" {
		query = query.Where("aggregate_type = ?", value)
	}
	if value := strings.TrimSpace(filter.AggregateID); value != "" {
		query = query.Where("aggregate_id = ?", value)
	}
	if value := strings.TrimSpace(filter.Severity); value != "" {
		query = query.Where("severity = ?", value)
	}
	if value := strings.TrimSpace(filter.Visibility); value != "" {
		query = query.Where("visibility = ?", value)
	}
	if len(filter.VisibilityAllow) > 0 {
		query = query.Where("visibility IN ?", filter.VisibilityAllow)
	}
	if value := strings.TrimSpace(filter.TraceID); value != "" {
		query = query.Where("trace_id = ?", value)
	}
	if value := strings.TrimSpace(filter.CorrelationID); value != "" {
		query = query.Where("correlation_id = ?", value)
	}
	if value := strings.TrimSpace(filter.Search); value != "" {
		like := "%" + value + "%"
		query = query.Where("type LIKE ? OR source LIKE ? OR summary LIKE ? OR aggregate_id LIKE ?", like, like, like, like)
	}
	if filter.Start != nil {
		query = query.Where("occurred_at >= ?", *filter.Start)
	}
	if filter.End != nil {
		query = query.Where("occurred_at <= ?", *filter.End)
	}

	var total int64
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var records []EventRecord
	if err := query.Order("sequence DESC").
		Offset((filter.Page - 1) * filter.PageSize).
		Limit(filter.PageSize).
		Find(&records).Error; err != nil {
		return nil, 0, err
	}
	return records, total, nil
}

func (r *Events) HighWatermark() (uint64, error) {
	var counter EventSequenceCounter
	if err := r.db.First(&counter, "name = ?", "events").Error; err == nil {
		return counter.Value, nil
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return 0, err
	}
	var fallback uint64
	if err := r.db.Model(&EventRecord{}).
		Select("COALESCE(MAX(sequence), 0)").
		Scan(&fallback).Error; err != nil {
		return 0, err
	}
	return fallback, nil
}

func (r *Events) EarliestSequence() (uint64, error) {
	var value uint64
	if err := r.db.Model(&EventRecord{}).
		Select("COALESCE(MIN(sequence), 0)").
		Scan(&value).Error; err != nil {
		return 0, err
	}
	return value, nil
}

// ListRange 按全局序号升序读取 (after, through] 范围内的事件。
func (r *Events) ListRange(after, through uint64, limit int) ([]EventRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	query := r.db.Where("sequence > ?", after)
	if through > 0 {
		query = query.Where("sequence <= ?", through)
	}
	var records []EventRecord
	if err := query.Order("sequence ASC").Limit(limit).Find(&records).Error; err != nil {
		return nil, err
	}
	return records, nil
}

func (r *Events) DeleteBefore(cutoff time.Time) (int64, error) {
	// 只删除 Sequence 的连续前缀，避免在可重放区间中间制造游标缺口。
	// 如果后写入了 occurred_at 很早的事件，它会暂时多保留一段时间，优先保证
	// 外部消费者可以用 Sequence 做无缺口续传。
	var firstRetained uint64
	if err := r.db.Model(&EventRecord{}).
		Where("occurred_at >= ?", cutoff).
		Select("COALESCE(MIN(sequence), 0)").
		Scan(&firstRetained).Error; err != nil {
		return 0, err
	}
	query := r.db.Model(&EventRecord{})
	if firstRetained > 0 {
		query = query.Where("sequence < ?", firstRetained)
	} else {
		query = query.Where("occurred_at < ?", cutoff)
	}
	result := query.Delete(&EventRecord{})
	return result.RowsAffected, result.Error
}
