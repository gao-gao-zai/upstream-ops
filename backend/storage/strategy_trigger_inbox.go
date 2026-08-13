package storage

import (
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	StrategyTriggerPending    = "pending"
	StrategyTriggerProcessing = "processing"
	StrategyTriggerRetrying   = "retrying"
	StrategyTriggerCompleted  = "completed"
)

var ErrStrategyTriggerLeaseLost = errors.New("strategy trigger lease lost")

// StrategyTriggerInbox durably bridges acknowledged business events and
// strategy evaluation. A lease lets a crashed worker's batch become claimable
// again without allowing two healthy workers to evaluate it concurrently.
type StrategyTriggerInbox struct {
	ID            uint       `gorm:"primaryKey"`
	Consumer      string     `gorm:"size:128;not null;uniqueIndex:idx_strategy_trigger_event,priority:1;index:idx_strategy_trigger_open,priority:1"`
	EventSequence uint64     `gorm:"not null;uniqueIndex:idx_strategy_trigger_event,priority:2"`
	EventID       string     `gorm:"size:36;not null"`
	TriggerType   string     `gorm:"size:64;not null"`
	EventType     string     `gorm:"size:128;not null"`
	OccurredAt    time.Time  `gorm:"not null"`
	TraceID       string     `gorm:"size:64"`
	CorrelationID string     `gorm:"size:64"`
	CausationID   string     `gorm:"size:64"`
	DataJSON      string     `gorm:"type:text;not null"`
	Status        string     `gorm:"size:16;not null;index:idx_strategy_trigger_open,priority:2"`
	ReadyAt       time.Time  `gorm:"not null;index"`
	NextAttemptAt time.Time  `gorm:"not null;index"`
	Attempts      int        `gorm:"not null;default:0"`
	LeaseToken    string     `gorm:"size:36;index"`
	LeaseUntil    *time.Time `gorm:"index"`
	LastError     string     `gorm:"type:text"`
	ProcessedAt   *time.Time `gorm:"index"`
	CreatedAt     time.Time  `gorm:"not null"`
	UpdatedAt     time.Time  `gorm:"not null"`
}

func (StrategyTriggerInbox) TableName() string { return "strategy_trigger_inbox" }

// AcknowledgeStrategyEvent atomically records an optional trigger and advances
// the event consumer offset. A nil trigger acknowledges an irrelevant event.
func (r *Events) AcknowledgeStrategyEvent(consumer string, sequence uint64, trigger *StrategyTriggerInbox, maxWait time.Duration) error {
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return errors.New("event consumer name is required")
	}
	if sequence == 0 {
		return errors.New("event sequence is required")
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		if trigger != nil {
			item := *trigger
			item.ID = 0
			item.Consumer = consumer
			item.EventSequence = sequence
			item.Status = StrategyTriggerPending
			item.LeaseToken = ""
			item.LeaseUntil = nil
			item.ProcessedAt = nil
			if item.NextAttemptAt.IsZero() {
				item.NextAttemptAt = item.ReadyAt
			}
			result := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "consumer"}, {Name: "event_sequence"}},
				DoNothing: true,
			}).Create(&item)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected > 0 && maxWait > 0 {
				var oldest StrategyTriggerInbox
				if err := tx.
					Where("consumer = ? AND status = ? AND attempts = 0", consumer, StrategyTriggerPending).
					Order("created_at ASC").First(&oldest).Error; err != nil {
					return err
				}
				dueAt := item.ReadyAt
				if capped := oldest.CreatedAt.Add(maxWait); capped.Before(dueAt) {
					dueAt = capped
				}
				if err := tx.Model(&StrategyTriggerInbox{}).
					Where("consumer = ? AND status = ? AND attempts = 0", consumer, StrategyTriggerPending).
					Updates(map[string]any{"ready_at": dueAt, "next_attempt_at": dueAt}).Error; err != nil {
					return err
				}
			}
		}
		return saveConsumerOffset(tx, consumer, sequence)
	})
}

// OpenStrategyTriggers returns pending or expired-lease records ordered by
// their next actionable time.
// Future NextAttemptAt values are included so the worker can sleep until the
// exact next retry instead of polling the database continuously. Ordering by
// due time also prevents a large future backlog from hiding a ready record
// behind the query limit.
func (r *Events) OpenStrategyTriggers(consumer string, now time.Time, limit int) ([]StrategyTriggerInbox, error) {
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return nil, errors.New("event consumer name is required")
	}
	if limit <= 0 {
		limit = 256
	}
	if limit > 1000 {
		limit = 1000
	}
	var items []StrategyTriggerInbox
	err := r.db.Where(
		"consumer = ? AND (status IN ? OR (status = ? AND (lease_until IS NULL OR lease_until <= ?)))",
		consumer, []string{StrategyTriggerPending, StrategyTriggerRetrying}, StrategyTriggerProcessing, now,
	).Order(`CASE
		WHEN status = 'processing' THEN lease_until
		WHEN next_attempt_at > ready_at THEN next_attempt_at
		ELSE ready_at
	END ASC, event_sequence ASC`).Limit(limit).Find(&items).Error
	return items, err
}

func (r *Events) ClaimStrategyTriggers(consumer string, ids []uint, leaseToken string, now, leaseUntil time.Time) ([]StrategyTriggerInbox, error) {
	consumer = strings.TrimSpace(consumer)
	leaseToken = strings.TrimSpace(leaseToken)
	if consumer == "" || leaseToken == "" || len(ids) == 0 {
		return nil, errors.New("consumer, lease token, and trigger ids are required")
	}
	var claimed []StrategyTriggerInbox
	err := r.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&StrategyTriggerInbox{}).
			Where("consumer = ? AND id IN ? AND ((status IN ? AND ready_at <= ? AND next_attempt_at <= ?) OR (status = ? AND (lease_until IS NULL OR lease_until <= ?)))",
				consumer, ids, []string{StrategyTriggerPending, StrategyTriggerRetrying}, now, now, StrategyTriggerProcessing, now).
			Updates(map[string]any{
				"status": StrategyTriggerProcessing, "lease_token": leaseToken,
				"lease_until": leaseUntil, "updated_at": now,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		return tx.Where("consumer = ? AND lease_token = ?", consumer, leaseToken).
			Order("event_sequence ASC").Find(&claimed).Error
	})
	return claimed, err
}

func (r *Events) CompleteStrategyTriggers(consumer, leaseToken string, ids []uint, processedAt time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	result := r.db.Model(&StrategyTriggerInbox{}).
		Where("consumer = ? AND lease_token = ? AND id IN ? AND status = ?",
			strings.TrimSpace(consumer), strings.TrimSpace(leaseToken), ids, StrategyTriggerProcessing).
		Updates(map[string]any{
			"status": StrategyTriggerCompleted, "processed_at": processedAt,
			"lease_token": "", "lease_until": nil, "last_error": "", "updated_at": processedAt,
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(len(ids)) {
		return ErrStrategyTriggerLeaseLost
	}
	return nil
}

func (r *Events) RetryStrategyTriggers(consumer, leaseToken string, ids []uint, nextAttempt time.Time, lastError string) error {
	if len(ids) == 0 {
		return nil
	}
	result := r.db.Model(&StrategyTriggerInbox{}).
		Where("consumer = ? AND lease_token = ? AND id IN ? AND status = ?",
			strings.TrimSpace(consumer), strings.TrimSpace(leaseToken), ids, StrategyTriggerProcessing).
		Updates(map[string]any{
			"status": StrategyTriggerRetrying, "ready_at": nextAttempt, "next_attempt_at": nextAttempt,
			"attempts": gorm.Expr("attempts + 1"), "last_error": lastError,
			"lease_token": "", "lease_until": nil, "updated_at": time.Now(),
		})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != int64(len(ids)) {
		return ErrStrategyTriggerLeaseLost
	}
	return nil
}
