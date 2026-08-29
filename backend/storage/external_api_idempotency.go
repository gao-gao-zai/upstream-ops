package storage

import (
	"time"

	"gorm.io/gorm"
)

// ExternalAPIIdempotencyRecord stores the sanitized response of a mutating
// external request so a client retry cannot execute the same command twice.
type ExternalAPIIdempotencyRecord struct {
	ID           uint      `gorm:"primaryKey" json:"-"`
	ClientID     uint      `gorm:"not null;uniqueIndex:idx_external_idempotency_key" json:"-"`
	Key          string    `gorm:"size:256;not null;uniqueIndex:idx_external_idempotency_key" json:"-"`
	Method       string    `gorm:"size:16;not null" json:"-"`
	Path         string    `gorm:"size:512;not null" json:"-"`
	BodyHash     string    `gorm:"size:64;not null" json:"-"`
	Status       int       `gorm:"not null" json:"-"`
	ResponseBody string    `gorm:"type:text;not null" json:"-"`
	CreatedAt    time.Time `json:"-"`
	ExpiresAt    time.Time `gorm:"index;not null" json:"-"`
}

func (ExternalAPIIdempotencyRecord) TableName() string { return "external_api_idempotency_records" }

func FindExternalAPIIdempotency(db *gorm.DB, clientID uint, key string, now time.Time) (*ExternalAPIIdempotencyRecord, error) {
	var record ExternalAPIIdempotencyRecord
	err := db.Where("client_id = ? AND `key` = ?", clientID, key).First(&record).Error
	if err != nil {
		return nil, err
	}
	if !record.ExpiresAt.After(now) {
		if err := db.Delete(&record).Error; err != nil {
			return nil, err
		}
		return nil, gorm.ErrRecordNotFound
	}
	if record.Status == 0 && record.CreatedAt.Before(now.Add(-10*time.Minute)) {
		if err := db.Delete(&record).Error; err != nil {
			return nil, err
		}
		return nil, gorm.ErrRecordNotFound
	}
	return &record, nil
}

func SaveExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	return db.Create(record).Error
}

func UpdateExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	return db.Model(&ExternalAPIIdempotencyRecord{}).Where("id = ?", record.ID).
		Updates(map[string]any{"status": record.Status, "response_body": record.ResponseBody}).Error
}

func DeleteExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	return db.Delete(&ExternalAPIIdempotencyRecord{}, record.ID).Error
}
