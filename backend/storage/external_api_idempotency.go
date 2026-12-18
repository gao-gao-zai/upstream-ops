package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"
)

// ExternalAPIIdempotencyRecord stores the sanitized response of a mutating
// external request so a client retry cannot execute the same command twice.
type ExternalAPIIdempotencyRecord struct {
	ID           uint      `gorm:"primaryKey" json:"-"`
	ClientID     uint      `gorm:"not null;uniqueIndex:idx_external_idempotency_key" json:"-"`
	Key          string    `gorm:"size:256;not null" json:"-"`
	KeyHash      *string   `gorm:"size:64;uniqueIndex:idx_external_idempotency_key" json:"-"`
	Method       string    `gorm:"size:16;not null" json:"-"`
	Path         string    `gorm:"size:512;not null" json:"-"`
	BodyHash     string    `gorm:"size:64;not null" json:"-"`
	Status       int       `gorm:"not null" json:"-"`
	ResponseBody string    `gorm:"type:text;not null" json:"-"`
	CreatedAt    time.Time `json:"-"`
	ExpiresAt    time.Time `gorm:"index;not null" json:"-"`
}

func (ExternalAPIIdempotencyRecord) TableName() string { return "external_api_idempotency_records" }

func externalAPIIdempotencyKeyHash(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

func FindExternalAPIIdempotency(db *gorm.DB, clientID uint, key string, now time.Time) (*ExternalAPIIdempotencyRecord, error) {
	keyHash := externalAPIIdempotencyKeyHash(key)
	var record ExternalAPIIdempotencyRecord
	err := db.Where("client_id = ? AND key_hash = ?", clientID, keyHash).First(&record).Error
	if err != nil {
		return nil, err
	}
	if record.Key != key {
		return nil, fmt.Errorf("external API idempotency key hash collision")
	}
	if !record.ExpiresAt.After(now) {
		if err := db.Delete(&record).Error; err != nil {
			return nil, err
		}
		return nil, gorm.ErrRecordNotFound
	}
	// An in-progress request remains reserved until it completes or expires.
	// Removing it on a fixed timer could duplicate a long-running side effect.
	return &record, nil
}

func SaveExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	keyHash := externalAPIIdempotencyKeyHash(record.Key)
	record.KeyHash = &keyHash
	return db.Create(record).Error
}

func UpdateExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	return db.Model(&ExternalAPIIdempotencyRecord{}).Where("id = ?", record.ID).
		Updates(map[string]any{"status": record.Status, "response_body": record.ResponseBody}).Error
}

func DeleteExternalAPIIdempotency(db *gorm.DB, record *ExternalAPIIdempotencyRecord) error {
	return db.Delete(&ExternalAPIIdempotencyRecord{}, record.ID).Error
}

// prepareExternalAPIIdempotencyIndex drops the original client+key index before
// AutoMigrate changes it to the MySQL-safe client+fixed-length-hash index.
func prepareExternalAPIIdempotencyIndex(db *gorm.DB) error {
	model := &ExternalAPIIdempotencyRecord{}
	const indexName = "idx_external_idempotency_key"
	if !db.Migrator().HasTable(model) || !db.Migrator().HasIndex(model, indexName) {
		return nil
	}
	indexes, err := db.Migrator().GetIndexes(model)
	if err != nil {
		return fmt.Errorf("inspect external API idempotency index: %w", err)
	}
	for _, index := range indexes {
		if index.Name() != indexName {
			continue
		}
		unique, known := index.Unique()
		if known && unique && slices.Equal(index.Columns(), []string{"client_id", "key_hash"}) {
			return nil
		}
		return db.Migrator().DropIndex(model, indexName)
	}
	return fmt.Errorf("external API idempotency index metadata unavailable")
}

func backfillExternalAPIIdempotencyKeyHashes(db *gorm.DB) error {
	var records []ExternalAPIIdempotencyRecord
	if err := db.Where("key_hash IS NULL OR key_hash = ''").Find(&records).Error; err != nil {
		return err
	}
	for _, record := range records {
		keyHash := externalAPIIdempotencyKeyHash(record.Key)
		if err := db.Model(&ExternalAPIIdempotencyRecord{}).Where("id = ?", record.ID).
			Update("key_hash", keyHash).Error; err != nil {
			return err
		}
	}
	return nil
}
