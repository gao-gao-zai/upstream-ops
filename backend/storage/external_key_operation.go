package storage

import (
	"time"

	"gorm.io/gorm"
)

// ExternalKeyOperation is a client-bound, single-use approval and audit record.
// No provider response, plaintext, custom key, or free-form request is persisted.
type ExternalKeyOperation struct {
	ID            string `gorm:"primaryKey;size:36"`
	ClientID      uint   `gorm:"not null;index"`
	ChannelID     uint   `gorm:"not null;index"`
	Action        string `gorm:"not null;size:16"`
	KeyID         int64
	ResultKeyID   int64
	CommandDigest string `gorm:"not null;size:64"`
	AccountDigest string `gorm:"not null;size:64"`
	TargetDigest  string `gorm:"not null;size:64"`
	State         string `gorm:"not null;size:32"`
	CreatedAt     time.Time
	ExpiresAt     time.Time
	StartedAt     *time.Time
	CompletedAt   *time.Time
}

func (ExternalKeyOperation) TableName() string { return "external_key_operations" }

// RedactLegacyExternalKeyResponses runs after the idempotency schema migration.
// Keep the reservation, including in-flight rows. Do not read the old body into
// Go or interpolate it into a SQL statement. New responses have a safe receipt.
func RedactLegacyExternalKeyResponses(db *gorm.DB) error {
	return db.Model(&ExternalAPIIdempotencyRecord{}).
		Where("method IN ? AND status > 0 AND (path LIKE ? OR path LIKE ?)", []string{"POST", "PUT", "DELETE"}, "/v1/channels/%/api-keys", "/v1/channels/%/api-keys/%").
		Where("response_body NOT LIKE ?", `{"key_operation_v":1,%`).
		Updates(map[string]any{"status": 409, "response_body": `{"key_operation_v":1,"result":{"error":{"code":"legacy_key_response_removed","message":"旧密钥响应已清除，请核对上游状态，切勿自动重试"}}}`}).Error
}
