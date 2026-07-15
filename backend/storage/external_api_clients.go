package storage

import (
	"strings"
	"time"

	"gorm.io/gorm"
)

// ExternalAPIClient 是外部事件 API 的独立机器凭据。
// SecretHash 只保存 API Key secret 的 SHA-256 摘要，明文只在创建/轮换时返回一次。
type ExternalAPIClient struct {
	ID         uint   `gorm:"primaryKey" json:"id"`
	Name       string `gorm:"size:128;not null" json:"name"`
	KeyID      string `gorm:"size:32;not null;uniqueIndex" json:"key_id"`
	SecretHash string `gorm:"size:64;not null" json:"-"`
	Enabled    bool   `gorm:"not null;default:true;index" json:"enabled"`
	ScopesJSON string `gorm:"type:text;not null" json:"-"`
	// Deprecated permission columns are kept for database compatibility.
	// External API authorization is scope-based; these legacy values are ignored.
	EventTypesJSON string     `gorm:"type:text;not null" json:"-"`
	SourcesJSON    string     `gorm:"type:text;not null" json:"-"`
	SeveritiesJSON string     `gorm:"type:text;not null" json:"-"`
	MaxConnections int        `gorm:"not null;default:1" json:"max_connections"`
	ExpiresAt      *time.Time `gorm:"index" json:"expires_at,omitempty"`
	LastUsedAt     *time.Time `json:"last_used_at,omitempty"`
	RevokedAt      *time.Time `gorm:"index" json:"revoked_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func (ExternalAPIClient) TableName() string { return "external_api_clients" }

type ExternalAPIClients struct{ db *gorm.DB }

func NewExternalAPIClients(db *gorm.DB) *ExternalAPIClients {
	return &ExternalAPIClients{db: db}
}

func (r *ExternalAPIClients) List() ([]ExternalAPIClient, error) {
	var items []ExternalAPIClient
	if err := r.db.Order("id DESC").Find(&items).Error; err != nil {
		return nil, err
	}
	return items, nil
}

func (r *ExternalAPIClients) Find(id uint) (*ExternalAPIClient, error) {
	var item ExternalAPIClient
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *ExternalAPIClients) FindByKeyID(keyID string) (*ExternalAPIClient, error) {
	var item ExternalAPIClient
	if err := r.db.First(&item, "key_id = ?", strings.TrimSpace(keyID)).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *ExternalAPIClients) Create(item *ExternalAPIClient) error {
	return r.db.Create(item).Error
}

func (r *ExternalAPIClients) Save(item *ExternalAPIClient) error {
	return r.db.Save(item).Error
}

func (r *ExternalAPIClients) UpdateLastUsed(id uint, at time.Time) error {
	return r.db.Model(&ExternalAPIClient{}).
		Where("id = ?", id).
		Update("last_used_at", at).Error
}

func (r *ExternalAPIClients) Revoke(id uint, at time.Time) error {
	return r.db.Model(&ExternalAPIClient{}).
		Where("id = ?", id).
		Updates(map[string]any{"enabled": false, "revoked_at": at}).Error
}
