package storage

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// NativeNotifyState holds the stream identity the notification forwarder
// sends with every batch. The host checks event sequences per source, so a
// fresh Ops database gets a fresh source and never collides with an old one.
type NativeNotifyState struct {
	ID        uint   `gorm:"primaryKey"`
	SourceID  string `gorm:"type:varchar(64);not null"`
	CreatedAt time.Time
}

func (NativeNotifyState) TableName() string { return "native_notify_states" }

type NativeNotifyStates struct{ db *gorm.DB }

func NewNativeNotifyStates(db *gorm.DB) *NativeNotifyStates { return &NativeNotifyStates{db: db} }

// SourceID returns the stream identity, creating it once. Concurrent first
// calls agree on the row that was stored first.
func (r *NativeNotifyStates) SourceID() (string, error) {
	var state NativeNotifyState
	err := r.db.First(&state, "id = ?", 1).Error
	if err == nil && len(state.SourceID) == 64 {
		return state.SourceID, nil
	}
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return "", err
	}
	var value [32]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	created := NativeNotifyState{ID: 1, SourceID: hex.EncodeToString(value[:]), CreatedAt: time.Now()}
	if err := r.db.Clauses(clause.OnConflict{DoNothing: true}).Create(&created).Error; err != nil {
		return "", err
	}
	if err := r.db.First(&state, "id = ?", 1).Error; err != nil {
		return "", err
	}
	if len(state.SourceID) != 64 {
		return "", errors.New("invalid native notify source")
	}
	return state.SourceID, nil
}
