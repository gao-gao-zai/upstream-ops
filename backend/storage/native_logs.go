package storage

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

type NativeLogInbox struct {
	ID        uint   `gorm:"primaryKey"`
	SourceID  string `gorm:"type:varchar(64);uniqueIndex:idx_native_log_identity,priority:1"`
	LogID     int64  `gorm:"uniqueIndex:idx_native_log_identity,priority:2"`
	CreatedAt int64  `gorm:"index"`
	Type      int    `gorm:"index"`
	Payload   string `gorm:"type:text"`
}
type NativeLogFeedState struct {
	ID           uint   `gorm:"primaryKey"` // existing downstream identity
	SourceID     string `gorm:"type:varchar(64)"`
	StartedAt    int64
	RetainedFrom int64
	GapCount     int64
	ObservedAt   int64
	Drained      bool
}
type NativeLogs struct{ db *gorm.DB }

const NativeLogRetention = 7 * 24 * time.Hour

func NewNativeLogs(db *gorm.DB) *NativeLogs {
	return &NativeLogs{db: db.Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)})}
}
func (s *NativeLogs) Save(ctx context.Context, downstreamID uint, page *nativedata.LogEvents) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var state NativeLogFeedState
		err := tx.First(&state, downstreamID).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if state.SourceID != "" && state.SourceID != page.SourceID {
			return errors.New("native log source changed; migration required")
		}
		for _, item := range page.Items {
			payload, err := json.Marshal(item.Log)
			if err != nil {
				return err
			}
			row := NativeLogInbox{SourceID: page.SourceID, LogID: item.Log.ID, CreatedAt: item.Log.CreatedAt, Type: item.Log.Type, Payload: string(payload)}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
				return err
			}
		}
		state = NativeLogFeedState{ID: downstreamID, SourceID: page.SourceID, StartedAt: page.StartedAt, RetainedFrom: max(page.RetainedFrom, time.Now().Add(-NativeLogRetention).Unix()), GapCount: page.GapCount, ObservedAt: page.ObservedAt, Drained: len(page.Items) == 0 && !page.More}
		return tx.Save(&state).Error
	})
}
func (s *NativeLogs) Block(ctx context.Context, id uint) {
	_ = s.db.WithContext(ctx).Model(&NativeLogFeedState{}).Where("id = ?", id).Update("observed_at", 0).Error
}
func (s *NativeLogs) MarkDrained(ctx context.Context, id uint, source string) error {
	return s.db.WithContext(ctx).Model(&NativeLogFeedState{}).Where("id = ? AND source_id = ?", id, source).Update("drained", true).Error
}
func (s *NativeLogs) Read(ctx context.Context, id uint, start, end int64, types []int) ([]nativedata.Log, bool, bool, error) {
	var state NativeLogFeedState
	if err := s.db.WithContext(ctx).First(&state, id).Error; err != nil {
		return nil, false, true, err
	}
	if state.ObservedAt == 0 {
		return nil, false, true, errors.New("native log feed unavailable")
	}
	if start < state.RetainedFrom || state.GapCount > 0 {
		return nil, false, false, nil
	} // bounded historical/repair path
	if !state.Drained || time.Now().Unix()-state.ObservedAt > 10 {
		return nil, false, true, errors.New("native log feed catching up")
	}
	var rows []NativeLogInbox
	if err := s.db.WithContext(ctx).Where("source_id = ? AND created_at >= ? AND created_at <= ? AND type IN ?", state.SourceID, start, end, types).Order("log_id ASC").Limit(10001).Find(&rows).Error; err != nil {
		return nil, false, true, err
	}
	if len(rows) > 10000 {
		// Preserve the established paginated historical path for large windows.
		return nil, false, false, nil
	}
	logs := make([]nativedata.Log, 0, len(rows))
	for _, row := range rows {
		var log nativedata.Log
		if err := json.Unmarshal([]byte(row.Payload), &log); err != nil {
			return nil, false, true, err
		}
		logs = append(logs, log)
	}
	return logs, end <= state.ObservedAt, true, nil
}

// AttachRequestEvidence restores identities already persisted before the host
// acknowledged its outbox. Historical pagination must not lose that evidence.
// Keep the host's current billing and health fields; never infer a missing key.
func (s *NativeLogs) AttachRequestEvidence(ctx context.Context, id uint, logs []nativedata.Log) error {
	if len(logs) == 0 {
		return nil
	}
	var state NativeLogFeedState
	if err := s.db.WithContext(ctx).First(&state, id).Error; err != nil {
		return err
	}
	if state.ObservedAt == 0 || state.SourceID == "" {
		return errors.New("native log feed unavailable")
	}
	for from := 0; from < len(logs); from += 128 {
		batch := logs[from:min(from+128, len(logs))]
		ids := make([]int64, 0, len(batch))
		for _, log := range batch {
			if log.RelayKeyIdentity == nil && log.CostIdentity == nil && log.ExclusionIdentity == nil {
				ids = append(ids, log.ID)
			}
		}
		if len(ids) == 0 {
			continue
		}
		var rows []NativeLogInbox
		if err := s.db.WithContext(ctx).Where("source_id = ? AND log_id IN ?", state.SourceID, ids).Find(&rows).Error; err != nil {
			return err
		}
		evidence := make(map[int64]nativedata.Log, len(rows))
		for _, row := range rows {
			var log nativedata.Log
			if err := json.Unmarshal([]byte(row.Payload), &log); err != nil {
				return err
			}
			if log.ID == row.LogID {
				evidence[row.LogID] = log
			}
		}
		for i := range batch {
			log := &batch[i]
			old, ok := evidence[log.ID]
			if ok && log.RelayKeyIdentity == nil && log.CostIdentity == nil && log.ExclusionIdentity == nil &&
				old.ChannelID == log.ChannelID && old.CreatedAt == log.CreatedAt &&
				old.RequestID == log.RequestID && old.Type == log.Type && old.ExclusionIdentity == nil {
				if old.CostIdentity != nil && nativeRequestKeyEvidence(old) != nil {
					log.CostIdentity = old.CostIdentity
				} else if old.CostIdentity == nil && old.RelayKeyIdentity != nil && old.RelayKeyIdentity.ChannelID == log.ChannelID {
					log.RelayKeyIdentity = old.RelayKeyIdentity
				}
			}
		}
	}
	return nil
}

func (s *NativeLogs) Prune(ctx context.Context) error {
	var ids []uint
	if err := s.db.WithContext(ctx).Model(&NativeLogInbox{}).Where("created_at < ?", time.Now().Add(-NativeLogRetention).Unix()).Order("id ASC").Limit(128).Pluck("id", &ids).Error; err != nil {
		return err
	}
	if len(ids) == 0 {
		return nil
	}
	return s.db.WithContext(ctx).Delete(&NativeLogInbox{}, ids).Error
}
