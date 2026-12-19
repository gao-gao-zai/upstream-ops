package storage

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

func (r *Health) Snapshot(targetID uint) (*HealthSnapshot, error) {
	var snapshot HealthSnapshot
	if err := r.db.First(&snapshot, "target_id = ?", targetID).Error; err != nil {
		return nil, err
	}
	return &snapshot, nil
}

func (r *Health) ListSnapshots() ([]HealthSnapshot, error) {
	var list []HealthSnapshot
	q := r.db
	if r.nativeScope != nil {
		q = q.Where("target_id IN (?)", r.nativeScope.targets(r.db.Model(&HealthTarget{})).Select("id"))
	}
	err := q.Order("target_id ASC").Find(&list).Error
	if r.nativeScope != nil {
		for i := range list {
			list[i].Reason = ""
		}
	}
	return list, err
}

func (r *Health) SaveSnapshot(snapshot *HealthSnapshot) (*HealthStateTransition, error) {
	var transition *HealthStateTransition
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var previous HealthSnapshot
		err := tx.First(&previous, "target_id = ?", snapshot.TargetID).Error
		switch {
		case err == nil:
			if previous.State == snapshot.State {
				snapshot.StateSince = previous.StateSince
			} else {
				transition = &HealthStateTransition{
					TargetID: snapshot.TargetID, FromState: previous.State, ToState: snapshot.State,
					Reason: snapshot.Reason, ChangedAt: snapshot.EvaluatedAt,
				}
				if err := tx.Create(transition).Error; err != nil {
					return err
				}
			}
		case errors.Is(err, gorm.ErrRecordNotFound):
			if snapshot.StateSince.IsZero() {
				snapshot.StateSince = snapshot.EvaluatedAt
			}
		default:
			return err
		}
		if snapshot.StateSince.IsZero() {
			snapshot.StateSince = snapshot.EvaluatedAt
		}
		return tx.Save(snapshot).Error
	})
	return transition, err
}

func (r *Health) Transitions(targetID uint, limit int) ([]HealthStateTransition, error) {
	if limit <= 0 {
		limit = 100
	}
	var list []HealthStateTransition
	err := r.db.Where("target_id = ?", targetID).Order("changed_at DESC").Limit(limit).Find(&list).Error
	if r.nativeScope != nil {
		for i := range list {
			list[i].Reason = ""
		}
	}
	return list, err
}

type NativeHealthRecord struct {
	TargetID          uint                  `json:"target_id" gorm:"column:id"`
	UpstreamChannelID uint                  `json:"-"`
	Enabled           bool                  `json:"enabled"`
	RetiredAt         *time.Time            `json:"retired_at,omitempty"`
	LastCollectedAt   *time.Time            `json:"last_collected_at,omitempty"`
	Snapshot          *NativeHealthSnapshot `json:"snapshot,omitempty" gorm:"-"`
}

type NativeHealthSnapshot struct {
	State           HealthState `json:"state"`
	Availability    *float64    `json:"availability,omitempty"`
	RequestCount    int         `json:"request_count"`
	SuccessCount    int         `json:"success_count"`
	FailureCount    int         `json:"failure_count"`
	DownstreamCount int         `json:"downstream_count"`
	UpstreamCount   int         `json:"upstream_count"`
	TTFTP95MS       *int64      `json:"ttft_p95_ms,omitempty"`
	ObservedAt      *time.Time  `json:"observed_at,omitempty"`
	WindowStart     time.Time   `json:"window_start"`
	WindowEnd       time.Time   `json:"window_end"`
	EvaluatedAt     time.Time   `json:"evaluated_at"`
}

func (r *Health) NativeChannelRecord(ctx context.Context, downstreamID uint, channelID int64) (*NativeHealthRecord, error) {
	if downstreamID == 0 || channelID <= 0 {
		return nil, gorm.ErrRecordNotFound
	}
	var record NativeHealthRecord
	query := r.db.WithContext(ctx)
	err := query.Model(&HealthTarget{}).Select("id", "upstream_channel_id", "enabled", "retired_at", "last_collected_at").
		Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, channelID).
		Take(&record).Error
	if err != nil {
		return nil, err
	}
	var snapshot NativeHealthSnapshot
	err = query.Model(&HealthSnapshot{}).Select("State", "Availability", "RequestCount", "SuccessCount", "FailureCount", "DownstreamCount", "UpstreamCount", "TTFTP95MS", "ObservedAt", "WindowStart", "WindowEnd", "EvaluatedAt").
		Where("target_id = ?", record.TargetID).Take(&snapshot).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &record, nil
	}
	if err != nil {
		return nil, err
	}
	record.Snapshot = &snapshot
	return &record, nil
}
