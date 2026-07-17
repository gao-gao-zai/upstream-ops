package storage

import (
	"errors"
	"sort"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Health struct{ db *gorm.DB }

func NewHealth(db *gorm.DB) *Health { return &Health{db: db} }

func (r *Health) SyncTargets(downstreamID uint, incoming []HealthTarget, at time.Time) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var existing []HealthTarget
		if err := tx.Where("downstream_id = ?", downstreamID).Find(&existing).Error; err != nil {
			return err
		}
		byRemote := make(map[int64]HealthTarget, len(existing))
		for _, target := range existing {
			byRemote[target.DownstreamChannelID] = target
		}
		seen := make(map[int64]struct{}, len(incoming))
		for i := range incoming {
			target := incoming[i]
			target.DownstreamID = downstreamID
			target.LastSeenAt = at
			target.RetiredAt = nil
			seen[target.DownstreamChannelID] = struct{}{}
			if current, ok := byRemote[target.DownstreamChannelID]; ok {
				target.ID = current.ID
				target.Enabled = current.Enabled
				target.BackfillDelaySeconds = current.BackfillDelaySeconds
				target.StaleAfterSeconds = current.StaleAfterSeconds
				target.AvailabilityDegraded = current.AvailabilityDegraded
				target.AvailabilityOpen = current.AvailabilityOpen
				target.TTFTDegradedMS = current.TTFTDegradedMS
				target.CreatedAt = current.CreatedAt
			} else {
				applyHealthTargetDefaults(&target)
			}
			if err := tx.Save(&target).Error; err != nil {
				return err
			}
		}
		for i := range existing {
			if _, ok := seen[existing[i].DownstreamChannelID]; ok || existing[i].RetiredAt != nil {
				continue
			}
			if err := tx.Model(&HealthTarget{}).Where("id = ?", existing[i].ID).Update("retired_at", at).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func applyHealthTargetDefaults(target *HealthTarget) {
	if target.BackfillDelaySeconds <= 0 {
		target.BackfillDelaySeconds = 90
	}
	if target.StaleAfterSeconds <= 0 {
		target.StaleAfterSeconds = 300
	}
	if target.AvailabilityDegraded <= 0 || target.AvailabilityDegraded > 1 {
		target.AvailabilityDegraded = 0.95
	}
	if target.AvailabilityOpen <= 0 || target.AvailabilityOpen >= target.AvailabilityDegraded {
		target.AvailabilityOpen = 0.80
	}
	if target.TTFTDegradedMS <= 0 {
		target.TTFTDegradedMS = 8000
	}
}

func (r *Health) ListTargets(includeRetired bool) ([]HealthTarget, error) {
	var list []HealthTarget
	q := r.db.Order("retired_at IS NOT NULL ASC").Order("name ASC")
	if !includeRetired {
		q = q.Where("retired_at IS NULL")
	}
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *Health) EnabledTargets() ([]HealthTarget, error) {
	var list []HealthTarget
	err := r.db.Where("enabled = ? AND remote_status = ? AND retired_at IS NULL", true, 1).
		Order("id ASC").Find(&list).Error
	return list, err
}

func (r *Health) FindTarget(id uint) (*HealthTarget, error) {
	var target HealthTarget
	if err := r.db.First(&target, id).Error; err != nil {
		return nil, err
	}
	return &target, nil
}

type HealthTargetUpdate struct {
	ID                   uint
	Enabled              bool
	BackfillDelaySeconds int
	StaleAfterSeconds    int
	AvailabilityDegraded float64
	AvailabilityOpen     float64
	TTFTDegradedMS       int64
}

func (r *Health) UpdateTargets(updates []HealthTargetUpdate) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		for _, update := range updates {
			if update.ID == 0 {
				continue
			}
			target := HealthTarget{
				BackfillDelaySeconds: update.BackfillDelaySeconds,
				StaleAfterSeconds:    update.StaleAfterSeconds,
				AvailabilityDegraded: update.AvailabilityDegraded,
				AvailabilityOpen:     update.AvailabilityOpen,
				TTFTDegradedMS:       update.TTFTDegradedMS,
			}
			applyHealthTargetDefaults(&target)
			result := tx.Model(&HealthTarget{}).Where("id = ?", update.ID).Updates(map[string]any{
				"enabled":                update.Enabled,
				"backfill_delay_seconds": target.BackfillDelaySeconds,
				"stale_after_seconds":    target.StaleAfterSeconds,
				"availability_degraded":  target.AvailabilityDegraded,
				"availability_open":      target.AvailabilityOpen,
				"ttft_degraded_ms":       target.TTFTDegradedMS,
			})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected == 0 {
				return gorm.ErrRecordNotFound
			}
		}
		return nil
	})
}

func (r *Health) CollectionStart(downstreamID uint, fallback time.Time) (time.Time, error) {
	var latest HealthObservation
	err := r.db.
		Joins("JOIN health_targets ON health_targets.id = health_observations.target_id").
		Where("health_targets.downstream_id = ? AND health_observations.source = ?", downstreamID, "downstream").
		Order("health_observations.started_at DESC").
		Select("health_observations.started_at").
		First(&latest).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return fallback, nil
	}
	if err != nil {
		return fallback, err
	}
	// Re-read a short overlap so delayed downstream records are not skipped.
	return latest.StartedAt.Add(-2 * time.Minute), nil
}

func (r *Health) UpsertObservations(observations []HealthObservation) (int64, error) {
	if len(observations) == 0 {
		return 0, nil
	}
	result := r.db.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(observations, 200)
	return result.RowsAffected, result.Error
}

func (r *Health) SaveObservation(observation *HealthObservation) error {
	return r.db.Save(observation).Error
}

func (r *Health) PendingObservations(before time.Time, limit int) ([]HealthObservation, error) {
	if limit <= 0 {
		limit = 200
	}
	var list []HealthObservation
	err := r.db.Where("source = ? AND reconcile_status = ? AND started_at <= ? AND reconcile_attempts < 3",
		"downstream", "pending", before).
		Order("started_at ASC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *Health) Observations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.db.Where("target_id IN ? AND started_at >= ? AND started_at < ?", targetIDs, start, end).
		Order("started_at ASC").Find(&list).Error
	return list, err
}

func (r *Health) ObservationsPage(targetID uint, start, end time.Time, page, pageSize int) ([]HealthObservation, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	q := r.db.Model(&HealthObservation{}).
		Where("target_id = ? AND started_at >= ? AND started_at < ?", targetID, start, end)
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var list []HealthObservation
	err := q.Order("started_at DESC").Offset((page - 1) * pageSize).Limit(pageSize).Find(&list).Error
	return list, total, err
}

func (r *Health) LatestObservation(targetID uint, source string) (*HealthObservation, error) {
	var observation HealthObservation
	q := r.db.Where("target_id = ?", targetID)
	if source != "" {
		q = q.Where("source = ?", source)
	}
	if err := q.Order("started_at DESC").First(&observation).Error; err != nil {
		return nil, err
	}
	return &observation, nil
}

func (r *Health) Snapshot(targetID uint) (*HealthSnapshot, error) {
	var snapshot HealthSnapshot
	if err := r.db.First(&snapshot, "target_id = ?", targetID).Error; err != nil {
		return nil, err
	}
	return &snapshot, nil
}

func (r *Health) ListSnapshots() ([]HealthSnapshot, error) {
	var list []HealthSnapshot
	err := r.db.Order("target_id ASC").Find(&list).Error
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
	return list, err
}

func (r *Health) DeleteObservationsBefore(cutoff time.Time) (int64, error) {
	result := r.db.Where("started_at < ?", cutoff).Delete(&HealthObservation{})
	return result.RowsAffected, result.Error
}

func SortedTargetIDs(targets []HealthTarget) []uint {
	ids := make([]uint, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
