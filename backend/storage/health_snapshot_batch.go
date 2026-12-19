package storage

import (
	"fmt"
	"reflect"
	"slices"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	snapshotIDBatch      = 500
	snapshotWriteBatch   = 32 // 26 columns per row, below even SQLite's older 999-variable limit.
	transitionWriteBatch = 128
)

type snapshotWindow struct {
	start, end, evaluated time.Time
}

func windowOf(s HealthSnapshot) snapshotWindow {
	return snapshotWindow{s.WindowStart, s.WindowEnd, s.EvaluatedAt}
}

func sameSnapshotTime(a, b *time.Time) bool {
	return a == b || a != nil && b != nil && a.Equal(*b)
}

// Compare instants independently of the driver's location and Go's monotonic
// clock. Keep exact precision and include future business fields by default.
func sameSnapshotValues(a, b HealthSnapshot) bool {
	if !a.StateSince.Equal(b.StateSince) || !sameSnapshotTime(a.PendingSince, b.PendingSince) || !sameSnapshotTime(a.ObservedAt, b.ObservedAt) {
		return false
	}
	a.StateSince, a.PendingSince, a.ObservedAt = b.StateSince, b.PendingSince, b.ObservedAt
	a.WindowStart, a.WindowEnd, a.EvaluatedAt = b.WindowStart, b.WindowEnd, b.EvaluatedAt
	return reflect.DeepEqual(a, b)
}

// GORM applies default:1 on Create, even for the update side of an upsert.
// Shadow only this column so an explicit zero survives on existing rows.
type snapshotUpsert struct {
	HealthSnapshot
	PolicyVersion uint
}

// SaveSnapshots commits one evaluation round. Its targets must be distinct.
// Like SaveSnapshot it preserves StateSince on unchanged states. Publish the
// caller's updated snapshots and transitions only after all writes succeed.
func (r *Health) SaveSnapshots(snapshots []HealthSnapshot) (map[uint]*HealthStateTransition, error) {
	return r.SaveSnapshotsWithEvents(snapshots, nil)
}

// SaveSnapshotsWithEvents persists the event log in the snapshot transaction.
// The callback must only stage records, never broadcast or query the database.
// The caller can broadcast the assigned sequences after a successful return.
func (r *Health) SaveSnapshotsWithEvents(snapshots []HealthSnapshot, stage func(map[uint]*HealthStateTransition) ([]EventRecord, error)) (map[uint]*HealthStateTransition, error) {
	transitions := make(map[uint]*HealthStateTransition)
	if len(snapshots) == 0 {
		return transitions, nil
	}

	ids := make([]uint, len(snapshots))
	for i := range snapshots {
		ids[i] = snapshots[i].TargetID
	}
	slices.Sort(ids)
	for i, id := range ids {
		if id == 0 || i > 0 && ids[i-1] == id {
			return nil, fmt.Errorf("invalid or duplicate snapshot target ID %d", id)
		}
	}

	next := slices.Clone(snapshots)
	err := r.db.Transaction(func(tx *gorm.DB) error {
		// Lock existing snapshots in a consistent order, including across chunks.
		previous := make(map[uint]HealthSnapshot, len(ids))
		for batch := range slices.Chunk(ids, snapshotIDBatch) {
			var rows []HealthSnapshot
			q := tx.Where("target_id IN ?", batch).Order("target_id ASC")
			if tx.Dialector.Name() != "sqlite" {
				q = q.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			if err := q.Find(&rows).Error; err != nil {
				return err
			}
			for _, row := range rows {
				previous[row.TargetID] = row
			}
		}

		windows := make(map[snapshotWindow][]uint)
		var updates []snapshotUpsert
		var changes []*HealthStateTransition
		for i := range next {
			s := &next[i]
			old, found := previous[s.TargetID]
			switch {
			case !found:
				if s.PolicyVersion == 0 {
					s.PolicyVersion = 1
				}
			case old.State == s.State:
				s.StateSince = old.StateSince
			default:
				change := &HealthStateTransition{
					TargetID: s.TargetID, FromState: old.State, ToState: s.State,
					Reason: s.Reason, ChangedAt: s.EvaluatedAt,
				}
				changes = append(changes, change)
				transitions[s.TargetID] = change
			}
			if s.StateSince.IsZero() {
				s.StateSince = s.EvaluatedAt
			}
			if found && sameSnapshotValues(old, *s) {
				w := windowOf(*s)
				if !w.start.Equal(old.WindowStart) || !w.end.Equal(old.WindowEnd) || !w.evaluated.Equal(old.EvaluatedAt) {
					windows[w] = append(windows[w], s.TargetID)
				}
				continue
			}
			updates = append(updates, snapshotUpsert{HealthSnapshot: *s, PolicyVersion: s.PolicyVersion})
		}

		for batch := range slices.Chunk(changes, transitionWriteBatch) {
			if err := tx.Create(&batch).Error; err != nil {
				return err
			}
		}
		for w, targets := range windows {
			for batch := range slices.Chunk(targets, snapshotIDBatch) {
				if err := tx.Model(&HealthSnapshot{}).Where("target_id IN ?", batch).Updates(map[string]any{
					"window_start": w.start, "window_end": w.end, "evaluated_at": w.evaluated,
				}).Error; err != nil {
					return err
				}
			}
		}
		for batch := range slices.Chunk(updates, snapshotWriteBatch) {
			if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&batch).Error; err != nil {
				return err
			}
		}
		if stage != nil {
			records, err := stage(transitions)
			if err != nil {
				return err
			}
			return appendEventBatch(tx, records)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	copy(snapshots, next)
	return transitions, nil
}
