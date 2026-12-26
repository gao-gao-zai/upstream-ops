package notify

import (
	"context"
	"fmt"
	"time"

	"github.com/bejix/upstream-ops/backend/nativenotify"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

// GroupBridge is enabled only for the downstream attached by the native host.
// Its outbox has no dependency on the v1 event-log cursor or Ops destinations.
type GroupBridge struct {
	DownstreamID uint
	Client       nativenotify.Pusher
}

func (b GroupBridge) flush(ctx context.Context, db *gorm.DB, now time.Time) error {
	now = now.UTC()
	started := time.Now()
	db = db.WithContext(ctx)
	var rows []storage.NativeGroupDelivery
	if err := db.Where("downstream_id = ? AND due_at <= ?", b.DownstreamID, now).
		Order("due_at, incident").Limit(64).Find(&rows).Error; err != nil || len(rows) == 0 {
		return err
	}
	source, err := storage.NewNativeNotifyStates(db).SourceID()
	if err != nil {
		return err
	}
	var failed error
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Claim the exact version. A concurrent recovery supersedes a failed
		// delivery, and a late ACK must never clear the replacement.
		const match = "incident = ? AND version = ? AND attempts = ?"
		claim := db.Model(&storage.NativeGroupDelivery{}).Where(match, row.Incident, row.Version, row.Attempts).
			Where("due_at <= ?", now).Updates(map[string]any{
			"attempts": row.Attempts + 1, "due_at": now.Add(time.Since(started) + time.Minute),
		})
		if claim.Error != nil {
			return claim.Error
		}
		if claim.RowsAffected == 0 {
			continue
		}
		body, err := nativenotify.EncodeGroupDelivery(source, row)
		if err != nil {
			return err
		}
		status, err := b.Client.PushNotifyEvents(ctx, body)
		current := db.Where(match, row.Incident, row.Version, row.Attempts+1)
		if err == nil && status >= 200 && status < 300 {
			if err := current.Delete(&storage.NativeGroupDelivery{}).Error; err != nil {
				return err
			}
			continue
		}
		// Even a 400 may be an old gateway. Retain only the latest transition
		// per group and back off independently without logging response data.
		failed = fmt.Errorf("native group notification not acknowledged (status %d)", status)
		delay := min(time.Minute, groupPoll<<min(4, row.Attempts))
		if err := current.Model(&storage.NativeGroupDelivery{}).Update("due_at", now.Add(time.Since(started)+delay)).Error; err != nil {
			return err
		}
	}
	return failed
}
