package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	gosqlite "github.com/glebarez/go-sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	sqlite3 "modernc.org/sqlite/lib"
)

type NativeRelayKeyJournal struct {
	BindingGroups string                     `json:"binding_groups,omitempty"`
	CommandBody   string                     `json:"command_body"`
	Result        *nativedata.RelayKeyResult `json:"result,omitempty"`
	Binding       *DownstreamKeyBinding      `json:"binding,omitempty"`
}

func NativeRelayBindingVersion(binding DownstreamKeyBinding) string {
	// Routing and ratio overrides are significant; timestamps alone are not.
	binding.CreatedAt, binding.UpdatedAt = time.Time{}, time.Time{}
	raw, _ := json.Marshal([]any{binding, binding.DownstreamGroups})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (r *NativeKeys) RelayKeyBlocked(ctx context.Context, downstreamID uint, channelID int64) (map[[2]int64]bool, error) {
	var plans []HealthProbePlan
	if err := r.db.WithContext(ctx).Select("upstream_channel_id", "upstream_key_id").Where("probe_only = ?", true).Find(&plans).Error; err != nil {
		return nil, err
	}
	var bindings []DownstreamKeyBinding
	if err := r.db.WithContext(ctx).Select("upstream_channel_id", "upstream_key_id").Where("downstream_id = ? AND downstream_channel_id <> ?", downstreamID, channelID).Find(&bindings).Error; err != nil {
		return nil, err
	}
	blocked := map[[2]int64]bool{}
	for _, plan := range plans {
		blocked[[2]int64{int64(plan.UpstreamChannelID), plan.UpstreamKeyID}] = true
	}
	var probeKeys []HealthProbeKey
	if err := r.db.WithContext(ctx).Select("upstream_channel_id", "upstream_key_id").Where("upstream_key_id > ?", 0).Find(&probeKeys).Error; err != nil {
		return nil, err
	}
	for _, key := range probeKeys {
		blocked[[2]int64{int64(key.UpstreamChannelID), key.UpstreamKeyID}] = true
	}
	for _, binding := range bindings {
		blocked[[2]int64{int64(binding.UpstreamChannelID), binding.UpstreamKeyID}] = true
	}
	reservations, err := r.relayKeyReservations(ctx, downstreamID, channelID)
	if err != nil {
		return nil, err
	}
	for key := range reservations {
		blocked[key] = true
	}
	return blocked, nil
}

func (r *NativeKeys) relayKeyReservations(ctx context.Context, downstreamID uint, channelID int64) (map[[2]int64]bool, error) {
	var records []ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Select("response_body").Where("client_id = ? AND path LIKE ? AND path <> ? AND status = ? AND expires_at > ?", 0, fmt.Sprintf("native-relay-key/%d/%%", downstreamID), fmt.Sprintf("native-relay-key/%d/%d", downstreamID, channelID), 202, time.Now().UTC()).Limit(501).Find(&records).Error
	if err != nil {
		return nil, err
	}
	if len(records) > 500 {
		return nil, errors.New("待恢复命令超过限制，请先恢复")
	}
	reserved := map[[2]int64]bool{}
	for _, record := range records {
		var journal NativeRelayKeyJournal
		var command nativedata.RelayKeyCommand
		if json.Unmarshal([]byte(record.ResponseBody), &journal) != nil || json.Unmarshal([]byte(journal.CommandBody), &command) != nil || command.UpstreamChannelID == 0 || command.UpstreamKeyID <= 0 {
			return nil, errors.New("待恢复命令记录无效")
		}
		reserved[[2]int64{int64(command.UpstreamChannelID), command.UpstreamKeyID}] = true
	}
	return reserved, nil
}

func (r *NativeKeys) RelayKeyEligible(ctx context.Context, downstreamID uint, channelID int64, upstreamID uint, keyID int64) (bool, error) {
	reserved, err := NewHealth(r.db.WithContext(ctx)).IsProbeKeyReserved(upstreamID, keyID)
	if err != nil || reserved {
		return false, err
	}
	var count int64
	if err := r.db.WithContext(ctx).Model(&HealthProbePlan{}).Where("probe_only = ? AND upstream_channel_id = ? AND upstream_key_id = ?", true, upstreamID, keyID).Count(&count).Error; err != nil {
		return false, err
	}
	if count != 0 {
		return false, nil
	}
	if err := r.db.WithContext(ctx).Model(&DownstreamKeyBinding{}).Where("downstream_id = ? AND upstream_channel_id = ? AND upstream_key_id = ? AND downstream_channel_id <> ?", downstreamID, upstreamID, keyID, channelID).Count(&count).Error; err != nil {
		return false, err
	}
	if count != 0 {
		return false, nil
	}
	reservations, err := r.relayKeyReservations(ctx, downstreamID, channelID)
	return !reservations[[2]int64{int64(upstreamID), keyID}], err
}

func NativeRelayInventoryVersion(item NativeKeyInventory) string {
	raw, _ := json.Marshal([]any{item.ID, item.ChannelID, item.KeyID, item.Epoch, item.Fingerprint, item.AccountVersion, item.KeyName, item.GroupName, item.Ratio, item.MetadataReady})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Journal entries contain the confirmed metadata only, never credential material.
func (r *NativeKeys) RelayKeyReceipt(ctx context.Context, downstreamID uint, actor, body string, command nativedata.RelayKeyCommand) (*NativeRelayKeyJournal, error) {
	key := "native-relay-key:" + actor + ":" + command.CommandID
	var record ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND key_hash = ?", 0, externalAPIIdempotencyKeyHash(key)).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if record.Key != key || record.Path != fmt.Sprintf("native-relay-key/%d/%d", downstreamID, command.ChannelID) || record.BodyHash != externalAPIIdempotencyKeyHash(body) || !record.ExpiresAt.After(time.Now()) {
		return nil, errors.New("原命令、身份或目标不能改变")
	}
	var saved NativeRelayKeyJournal
	if json.Unmarshal([]byte(record.ResponseBody), &saved) != nil || saved.CommandBody != body || (record.Status != 202 && record.Status != 200) || (record.Status == 200 && saved.Result == nil) {
		return nil, errors.New("原命令记录无效")
	}
	return &saved, nil
}

func (r *NativeKeys) PendingRelayKey(ctx context.Context, downstreamID uint, channelID int64, actor string) (string, bool, error) {
	var records []ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND path = ? AND status = ? AND expires_at > ?", 0, fmt.Sprintf("native-relay-key/%d/%d", downstreamID, channelID), 202, time.Now().UTC()).Order("id ASC").Limit(2).Find(&records).Error
	if err != nil || len(records) == 0 {
		return "", false, err
	}
	var journal NativeRelayKeyJournal
	if len(records) != 1 || json.Unmarshal([]byte(records[0].ResponseBody), &journal) != nil {
		return "", true, errors.New("待恢复记录无效")
	}
	var command nativedata.RelayKeyCommand
	if json.Unmarshal([]byte(journal.CommandBody), &command) != nil {
		return "", true, errors.New("待恢复命令无效")
	}
	if records[0].Key != "native-relay-key:"+actor+":"+command.CommandID {
		return "", true, nil
	}
	return journal.CommandBody, true, nil
}

// The parent row serializes reservations across workers and actors. Reserve
// before revealing a supplier key: a crash must lead to recovery, not a retry.
func (r *NativeKeys) ReserveRelayKey(ctx context.Context, downstreamID uint, actor, body string, command nativedata.RelayKeyCommand) error {
	return relayKeyTransaction(ctx, r.db, func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var parent Downstream
		if err := query.First(&parent, downstreamID).Error; err != nil {
			return err
		}
		if !parent.Enabled {
			return errors.New("下游已停用")
		}
		repo := NewNativeKeys(tx)
		if saved, err := repo.RelayKeyReceipt(ctx, downstreamID, actor, body, command); err != nil {
			return err
		} else if saved != nil {
			return errors.New("原命令必须恢复，不能重复执行")
		}
		if _, pending, err := repo.PendingRelayKey(ctx, downstreamID, command.ChannelID, actor); err != nil {
			return err
		} else if pending {
			return errors.New("该渠道存在待恢复命令")
		}
		var binding DownstreamKeyBinding
		bindingQuery := tx
		if tx.Dialector.Name() != "sqlite" {
			bindingQuery = bindingQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		bindingErr := bindingQuery.Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, command.ChannelID).First(&binding).Error
		if bindingErr != nil && !errors.Is(bindingErr, gorm.ErrRecordNotFound) {
			return bindingErr
		}
		if (command.BindingVersion == "" && bindingErr == nil) || (command.BindingVersion != "" && (bindingErr != nil || NativeRelayBindingVersion(binding) != command.BindingVersion || command.ReplaceDigest != "")) {
			return errors.New("旧绑定已变化，请重新确认")
		}
		eligible, err := repo.RelayKeyEligible(ctx, downstreamID, command.ChannelID, command.UpstreamChannelID, command.UpstreamKeyID)
		if err != nil {
			return err
		}
		if !eligible {
			return errors.New("探测专用或已绑定其他渠道的 Key 不可使用")
		}
		inventoryQuery := tx
		if tx.Dialector.Name() != "sqlite" {
			inventoryQuery = inventoryQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var inventory NativeKeyInventory
		if err := inventoryQuery.First(&inventory, command.CandidateID).Error; err != nil {
			return err
		}
		var account Channel
		accountQuery := tx.Select("id", "name", "type", "site_url", "relay_urls", "username", "credential_mode", "password_cipher")
		if tx.Dialector.Name() != "sqlite" {
			accountQuery = accountQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := accountQuery.First(&account, inventory.ChannelID).Error; err != nil {
			return err
		}
		// The account row serializes probe reservations with business commands.
		// Recheck after acquiring it, before revealing or reserving the key.
		if reserved, err := NewHealth(tx).IsProbeKeyReserved(account.ID, inventory.KeyID); err != nil || reserved {
			if err != nil {
				return err
			}
			return errors.New("该密钥已保留为探测专用")
		}
		if inventory.ChannelID != command.UpstreamChannelID || inventory.KeyID != command.UpstreamKeyID || inventory.Epoch != command.Epoch || !inventory.ValidUntil.After(time.Now()) || !command.ExpiresAt.After(time.Now()) || !inventory.MetadataReady || inventory.AccountVersion != NativeAccountVersion(&account) || NativeRelayInventoryVersion(inventory) != command.InventoryVersion || !NativeRelayEndpointAllowed(&account, command.Endpoint) {
			return errors.New("上游记录已变化")
		}
		journal := NativeRelayKeyJournal{CommandBody: body}
		if command.BindingVersion != "" {
			journal.BindingGroups = binding.DownstreamGroups
			journal.Binding = &DownstreamKeyBinding{ID: binding.ID, DownstreamID: downstreamID, DownstreamChannelID: command.ChannelID, DownstreamChannelName: binding.DownstreamChannelName, DownstreamGroups: binding.DownstreamGroups, DownstreamPriority: binding.DownstreamPriority, DownstreamWeight: binding.DownstreamWeight, UpstreamChannelID: account.ID, UpstreamChannelName: account.Name, UpstreamKeyID: inventory.KeyID, UpstreamKeyName: inventory.KeyName, UpstreamKeyStatus: "unknown", UpstreamKeyGroup: inventory.GroupName, UpstreamRatio: inventory.Ratio, CreatedAt: binding.CreatedAt}
		}
		raw, err := json.Marshal(journal)
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		return relayKeyWrite(SaveExternalAPIIdempotency(tx, &ExternalAPIIdempotencyRecord{ClientID: 0, Key: "native-relay-key:" + actor + ":" + command.CommandID, Method: "POST", Path: fmt.Sprintf("native-relay-key/%d/%d", downstreamID, command.ChannelID), BodyHash: externalAPIIdempotencyKeyHash(body), Status: 202, ResponseBody: string(raw), CreatedAt: now, ExpiresAt: now.Add(7 * 24 * time.Hour)}))
	})
}

func (r *NativeKeys) FinishRelayKey(ctx context.Context, downstreamID uint, actor, body string, command nativedata.RelayKeyCommand, result *nativedata.RelayKeyResult) error {
	if result == nil || result.CommandID != command.CommandID {
		return errors.New("回执不匹配原命令")
	}
	return relayKeyTransaction(ctx, r.db, func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var parent Downstream
		if err := query.First(&parent, downstreamID).Error; err != nil {
			return err
		}
		saved, err := NewNativeKeys(tx).RelayKeyReceipt(ctx, downstreamID, actor, body, command)
		if err != nil {
			return err
		}
		if saved == nil {
			return errors.New("原命令记录不存在")
		}
		if saved.Result != nil {
			return nil
		}
		if result.Committed && saved.Binding != nil {
			if !result.Verified {
				return errors.New("当前渠道尚未核对，旧绑定不能更新，请恢复原命令")
			}
			var current DownstreamKeyBinding
			bindingQuery := tx
			if tx.Dialector.Name() != "sqlite" {
				bindingQuery = bindingQuery.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			if err := bindingQuery.Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, command.ChannelID).First(&current).Error; err != nil {
				return err
			}
			if NativeRelayBindingVersion(current) != command.BindingVersion {
				return errors.New("旧绑定已被其他操作修改，原命令尚未完成")
			}
			eligible, err := NewNativeKeys(tx).RelayKeyEligible(ctx, downstreamID, command.ChannelID, command.UpstreamChannelID, command.UpstreamKeyID)
			if err != nil {
				return err
			}
			if !eligible {
				return errors.New("目标 Key 已被占用或设置为探测专用，原命令尚未完成")
			}
			saved.Binding.DownstreamGroups = saved.BindingGroups
			if err := tx.Save(saved.Binding).Error; err != nil {
				return relayKeyWrite(err)
			}
		}
		saved.Result = result
		raw, err := json.Marshal(saved)
		if err != nil {
			return err
		}
		updated := tx.Model(&ExternalAPIIdempotencyRecord{}).Where("client_id = ? AND key_hash = ? AND status = ?", 0, externalAPIIdempotencyKeyHash("native-relay-key:"+actor+":"+command.CommandID), 202).Updates(map[string]any{"status": 200, "response_body": string(raw)})
		if updated.Error != nil {
			return relayKeyWrite(updated.Error)
		}
		if updated.RowsAffected != 1 {
			return errors.New("原命令记录已变化")
		}
		detail, err := json.Marshal(map[string]any{"provider": "newapi", "downstream_id": downstreamID, "channel_id": command.ChannelID, "upstream_channel_id": command.UpstreamChannelID, "upstream_key_id": command.UpstreamKeyID, "command_id": command.CommandID, "reason": command.Reason, "committed": result.Committed, "verified": result.Verified})
		if err != nil {
			return err
		}
		outcome := "cancelled"
		if result.Committed {
			outcome = "committed"
		}
		return relayKeyWrite(tx.Create(&AuthAuditLog{ActorUsername: actor, Action: "native.relay_key.replace", TargetType: "downstream_channel", TargetID: fmt.Sprint(command.ChannelID), Result: outcome, DetailJSON: string(detail), CreatedAt: time.Now().UTC()}).Error)
	})
}

type relayKeyWriteBusy struct{ error }

func relayKeyWrite(err error) error {
	var busy *gosqlite.Error
	if errors.As(err, &busy) && (busy.Code() == sqlite3.SQLITE_BUSY || busy.Code() == sqlite3.SQLITE_BUSY_SNAPSHOT) {
		return relayKeyWriteBusy{err}
	}
	return err
}

func relayKeyTransaction(ctx context.Context, db *gorm.DB, operation func(*gorm.DB) error) error {
	db = db.WithContext(ctx)
	_, nested := db.Statement.ConnPool.(gorm.TxCommitter)
	if nested || db.Dialector.Name() != "sqlite" {
		err := db.Transaction(operation)
		if busy, ok := err.(relayKeyWriteBusy); ok {
			return busy.error
		}
		return err
	}

	// A WAL commit can invalidate our read snapshot before the first write.
	// Retry only after a write reports busy and rollback succeeds. Every
	// attempt rechecks the receipt, eligibility and current state.
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err, rollbackErr := relayKeySQLiteTransaction(db, operation)
		busy, retryable := err.(relayKeyWriteBusy)
		if retryable {
			err = busy.error
			// database/sql may already have rolled back on cancellation.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
		}
		if rollbackErr != nil {
			return errors.Join(err, fmt.Errorf("rollback relay key transaction: %w", rollbackErr))
		}
		if !retryable || attempt >= 3 {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond << attempt):
		}
	}
}

func relayKeySQLiteTransaction(db *gorm.DB, operation func(*gorm.DB) error) (error, error) {
	tx := db.Begin()
	if tx.Error != nil {
		return tx.Error, nil
	}
	settled := false
	defer func() {
		if !settled {
			tx.Rollback()
		}
	}()
	if err := operation(tx); err != nil {
		rollbackErr := tx.Rollback().Error
		settled = true
		return err, rollbackErr
	}
	err := tx.Commit().Error
	settled = err == nil
	return err, nil
}
