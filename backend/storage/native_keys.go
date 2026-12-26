package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// NativeKeyInventory holds only fingerprints of already authorized key reads.
// An inventory entry is scoped to the exact account configuration and epoch.
type NativeKeyInventory struct {
	ID             uint   `gorm:"primaryKey"`
	ChannelID      uint   `gorm:"not null;uniqueIndex:idx_native_inventory"`
	KeyID          int64  `gorm:"not null;uniqueIndex:idx_native_inventory"`
	Epoch          string `gorm:"size:64;not null;uniqueIndex:idx_native_inventory"`
	Fingerprint    string `gorm:"size:64;not null" json:"-"`
	AccountVersion string `gorm:"size:64;not null" json:"-"`
	KeyName        string `gorm:"size:256"`
	GroupName      string `gorm:"size:256"`
	Ratio          float64
	MetadataReady  bool
	Source         string `gorm:"size:32"`
	ObservedAt     time.Time
	ValidUntil     time.Time `gorm:"index"`
	UpdatedAt      time.Time
}

func (NativeKeyInventory) TableName() string { return "native_key_inventory" }

// NativeKeyAssociation is independent of the legacy one-key binding table.
// Retired rows retain the observed relationship, never infer past requests.
type NativeKeyAssociation struct {
	ID                  uint       `gorm:"primaryKey" json:"id"`
	DownstreamID        uint       `gorm:"not null;index:idx_native_association" json:"-"`
	ChannelID           int64      `gorm:"not null;index:idx_native_association" json:"-"`
	Epoch               string     `gorm:"size:64;not null" json:"-"`
	Fingerprint         string     `gorm:"size:64" json:"-"`
	SourceVersion       string     `gorm:"size:64;not null" json:"-"`
	CredentialVersion   string     `gorm:"size:64" json:"-"`
	RechargeMultiplier  *float64   `json:"-"`
	RechargeMode        string     `gorm:"size:16" json:"-"`
	UpstreamChannelID   uint       `json:"upstream_channel_id,omitempty"`
	UpstreamKeyID       int64      `json:"upstream_key_id,omitempty"`
	UpstreamChannelName string     `gorm:"size:128" json:"upstream_channel_name,omitempty"`
	UpstreamKeyName     string     `gorm:"size:256" json:"upstream_key_name,omitempty"`
	GroupName           string     `gorm:"size:256" json:"group_name,omitempty"`
	Ratio               float64    `json:"ratio,omitempty"`
	Active              bool       `json:"active"`
	Reason              string     `gorm:"size:64" json:"reason"`
	ValidFrom           time.Time  `json:"valid_from"`
	ValidUntil          *time.Time `json:"valid_until,omitempty"`
	RetiredAt           *time.Time `gorm:"index:idx_native_association" json:"-"`
	Manual              bool       `gorm:"-" json:"manual,omitempty"`
}

func (NativeKeyAssociation) TableName() string { return "native_key_associations" }

// Inventory expiry is refreshed every 30 minutes. Bind comparisons to
// the credential and terms, not the lifespan or ID of a cache entry.
func (a NativeKeyAssociation) AuditBasis() string {
	if !a.Active || (a.Reason != "matched" && a.Reason != "manual_matched" && a.Reason != nativedata.CostOnly) || a.Epoch == "" || a.Fingerprint == "" ||
		a.DownstreamID == 0 || a.ChannelID <= 0 || a.UpstreamChannelID == 0 || a.UpstreamKeyID <= 0 || a.GroupName == "" || a.Ratio <= 0 {
		return ""
	}
	terms := []any{a.DownstreamID, a.ChannelID, a.UpstreamChannelID, a.UpstreamKeyID, a.Epoch,
		a.Fingerprint, a.CredentialVersion, a.GroupName, a.Ratio, a.RechargeMode, a.RechargeMultiplier}
	if a.Reason == nativedata.CostOnly {
		if !validAlias(a.SourceVersion) || !validAlias(a.CredentialVersion) || !validAlias(a.Epoch) || !validAlias(a.Fingerprint) {
			return ""
		}
		terms = append(terms, a.Reason, a.SourceVersion)
	}
	raw, err := json.Marshal(terms)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type NativeKeys struct{ db *gorm.DB }

func (r *NativeKeys) Current(ctx context.Context, downstreamID uint, channelID int64) ([]NativeKeyAssociation, error) {
	var rows []NativeKeyAssociation
	err := r.db.WithContext(ctx).Where("downstream_id = ? AND channel_id = ? AND retired_at IS NULL", downstreamID, channelID).Order("id ASC").Find(&rows).Error
	return rows, err
}

// SQL diagnostics must not print fingerprints or encrypted account material.
func NewNativeKeys(db *gorm.DB) *NativeKeys {
	return &NativeKeys{db: db.Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)})}
}

func (r *NativeKeys) Account(ctx context.Context, id uint) (*Channel, error) {
	var out Channel
	err := r.db.WithContext(ctx).Select("id", "name", "type", "site_url", "relay_urls", "username", "credential_mode", "password_cipher", "recharge_multiplier", "recharge_multiplier_mode").First(&out, id).Error
	return &out, err
}

// AccountVersion prevents a changed URL/login identity from reusing inventory.
func NativeAccountVersion(c *Channel) string {
	identity := string(c.Type) + "\x00" + c.SiteURL + "\x00" + c.Username + "\x00" + string(c.CredentialMode) + "\x00" + c.PasswordCipher
	// Preserve existing account versions until a relay mapping is configured.
	if len(c.RelayURLs) > 0 {
		mapping, _ := json.Marshal(c.RelayURLs)
		identity += "\x00relay_urls:" + string(mapping)
	}
	sum := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(sum[:])
}

// NativeRelayEndpoints is an identity allowlist, never a management I/O target.
// Paths remain significant; neither DNS aliases nor redirects imply ownership.
func NativeRelayEndpoints(c *Channel) []string {
	endpoints := []string{}
	for _, raw := range append([]string{c.SiteURL}, c.RelayURLs...) {
		endpoint := nativedata.RelayEndpoint(raw)
		if endpoint != "" && !slices.Contains(endpoints, endpoint) {
			endpoints = append(endpoints, endpoint)
		}
	}
	return endpoints
}

func NativeRelayEndpointAllowed(c *Channel, raw string) bool {
	endpoint := nativedata.RelayEndpoint(raw)
	return endpoint != "" && slices.Contains(NativeRelayEndpoints(c), endpoint)
}

func (r *NativeKeys) Observe(ctx context.Context, item *NativeKeyInventory) error {
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "channel_id"}, {Name: "key_id"}, {Name: "epoch"}},
		DoUpdates: clause.AssignmentColumns([]string{"fingerprint", "account_version", "key_name", "group_name", "ratio", "metadata_ready", "source", "observed_at", "valid_until", "updated_at"}),
	}).Create(item).Error
}

func (r *NativeKeys) Find(ctx context.Context, channelID uint, keyID int64, epoch string) (*NativeKeyInventory, error) {
	var out NativeKeyInventory
	err := r.db.WithContext(ctx).Where("channel_id = ? AND key_id = ? AND epoch = ?", channelID, keyID, epoch).First(&out).Error
	return &out, err
}
func (r *NativeKeys) Invalidate(channelID uint, keyID int64) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		now := time.Now().UTC()
		inventory := tx.Model(&NativeKeyInventory{}).Where("channel_id = ?", channelID)
		intervals := tx.Model(&NativeKeyAssociation{}).Where("upstream_channel_id = ? AND retired_at IS NULL AND reason = ?", channelID, nativedata.CostOnly)
		if keyID > 0 {
			inventory = inventory.Where("key_id = ?", keyID)
			intervals = intervals.Where("upstream_key_id = ?", keyID)
		}
		if err := inventory.Update("valid_until", now).Error; err != nil {
			return err
		}
		// Do not leave a revoked observation usable until the next poll.
		return intervals.Update("retired_at", now).Error
	})
}
func (r *NativeKeys) Candidates(ctx context.Context, epoch string) ([]NativeKeyInventory, error) {
	var out []NativeKeyInventory
	err := r.db.WithContext(ctx).Where("epoch = ? AND valid_until > ? AND metadata_ready = ?", epoch, time.Now().UTC(), true).Order("id ASC").Limit(501).Find(&out).Error
	return out, err
}

// Replace records changes atomically; repeat reads preserve IDs and intervals.
// Caller serializes a worker's reconciliations, without locking gateway rows.
func (r *NativeKeys) Replace(ctx context.Context, downstreamID uint, channelID int64, rows []NativeKeyAssociation, expected ...[]NativeKeyAssociation) ([]NativeKeyAssociation, error) {
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var parent Downstream
		if err := query.First(&parent, downstreamID).Error; err != nil {
			return err
		}
		// A key may have been revoked or changed during the socket call.
		// Serialize this verification with Invalidate before opening an interval.
		for _, row := range rows {
			if row.Reason != nativedata.CostOnly {
				continue
			}
			var fresh NativeKeyInventory
			check := tx.Where("channel_id = ? AND key_id = ? AND epoch = ?", row.UpstreamChannelID, row.UpstreamKeyID, row.Epoch)
			if tx.Dialector.Name() != "sqlite" {
				check = check.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			if err := check.First(&fresh).Error; err != nil {
				return err
			}
			if !fresh.MetadataReady || !fresh.ValidUntil.After(time.Now()) || row.ValidUntil == nil || fresh.ValidUntil.Before(*row.ValidUntil) ||
				fresh.Fingerprint != row.Fingerprint || fresh.AccountVersion != row.SourceVersion || fresh.GroupName != row.GroupName || fresh.Ratio != row.Ratio {
				return errors.New("cost inventory changed during matching")
			}
		}
		var current []NativeKeyAssociation
		if err := tx.Where("downstream_id = ? AND channel_id = ? AND retired_at IS NULL", downstreamID, channelID).Order("id ASC").Find(&current).Error; err != nil {
			return err
		}
		if len(expected) == 1 {
			if !reflect.DeepEqual(expected[0], current) {
				return errors.New("关联记录已变化，请重新读取")
			}
		}
		same := len(current) == len(rows)
		for i := range current {
			if !same {
				break
			}
			a, b := current[i], rows[i]
			untilSame := a.ValidUntil == nil && b.ValidUntil == nil || a.ValidUntil != nil && b.ValidUntil != nil && a.ValidUntil.Equal(*b.ValidUntil)
			if a.Epoch != b.Epoch || a.Fingerprint != b.Fingerprint || a.SourceVersion != b.SourceVersion || a.CredentialVersion != b.CredentialVersion || !equalFloatPtr(a.RechargeMultiplier, b.RechargeMultiplier) || a.RechargeMode != b.RechargeMode || a.Reason != b.Reason || a.Active != b.Active || a.UpstreamChannelID != b.UpstreamChannelID || a.UpstreamKeyID != b.UpstreamKeyID || a.UpstreamChannelName != b.UpstreamChannelName || a.UpstreamKeyName != b.UpstreamKeyName || a.GroupName != b.GroupName || a.Ratio != b.Ratio || !untilSame {
				same = false
			}
		}
		if same {
			rows = current
			return nil
		}
		now := time.Now().UTC()
		if err := tx.Model(&NativeKeyAssociation{}).Where("downstream_id = ? AND channel_id = ? AND retired_at IS NULL", downstreamID, channelID).Update("retired_at", now).Error; err != nil {
			return err
		}
		for i := range rows {
			rows[i].ID = 0
			rows[i].RetiredAt = nil
			rows[i].DownstreamID = downstreamID
			rows[i].ChannelID = channelID
			rows[i].ValidFrom = now
		}
		if len(rows) == 0 {
			return nil
		}
		return tx.Create(&rows).Error
	})
	return rows, err
}

type NativeAssociationResult struct {
	CommandID     string `json:"command_id"`
	AssociationID uint   `json:"association_id"`
	Replayed      bool   `json:"replayed"`
}

func (r *NativeKeys) ManualReceipt(ctx context.Context, actor string, downstreamID uint, channelID int64, commandID, body string) (*NativeAssociationResult, error) {
	key := "native-association:" + actor + ":" + commandID
	var record ExternalAPIIdempotencyRecord
	err := r.db.WithContext(ctx).Where("client_id = ? AND key_hash = ?", 0, externalAPIIdempotencyKeyHash(key)).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if record.Key != key || record.BodyHash != externalAPIIdempotencyKeyHash(body) || record.Path != fmt.Sprintf("native-association/%d/%d", downstreamID, channelID) || record.Status != 200 {
		return nil, errors.New("原确认命令或目标不能改变")
	}
	var result NativeAssociationResult
	if json.Unmarshal([]byte(record.ResponseBody), &result) != nil || result.CommandID != commandID {
		return nil, errors.New("确认回执无效")
	}
	result.Replayed = true
	return &result, nil
}

// The association interval, human audit and durable receipt commit together.
// A replay returns only this receipt; it never restores an old relationship.
func (r *NativeKeys) Confirm(ctx context.Context, downstreamID uint, channelID int64, original, rows []NativeKeyAssociation, actor, commandID, body, reason, operation string, targetID uint, inventory *NativeKeyInventory) (*NativeAssociationResult, error) {
	var result *NativeAssociationResult
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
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
		saved, err := repo.ManualReceipt(ctx, actor, downstreamID, channelID, commandID, body)
		if err != nil {
			return err
		}
		if saved != nil {
			result = saved
			return nil
		}
		var count int64
		if err := tx.Model(&DownstreamKeyBinding{}).Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, channelID).Count(&count).Error; err != nil {
			return err
		}
		if count != 0 {
			return errors.New("已有旧绑定，不能覆盖")
		}
		if len(rows) != len(original) {
			return errors.New("关联记录已变化")
		}
		if inventory != nil {
			var fresh NativeKeyInventory
			query := tx
			if tx.Dialector.Name() != "sqlite" {
				query = query.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			if err := query.First(&fresh, inventory.ID).Error; err != nil {
				return err
			}
			var account Channel
			accountQuery := tx.Select("id", "name", "type", "site_url", "relay_urls", "username", "credential_mode", "password_cipher")
			if tx.Dialector.Name() != "sqlite" {
				accountQuery = accountQuery.Clauses(clause.Locking{Strength: "UPDATE"})
			}
			if err := accountQuery.First(&account, fresh.ChannelID).Error; err != nil {
				return err
			}
			if !reflect.DeepEqual(fresh, *inventory) || !fresh.ValidUntil.After(time.Now().UTC()) || !fresh.MetadataReady || NativeAccountVersion(&account) != fresh.AccountVersion {
				return errors.New("上游密钥记录已变化，请重新读取")
			}
		}
		updated, err := repo.Replace(ctx, downstreamID, channelID, rows, original)
		if err != nil {
			return err
		}
		result = &NativeAssociationResult{CommandID: commandID}
		var owner uint
		for i, row := range original {
			if row.ID == targetID {
				result.AssociationID = updated[i].ID
				owner = updated[i].UpstreamChannelID
			}
		}
		if result.AssociationID == 0 {
			return errors.New("关联记录已变化")
		}
		now := time.Now().UTC()
		detail, err := json.Marshal(map[string]any{"provider": "newapi", "actor": actor, "downstream_id": downstreamID, "downstream_channel_id": channelID, "association_id": result.AssociationID, "previous_association_id": targetID, "upstream_channel_id": owner, "reason": reason, "command_id": commandID})
		if err != nil {
			return err
		}
		if err = tx.Create(&AuthAuditLog{ActorUsername: actor, Action: "native.association." + operation, TargetType: "downstream_channel", TargetID: fmt.Sprint(channelID), Result: "success", DetailJSON: string(detail), CreatedAt: now}).Error; err != nil {
			return err
		}
		encoded, err := json.Marshal(result)
		if err != nil {
			return err
		}
		return SaveExternalAPIIdempotency(tx, &ExternalAPIIdempotencyRecord{ClientID: 0, Key: "native-association:" + actor + ":" + commandID, Method: "POST", Path: fmt.Sprintf("native-association/%d/%d", downstreamID, channelID), BodyHash: externalAPIIdempotencyKeyHash(body), Status: 200, ResponseBody: string(encoded), CreatedAt: now, ExpiresAt: now.Add(7 * 24 * time.Hour)})
	})
	return result, err
}

func NativeInventoryVersion(item NativeKeyInventory) string {
	sum := sha256.Sum256([]byte(strconv.FormatUint(uint64(item.ID), 10) + "\x00" + item.AccountVersion + "\x00" + item.UpdatedAt.UTC().Format(time.RFC3339Nano)))
	return hex.EncodeToString(sum[:])
}
