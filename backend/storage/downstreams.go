package storage

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Downstreams struct{ db *gorm.DB }

var ErrKeyBindingChanged = errors.New("绑定已变化或尚未检查，请重新读取后确认")

func NewDownstreams(db *gorm.DB) *Downstreams { return &Downstreams{db: db} }

func (r *Downstreams) Get() (*Downstream, error) {
	var item Downstream
	if err := r.db.Order("id ASC").First(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Downstreams) Create(item *Downstream) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var count int64
		if err := tx.Model(&Downstream{}).Count(&count).Error; err != nil {
			return err
		}
		if count > 0 {
			return gorm.ErrDuplicatedKey
		}
		return tx.Create(item).Error
	})
}

func (r *Downstreams) Update(item *Downstream) error { return r.db.Save(item).Error }

func (r *Downstreams) ListTemporaryGroupRatios(downstreamID uint, activeOnly bool) ([]TemporaryGroupRatio, error) {
	list := make([]TemporaryGroupRatio, 0)
	query := r.db.Where("downstream_id = ?", downstreamID)
	if activeOnly {
		query = query.Where("status = ?", "active")
	}
	err := query.Order("group_name ASC").Find(&list).Error
	return list, err
}

func (r *Downstreams) TemporaryGroupRatio(downstreamID uint, group string) (*TemporaryGroupRatio, error) {
	var item TemporaryGroupRatio
	err := r.db.Where("downstream_id = ? AND group_name = ?", downstreamID, group).First(&item).Error
	return &item, err
}

func (r *Downstreams) SaveTemporaryGroupRatio(item *TemporaryGroupRatio) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var current TemporaryGroupRatio
		err := tx.Where("downstream_id = ? AND group_name = ?", item.DownstreamID, item.GroupName).First(&current).Error
		if err == nil {
			item.ID = current.ID
			item.CreatedAt = current.CreatedAt
			return tx.Save(item).Error
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		return tx.Create(item).Error
	})
}

func (r *Downstreams) ListKeyBindings(downstreamID uint) ([]DownstreamKeyBinding, error) {
	var list []DownstreamKeyBinding
	err := r.db.Where("downstream_id = ?", downstreamID).
		Order("downstream_channel_name ASC").Find(&list).Error
	return list, err
}

// Impact previews only need bindings for one supplier key, with a hard bound.
func (r *Downstreams) NativeKeyImpactBindings(ctx context.Context, downstreamID, accountID uint, keyID int64) ([]DownstreamKeyBinding, error) {
	var rows []DownstreamKeyBinding
	err := r.db.WithContext(ctx).Where("downstream_id = ? AND upstream_channel_id = ? AND upstream_key_id = ?", downstreamID, accountID, keyID).Order("id ASC").Limit(10001).Find(&rows).Error
	if err == nil && len(rows) > 10000 {
		err = errors.New("密钥影响绑定超过限制")
	}
	return rows, err
}

func (r *Downstreams) KeyBinding(ctx context.Context, downstreamID uint, channelID int64) (*DownstreamKeyBinding, error) {
	var item DownstreamKeyBinding
	err := r.db.WithContext(ctx).Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, channelID).First(&item).Error
	return &item, err
}

func (r *Downstreams) HasKeyBindingForUpstreamChannel(upstreamChannelID uint) (bool, error) {
	if upstreamChannelID == 0 {
		return false, nil
	}
	var count int64
	err := r.db.Model(&DownstreamKeyBinding{}).
		Where("upstream_channel_id = ?", upstreamChannelID).
		Limit(1).
		Count(&count).Error
	return count > 0, err
}

func (r *Downstreams) FindKeyBindingConflict(downstreamID uint, downstreamChannelID int64, upstreamChannelID uint, upstreamKeyID int64) (*DownstreamKeyBinding, error) {
	var item DownstreamKeyBinding
	err := r.db.Where("downstream_id = ? AND upstream_channel_id = ? AND upstream_key_id = ? AND downstream_channel_id <> ?",
		downstreamID, upstreamChannelID, upstreamKeyID, downstreamChannelID).First(&item).Error
	if err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Downstreams) UpsertKeyBinding(binding *DownstreamKeyBinding) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var parent Downstream
		if err := query.First(&parent, binding.DownstreamID).Error; err != nil {
			return err
		}
		var current DownstreamKeyBinding
		err := tx.Where("downstream_id = ? AND downstream_channel_id = ?", binding.DownstreamID, binding.DownstreamChannelID).
			First(&current).Error
		if err == nil {
			binding.ID = current.ID
			binding.CreatedAt = current.CreatedAt
			return tx.Save(binding).Error
		}
		if err != gorm.ErrRecordNotFound {
			return err
		}
		return tx.Create(binding).Error
	})
}

// BindAvailableKey serializes business use with probe-key reservation before
// invoking the gateway write. A rejected reservation never changes gateway keys.
func (r *Downstreams) BindAvailableKey(ctx context.Context, binding *DownstreamKeyBinding, write func() error) error {
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var account Channel
		if err := query.First(&account, binding.UpstreamChannelID).Error; err != nil {
			return err
		}
		reserved, err := NewHealth(tx).IsProbeKeyReserved(binding.UpstreamChannelID, binding.UpstreamKeyID)
		if err != nil {
			return err
		}
		if reserved {
			return errors.New("该 API Key 已配置为专用探测密钥，不能绑定业务渠道")
		}
		if err := write(); err != nil {
			return err
		}
		return NewDownstreams(tx).UpsertKeyBinding(binding)
	})
}

func (r *Downstreams) UpdateKeyBindingRouting(downstreamID uint, downstreamChannelID int64, groupsJSON string, priority, weight int) error {
	return r.db.Model(&DownstreamKeyBinding{}).
		Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, downstreamChannelID).
		Updates(map[string]any{
			"downstream_groups":   groupsJSON,
			"downstream_priority": priority,
			"downstream_weight":   weight,
		}).Error
}

func (r *Downstreams) DeleteKeyBinding(downstreamID uint, downstreamChannelID int64) error {
	return r.db.Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, downstreamChannelID).
		Delete(&DownstreamKeyBinding{}).Error
}

// DeleteKeyBindingWithAudit removes only the current association. The immutable
// metadata snapshot and existing observations/ownership/cost facts remain intact.
func (r *Downstreams) DeleteKeyBindingWithAudit(ctx context.Context, downstreamID uint, downstreamChannelID int64, expectedVersion, actor string, orphan bool) (bool, error) {
	deleted := false
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var parent Downstream
		if err := query.First(&parent, downstreamID).Error; err != nil {
			return err
		}
		var binding DownstreamKeyBinding
		bindingQuery := tx.Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, downstreamChannelID)
		if tx.Dialector.Name() != "sqlite" {
			bindingQuery = bindingQuery.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := bindingQuery.First(&binding).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil
			}
			return err
		}
		if expectedVersion == "" || NativeRelayBindingVersion(binding) != expectedVersion {
			return ErrKeyBindingChanged
		}
		reason := "manual_unbind"
		if orphan {
			reason = "downstream_channel_deleted"
		}
		detail, err := json.Marshal(map[string]any{
			"reason": reason, "orphan_cleanup": orphan,
			"downstream_id": downstreamID, "downstream_channel_id": downstreamChannelID,
			"binding": binding, "downstream_groups": binding.DownstreamGroups,
			"binding_version": expectedVersion, "supplier_key_deleted": false,
		})
		if err != nil {
			return err
		}
		if err := tx.Create(&AuthAuditLog{
			ActorUsername: actor, Action: "downstream.binding.unbound", TargetType: "downstream_channel",
			TargetID: strconv.FormatInt(downstreamChannelID, 10), Result: "success", DetailJSON: string(detail), CreatedAt: time.Now().UTC(),
		}).Error; err != nil {
			return err
		}
		result := tx.Where("id = ? AND downstream_id = ? AND downstream_channel_id = ?", binding.ID, downstreamID, downstreamChannelID).Delete(&DownstreamKeyBinding{})
		deleted = result.RowsAffected > 0
		return result.Error
	})
	return deleted, err
}

func (r *Downstreams) SetKeyBindingRatioOverride(downstreamID uint, downstreamChannelID int64, ratio *float64, mode string, base *float64) (*DownstreamKeyBinding, error) {
	updates := map[string]any{
		"upstream_ratio_override":      ratio,
		"upstream_ratio_override_mode": mode,
		"upstream_ratio_override_base": base,
	}
	result := r.db.Model(&DownstreamKeyBinding{}).
		Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, downstreamChannelID).
		Updates(updates)
	if result.Error != nil {
		return nil, result.Error
	}
	if result.RowsAffected == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	var binding DownstreamKeyBinding
	if err := r.db.Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, downstreamChannelID).First(&binding).Error; err != nil {
		return nil, err
	}
	return &binding, nil
}

func EffectiveUpstreamRatio(binding DownstreamKeyBinding, current float64) float64 {
	if binding.UpstreamRatioOverride != nil && *binding.UpstreamRatioOverride > 0 {
		return *binding.UpstreamRatioOverride
	}
	if current > 0 {
		return current
	}
	return binding.UpstreamRatio
}

func (r *Downstreams) Delete() error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("1 = 1").Delete(&TemporaryGroupRatio{}).Error; err != nil {
			return err
		}
		if err := tx.Where("1 = 1").Delete(&DownstreamKeyBinding{}).Error; err != nil {
			return err
		}
		if err := tx.Where("1 = 1").Delete(&DownstreamChannelBinding{}).Error; err != nil {
			return err
		}
		return tx.Where("1 = 1").Delete(&Downstream{}).Error
	})
}
