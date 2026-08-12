package storage

import (
	"errors"

	"gorm.io/gorm"
)

type Downstreams struct{ db *gorm.DB }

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
