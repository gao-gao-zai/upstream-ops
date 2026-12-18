package storage

import (
	"context"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
)

// Channels 渠道仓库。
type Channels struct{ db *gorm.DB }

func (r *Channels) ProbeKeyLifecycle() *Health { return NewHealth(r.db) }

func NewChannels(db *gorm.DB) *Channels { return &Channels{db: db} }

// AccountBalanceRecord projects existing collected USD balances only. Never
// load credentials, login parameters, diagnostic errors, or another account.
type AccountBalanceRecord struct {
	ID            uint       `json:"upstream_channel_id"`
	Name          string     `json:"upstream_channel_name"`
	LastBalance   *float64   `json:"last_balance,omitempty"`
	LastBalanceAt *time.Time `json:"last_balance_at,omitempty"`
}

func (r *Channels) AccountBalanceRecords(ctx context.Context, ids []uint) ([]AccountBalanceRecord, error) {
	if len(ids) > 500 {
		return nil, errors.New("account record limit exceeded")
	}
	items := []AccountBalanceRecord{}
	if len(ids) == 0 {
		return items, nil
	}
	err := r.db.WithContext(ctx).Model(&Channel{}).
		Select("id", "name", "last_balance", "last_balance_at").
		Where("id IN ?", ids).Order("id ASC").Scan(&items).Error
	return items, err
}

func (r *Channels) Create(c *Channel) error { return r.db.Create(c).Error }
func (r *Channels) Update(c *Channel) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := protectCatfkAccount(tx, c, false); err != nil {
			return err
		}
		return tx.Save(c).Error
	})
}

// UpdateRefreshedCredential commits only the refresh result for the identity
// that initiated it. A stale refresh cannot overwrite a manual edit or clear.
func (r *Channels) UpdateRefreshedCredential(expected *Channel, cipher string) error {
	if expected == nil || expected.CredentialMode != CredentialModeToken {
		return errors.New("刷新凭据缺少有效的账号身份")
	}
	result := r.db.Model(&Channel{}).Where(
		"id = ? AND password_cipher = ? AND probe_identity_epoch = ? AND type = ? AND site_url = ? AND username = ? AND credential_mode = ?",
		expected.ID, expected.PasswordCipher, expected.ProbeIdentityEpoch, expected.Type, expected.SiteURL, expected.Username, expected.CredentialMode,
	).Update("password_cipher", cipher)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errors.New("上游身份或凭据已变化，已放弃旧刷新结果")
	}
	return nil
}
func (r *Channels) Delete(id uint) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := protectCatfkAccount(tx, &Channel{ID: id}, true); err != nil {
			return err
		}
		var channel Channel
		if err := tx.Select("id", "name").First(&channel, id).Error; err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err := tx.Where("channel_id = ?", id).Delete(&AuthSession{}).Error; err != nil {
			return err
		}
		if err := tx.Where("upstream_channel_id = ?", id).Delete(&DownstreamKeyBinding{}).Error; err != nil {
			return err
		}
		for _, model := range []any{
			&RateSnapshot{},
			&RateChangeLog{},
			&DownstreamChannelBinding{},
			&BalanceSnapshot{},
			&CostSnapshot{},
			&MonitorLog{},
			&NotificationCooldown{},
			&UpstreamAnnouncement{},
		} {
			if err := tx.Where("channel_id = ?", id).Delete(model).Error; err != nil {
				return err
			}
		}
		if err := tx.Where("upstream_channel_id = ?", id).Delete(&NotificationLog{}).Error; err != nil {
			return err
		}
		if channel.Name != "" {
			pattern := "%" + strings.NewReplacer("!", "!!", "%", "!%", "_", "!_").Replace(channel.Name) + "%"
			if err := tx.Where("upstream_channel_id = 0 AND (subject LIKE ? ESCAPE '!' OR body LIKE ? ESCAPE '!')", pattern, pattern).
				Delete(&NotificationLog{}).Error; err != nil {
				return err
			}
		}
		return tx.Delete(&Channel{}, id).Error
	})
}
func (r *Channels) FindByID(id uint) (*Channel, error) {
	var c Channel
	if err := r.db.First(&c, id).Error; err != nil {
		return nil, err
	}
	return &c, nil
}
func (r *Channels) List() ([]Channel, error) {
	var list []Channel
	if err := r.db.Order("sort_order DESC").Order("id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}
func (r *Channels) ListPage(page, pageSize int) ([]Channel, int64, error) {
	return r.listPage(nil, page, pageSize)
}

func (r *Channels) ListScopedPage(ids []uint, page, pageSize int) ([]Channel, int64, error) {
	if len(ids) == 0 {
		return []Channel{}, 0, nil
	}
	return r.listPage(ids, page, pageSize)
}

func (r *Channels) listPage(ids []uint, page, pageSize int) ([]Channel, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 && pageSize != -1 {
		pageSize = 20
	}
	var total int64
	q := r.db.Model(&Channel{})
	if ids != nil {
		q = q.Where("id IN ?", ids)
	}
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var list []Channel
	q = q.Order("sort_order DESC").Order("id ASC")
	if pageSize != -1 {
		q = q.Offset((page - 1) * pageSize).Limit(pageSize)
	}
	if err := q.Find(&list).Error; err != nil {
		return nil, 0, err
	}
	return list, total, nil
}
func (r *Channels) ListMonitorEnabled() ([]Channel, error) {
	var list []Channel
	if err := r.db.Where("monitor_enabled = ?", true).Order("sort_order DESC").Order("id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}
func (r *Channels) UpdateBalance(id uint, balance float64, at any, lastErr string) error {
	return r.db.Model(&Channel{}).Where("id = ?", id).Updates(map[string]any{
		"last_balance":    balance,
		"last_balance_at": at,
		"last_error":      lastErr,
	}).Error
}

func (r *Channels) UpdateCosts(id uint, todayCost float64, totalCost float64) error {
	return r.db.Model(&Channel{}).Where("id = ?", id).Updates(map[string]any{
		"today_cost": todayCost,
		"total_cost": totalCost,
	}).Error
}

// RecordCosts keeps the account card and its daily trend on the same sample.
func (r *Channels) RecordCosts(ctx context.Context, id uint, todayCost, totalCost float64, at time.Time) error {
	if at.IsZero() {
		return errors.New("cost sample requires a reporting timestamp")
	}
	at = at.In(trendLocation)
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Select("id").First(&Channel{}, id).Error; err != nil {
			return err
		}
		if err := NewChannels(tx).UpdateCosts(id, todayCost, totalCost); err != nil {
			return err
		}
		var sampledAt any = at
		if tx.Dialector.Name() == "mysql" {
			// DATETIME has no offset; store the reporting wall clock regardless of
			// the driver's loc setting, matching trendDaySQL's calendar grouping.
			sampledAt = at.Format("2006-01-02 15:04:05.000")
		}
		return tx.Model(&CostSnapshot{}).Create(map[string]any{
			"channel_id": id, "today_cost": todayCost, "sampled_at": sampledAt,
		}).Error
	})
}

func (r *Channels) SetLastError(id uint, msg string) error {
	return r.db.Model(&Channel{}).Where("id = ?", id).Update("last_error", msg).Error
}
