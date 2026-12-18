package storage

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// CatfkOrder is a durable purchase/redeem journal. ActiveChannel is nullable:
// its unique index allows one unfinished purchase per upstream account across
// processes, while completed purchases retain their history. Sensitive delivery
// codes are encrypted and excluded from every API response.
type CatfkOrder struct {
	ID            string      `gorm:"size:36;primaryKey" json:"id"`
	ChannelID     uint        `gorm:"not null;index" json:"channel_id"`
	ActiveChannel *uint       `gorm:"uniqueIndex" json:"-"`
	GoodsKey      string      `gorm:"size:64;not null" json:"goods_key"`
	GoodsName     string      `gorm:"type:text" json:"goods_name"`
	AmountCents   int64       `gorm:"not null" json:"amount_cents"`
	PaymentMethod string      `gorm:"size:32;not null;default:AlipayPc" json:"payment_method"`
	StoreURL      string      `gorm:"size:512" json:"-"`
	Contact       string      `gorm:"size:256" json:"-"`
	AccountSite   string      `gorm:"size:512" json:"-"`
	AccountUser   string      `gorm:"size:256" json:"-"`
	AccountType   ChannelType `gorm:"size:32" json:"-"`
	AccountUserID string      `gorm:"size:128" json:"-"`
	TradeNo       string      `gorm:"size:64;index" json:"trade_no"`
	MerchantOrder *string     `gorm:"size:64;uniqueIndex" json:"-"`
	State         string      `gorm:"size:32;not null" json:"state"`
	CodeCipher    string      `gorm:"type:text" json:"-"`
	CreatedAt     time.Time   `json:"created_at"`
	UpdatedAt     time.Time   `json:"updated_at"`
}

// Merchant order identifiers grant access to delivery, so even SQL error logs
// must not include journal values. API errors retain only non-secret context.
func (r *Channels) catfkDB(ctx context.Context) *gorm.DB {
	return r.db.WithContext(ctx).Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)})
}

func (r *Channels) CatfkOrder(ctx context.Context, channelID uint, id string) (*CatfkOrder, error) {
	var order CatfkOrder
	err := r.catfkDB(ctx).Where("id = ? AND channel_id = ?", id, channelID).First(&order).Error
	return &order, err
}

func (r *Channels) LatestCatfkOrder(ctx context.Context, channelID uint) (*CatfkOrder, error) {
	var order CatfkOrder
	err := r.catfkDB(ctx).Where("channel_id = ?", channelID).Order("created_at DESC").First(&order).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &order, err
}

func (r *Channels) ReserveCatfkOrder(ctx context.Context, account *Channel, order *CatfkOrder) error {
	return r.catfkDB(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		var current Channel
		if err := query.First(&current, account.ID).Error; err != nil {
			return err
		}
		if current.Type != account.Type || current.CredentialMode != account.CredentialMode || current.SiteURL != account.SiteURL || current.Username != account.Username || current.PasswordCipher != account.PasswordCipher || current.CatfkURL != account.CatfkURL || current.CatfkContact != account.CatfkContact {
			return errors.New("upstream account changed; reload before purchasing")
		}
		return tx.Create(order).Error
	})
}

// TransitionCatfkOrder uses compare-and-swap rather than a process-local lock.
// In particular redeeming is never automatically reset after a crash/timeout:
// the upstream may have accepted the code before the response was lost.
func (r *Channels) TransitionCatfkOrder(ctx context.Context, channelID uint, id, from, to string, fields map[string]any) (bool, error) {
	if fields == nil {
		fields = map[string]any{}
	}
	fields["state"] = to
	fields["updated_at"] = time.Now().UTC()
	if to == "completed" {
		fields["active_channel"] = nil
		fields["code_cipher"] = ""
	}
	res := r.catfkDB(ctx).Model(&CatfkOrder{}).Where("id = ? AND channel_id = ? AND state = ?", id, channelID, from).Updates(fields)
	return res.RowsAffected == 1, res.Error
}

func protectCatfkAccount(tx *gorm.DB, account *Channel, deleting bool) error {
	query := tx
	if tx.Dialector.Name() != "sqlite" {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	var current Channel
	if err := query.First(&current, account.ID).Error; err != nil {
		return err
	}
	if !deleting && current.SiteURL == account.SiteURL && current.Type == account.Type && current.Username == account.Username && current.PasswordCipher == account.PasswordCipher && current.CredentialMode == account.CredentialMode && current.CatfkURL == account.CatfkURL && current.CatfkContact == account.CatfkContact {
		return nil
	}
	var count int64
	if err := tx.Model(&CatfkOrder{}).Where("active_channel = ?", account.ID).Count(&count).Error; err != nil {
		return err
	}
	if count != 0 {
		return errors.New("an unfinished Catfk purchase prevents changing or deleting this upstream account")
	}
	return nil
}
