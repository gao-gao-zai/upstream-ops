package storage

import "gorm.io/gorm"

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

func (r *Downstreams) Delete() error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("1 = 1").Delete(&DownstreamChannelBinding{}).Error; err != nil {
			return err
		}
		return tx.Where("1 = 1").Delete(&Downstream{}).Error
	})
}
