package storage

import (
	"time"

	"gorm.io/gorm"
)

type MonitorLogs struct{ db *gorm.DB }

func NewMonitorLogs(db *gorm.DB) *MonitorLogs { return &MonitorLogs{db: db} }

func (r *MonitorLogs) Append(l *MonitorLog) error {
	if l.StartedAt.IsZero() {
		l.StartedAt = time.Now()
	}
	if l.FinishedAt.IsZero() {
		l.FinishedAt = time.Now()
	}
	if l.DurationMS == 0 {
		l.DurationMS = l.FinishedAt.Sub(l.StartedAt).Milliseconds()
	}
	return r.db.Create(l).Error
}

// List 倒序拉取监控日志。channelID 为 0 表示不过滤。
func (r *MonitorLogs) List(channelID uint, limit int) ([]MonitorLog, error) {
	return r.list(nil, channelID, limit)
}

func (r *MonitorLogs) ListScoped(ids []uint, channelID uint, limit int) ([]MonitorLog, error) {
	if len(ids) == 0 {
		return []MonitorLog{}, nil
	}
	return r.list(ids, channelID, limit)
}

func (r *MonitorLogs) list(ids []uint, channelID uint, limit int) ([]MonitorLog, error) {
	if limit <= 0 {
		limit = 100
	}
	q := r.db.Order("started_at DESC").Limit(limit)
	if ids != nil {
		q = q.Where("channel_id IN ?", ids)
	}
	if channelID != 0 {
		q = q.Where("channel_id = ?", channelID)
	}
	var list []MonitorLog
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// DeleteBefore 删除 started_at < cutoff 的日志，返回删除行数。
func (r *MonitorLogs) DeleteBefore(cutoff time.Time) (int64, error) {
	res := r.db.Where("started_at < ?", cutoff).Delete(&MonitorLog{})
	return res.RowsAffected, res.Error
}
