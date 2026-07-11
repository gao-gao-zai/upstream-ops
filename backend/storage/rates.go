package storage

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
)

type Rates struct{ db *gorm.DB }

type RateScope string

const (
	RateScopeAll     RateScope = "all"
	RateScopeWithKey RateScope = "with_key"
	RateScopeBound   RateScope = "bound"
)

func ParseRateScope(value string) (RateScope, error) {
	switch RateScope(strings.TrimSpace(value)) {
	case "", RateScopeAll:
		return RateScopeAll, nil
	case RateScopeWithKey:
		return RateScopeWithKey, nil
	case RateScopeBound:
		return RateScopeBound, nil
	default:
		return "", errors.New("invalid rate scope")
	}
}

type DownstreamBindingRef struct {
	ChannelID   int64    `json:"downstream_channel_id"`
	ChannelName string   `json:"downstream_channel_name"`
	Groups      []string `json:"groups"`
}

type RateGroupView struct {
	RateSnapshot
	UpstreamName string                 `json:"upstream_name"`
	UpstreamType string                 `json:"upstream_type"`
	Bindings     []DownstreamBindingRef `json:"bindings"`
}

type RateChangeView struct {
	RateChangeLog
	InitialRatio *float64               `json:"initial_ratio,omitempty"`
	CurrentRatio *float64               `json:"current_ratio,omitempty"`
	KeyCount     int                    `json:"key_count"`
	UpstreamName string                 `json:"upstream_name"`
	UpstreamType string                 `json:"upstream_type"`
	Bindings     []DownstreamBindingRef `json:"bindings"`
}

func NewRates(db *gorm.DB) *Rates { return &Rates{db: db} }

var trendNow = time.Now
var trendLocation = loadTrendLocation()

func loadTrendLocation() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.FixedZone("Asia/Shanghai", 8*60*60)
	}
	return loc
}

// ListByChannel 返回渠道当前所有倍率快照。
func (r *Rates) ListByChannel(channelID uint) ([]RateSnapshot, error) {
	var list []RateSnapshot
	if err := r.db.Where("channel_id = ?", channelID).Order("model_name ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// Upsert 更新或插入倍率快照，返回此前的记录（若有），调用方据此判断是否变化。
func (r *Rates) Upsert(snapshot *RateSnapshot) (*RateSnapshot, error) {
	var prev RateSnapshot
	err := r.db.
		Where("channel_id = ? AND model_name = ?", snapshot.ChannelID, snapshot.ModelName).
		First(&prev).Error
	switch {
	case err == nil:
		if prev.InitialRatio == nil {
			initial := prev.Ratio
			prev.InitialRatio = &initial
		}
		old := prev
		prev.Ratio = snapshot.Ratio
		prev.CompletionRatio = snapshot.CompletionRatio
		prev.Description = snapshot.Description
		prev.LastSeenAt = snapshot.LastSeenAt
		if err := r.db.Save(&prev).Error; err != nil {
			return nil, err
		}
		return &old, nil
	case err == gorm.ErrRecordNotFound:
		if snapshot.InitialRatio == nil {
			initial := snapshot.Ratio
			snapshot.InitialRatio = &initial
		}
		snapshot.FirstSeenAt = snapshot.LastSeenAt
		if err := r.db.Create(snapshot).Error; err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, err
	}
}

// ReplaceKeyCounts updates the current key presence for all known groups of a
// channel. It is called only after a complete upstream key listing succeeds.
func (r *Rates) ReplaceKeyCounts(channelID uint, counts map[string]int) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&RateSnapshot{}).Where("channel_id = ?", channelID).
			Update("key_count", 0).Error; err != nil {
			return err
		}
		for group, count := range counts {
			if err := tx.Model(&RateSnapshot{}).
				Where("channel_id = ? AND model_name = ?", channelID, group).
				Update("key_count", count).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func applyRateScope(q *gorm.DB, scope RateScope, channelExpr, groupExpr string) *gorm.DB {
	switch scope {
	case RateScopeWithKey:
		return q.Where("EXISTS (SELECT 1 FROM rate_snapshots rs_scope WHERE rs_scope.channel_id = " + channelExpr + " AND rs_scope.model_name = " + groupExpr + " AND rs_scope.key_count > 0)")
	case RateScopeBound:
		return q.Where("EXISTS (SELECT 1 FROM downstream_channel_bindings db_scope WHERE db_scope.channel_id = "+channelExpr+" AND db_scope.group_name = "+groupExpr+" AND db_scope.active = ?)", true)
	default:
		return q
	}
}

func (r *Rates) ListRateGroups(scope RateScope) ([]RateGroupView, error) {
	var snapshots []RateSnapshot
	q := applyRateScope(r.db.Model(&RateSnapshot{}), scope, "rate_snapshots.channel_id", "rate_snapshots.model_name")
	if err := q.Order("channel_id ASC, model_name ASC").Find(&snapshots).Error; err != nil {
		return nil, err
	}
	channels, bindings, err := r.loadRateContext(snapshotsToKeys(snapshots))
	if err != nil {
		return nil, err
	}
	out := make([]RateGroupView, 0, len(snapshots))
	for _, snapshot := range snapshots {
		channel := channels[snapshot.ChannelID]
		groupBindings := bindings[rateContextKey{snapshot.ChannelID, snapshot.ModelName}]
		if groupBindings == nil {
			groupBindings = make([]DownstreamBindingRef, 0)
		}
		out = append(out, RateGroupView{
			RateSnapshot: snapshot,
			UpstreamName: channel.Name,
			UpstreamType: string(channel.Type),
			Bindings:     groupBindings,
		})
	}
	return out, nil
}

func (r *Rates) AppendChange(log *RateChangeLog) error {
	if log.ChangedAt.IsZero() {
		log.ChangedAt = time.Now()
	}
	return r.db.Create(log).Error
}

func (r *Rates) DeleteSnapshot(channelID uint, modelName string) error {
	return r.db.Where("channel_id = ? AND model_name = ?", channelID, modelName).Delete(&RateSnapshot{}).Error
}

// ListChanges 倒序拉取倍率变化日志。channelID 为 0 表示不过滤。
func (r *Rates) ListChanges(channelID uint, limit int) ([]RateChangeLog, error) {
	if limit <= 0 {
		limit = 50
	}
	q := r.db.Model(&RateChangeLog{}).Order("changed_at DESC").Limit(limit)
	if channelID != 0 {
		q = q.Where("channel_id = ?", channelID)
	}
	var list []RateChangeLog
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *Rates) ListChangesPage(channelID uint, page, pageSize int) ([]RateChangeLog, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}

	q := r.db.Model(&RateChangeLog{})
	if channelID != 0 {
		q = q.Where("channel_id = ?", channelID)
	}

	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	var list []RateChangeLog
	if err := q.Order("changed_at DESC").
		Offset((page - 1) * pageSize).
		Limit(pageSize).
		Find(&list).Error; err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

func (r *Rates) ListChangeViewsPage(channelID uint, scope RateScope, page, pageSize int) ([]RateChangeView, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}

	q := r.db.Model(&RateChangeLog{})
	if channelID != 0 {
		q = q.Where("rate_change_logs.channel_id = ?", channelID)
	}
	q = applyRateScope(q, scope, "rate_change_logs.channel_id", "rate_change_logs.model_name")
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var logs []RateChangeLog
	if err := q.Order("changed_at DESC, id DESC").
		Offset((page - 1) * pageSize).Limit(pageSize).Find(&logs).Error; err != nil {
		return nil, 0, err
	}
	keys := changesToKeys(logs)
	channels, bindings, err := r.loadRateContext(keys)
	if err != nil {
		return nil, 0, err
	}
	snapshots, err := r.loadSnapshots(keys)
	if err != nil {
		return nil, 0, err
	}
	out := make([]RateChangeView, 0, len(logs))
	for _, log := range logs {
		key := rateContextKey{log.ChannelID, log.ModelName}
		channel := channels[log.ChannelID]
		snapshot := snapshots[key]
		changeBindings := bindings[key]
		if changeBindings == nil {
			changeBindings = make([]DownstreamBindingRef, 0)
		}
		view := RateChangeView{
			RateChangeLog: log,
			InitialRatio:  log.InitialRatio,
			UpstreamName:  channel.Name,
			UpstreamType:  string(channel.Type),
			Bindings:      changeBindings,
		}
		if snapshot.ID != 0 {
			view.InitialRatio = snapshot.InitialRatio
			current := snapshot.Ratio
			view.CurrentRatio = &current
			view.KeyCount = snapshot.KeyCount
		}
		if view.InitialRatio == nil && log.OldRatio != nil {
			initial := *log.OldRatio
			view.InitialRatio = &initial
		}
		out = append(out, view)
	}
	return out, total, nil
}

type rateContextKey struct {
	ChannelID uint
	GroupName string
}

func snapshotsToKeys(items []RateSnapshot) []rateContextKey {
	out := make([]rateContextKey, 0, len(items))
	for _, item := range items {
		out = append(out, rateContextKey{item.ChannelID, item.ModelName})
	}
	return out
}

func changesToKeys(items []RateChangeLog) []rateContextKey {
	out := make([]rateContextKey, 0, len(items))
	for _, item := range items {
		out = append(out, rateContextKey{item.ChannelID, item.ModelName})
	}
	return out
}

func (r *Rates) loadRateContext(keys []rateContextKey) (map[uint]Channel, map[rateContextKey][]DownstreamBindingRef, error) {
	channels := make(map[uint]Channel)
	bindings := make(map[rateContextKey][]DownstreamBindingRef)
	if len(keys) == 0 {
		return channels, bindings, nil
	}
	channelIDs := make([]uint, 0, len(keys))
	seenChannels := make(map[uint]struct{})
	for _, key := range keys {
		if _, ok := seenChannels[key.ChannelID]; !ok {
			seenChannels[key.ChannelID] = struct{}{}
			channelIDs = append(channelIDs, key.ChannelID)
		}
	}
	var channelRows []Channel
	if err := r.db.Where("id IN ?", channelIDs).Find(&channelRows).Error; err != nil {
		return nil, nil, err
	}
	for _, channel := range channelRows {
		channels[channel.ID] = channel
	}
	var bindingRows []DownstreamChannelBinding
	if err := r.db.Where("channel_id IN ? AND active = ?", channelIDs, true).
		Order("downstream_channel_name ASC").Find(&bindingRows).Error; err != nil {
		return nil, nil, err
	}
	for _, binding := range bindingRows {
		var groups []string
		if strings.TrimSpace(binding.DownstreamGroups) != "" {
			_ = json.Unmarshal([]byte(binding.DownstreamGroups), &groups)
		}
		key := rateContextKey{binding.ChannelID, binding.GroupName}
		bindings[key] = append(bindings[key], DownstreamBindingRef{
			ChannelID:   binding.DownstreamChannelID,
			ChannelName: binding.DownstreamChannelName,
			Groups:      groups,
		})
	}
	return channels, bindings, nil
}

func (r *Rates) loadSnapshots(keys []rateContextKey) (map[rateContextKey]RateSnapshot, error) {
	out := make(map[rateContextKey]RateSnapshot)
	if len(keys) == 0 {
		return out, nil
	}
	channelIDs := make([]uint, 0, len(keys))
	seen := make(map[uint]struct{})
	for _, key := range keys {
		if _, ok := seen[key.ChannelID]; !ok {
			seen[key.ChannelID] = struct{}{}
			channelIDs = append(channelIDs, key.ChannelID)
		}
	}
	var snapshots []RateSnapshot
	if err := r.db.Where("channel_id IN ?", channelIDs).Find(&snapshots).Error; err != nil {
		return nil, err
	}
	for _, snapshot := range snapshots {
		out[rateContextKey{snapshot.ChannelID, snapshot.ModelName}] = snapshot
	}
	return out, nil
}

func (r *Rates) AppendBalance(s *BalanceSnapshot) error {
	if s.SampledAt.IsZero() {
		s.SampledAt = time.Now()
	}
	return r.db.Create(s).Error
}

func (r *Rates) AppendCost(s *CostSnapshot) error {
	if s.SampledAt.IsZero() {
		s.SampledAt = time.Now()
	}
	return r.db.Create(s).Error
}

// DeleteBalanceSnapshotsBefore 删除 sampled_at < cutoff 的余额快照，返回删除行数。
func (r *Rates) DeleteBalanceSnapshotsBefore(cutoff time.Time) (int64, error) {
	res := r.db.Where("sampled_at < ?", cutoff).Delete(&BalanceSnapshot{})
	return res.RowsAffected, res.Error
}

// DeleteCostSnapshotsBefore 删除 sampled_at < cutoff 的消费快照，返回删除行数。
func (r *Rates) DeleteCostSnapshotsBefore(cutoff time.Time) (int64, error) {
	res := r.db.Where("sampled_at < ?", cutoff).Delete(&CostSnapshot{})
	return res.RowsAffected, res.Error
}

// BalanceHistory 倒序拉取余额历史。
func (r *Rates) BalanceHistory(channelID uint, limit int) ([]BalanceSnapshot, error) {
	if limit <= 0 {
		limit = 100
	}
	var list []BalanceSnapshot
	if err := r.db.
		Where("channel_id = ?", channelID).
		Order("sampled_at DESC").
		Limit(limit).
		Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// DailyAggregate 一天的聚合余额（所有渠道之和）。
type DailyAggregate struct {
	Day     time.Time `json:"day"`
	Balance float64   `json:"balance"`
}

// DailyCostAggregate 一天的聚合消费（所有渠道之和）。
type DailyCostAggregate struct {
	Day  time.Time `json:"day"`
	Cost float64   `json:"cost"`
}

// AggregateBalanceTrend 取最近 N 天的"日内最后一次余额"按渠道之和，作为总余额趋势。
//
// 实现：对每个 (channel_id, day) 取该天最后一次 BalanceSnapshot 的余额，再按 day 求和，
// 然后补齐窗口内缺失的日期。窗口内完全没有采样时返回空数组。
func (r *Rates) AggregateBalanceTrend(days int) ([]DailyAggregate, error) {
	if days <= 0 {
		days = 7
	}
	today := dayStart(trendNow())
	since := today.AddDate(0, 0, -(days - 1))

	var snapshots []BalanceSnapshot
	if err := r.db.
		Where("sampled_at >= ?", since).
		Order("sampled_at ASC").
		Find(&snapshots).Error; err != nil {
		return nil, err
	}
	if len(snapshots) == 0 {
		return []DailyAggregate{}, nil
	}

	type key struct {
		ChannelID uint
		Day       time.Time
	}

	latest := make(map[key]BalanceSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		day := dayStart(snapshot.SampledAt)
		latest[key{ChannelID: snapshot.ChannelID, Day: day}] = snapshot
	}

	byDay := make(map[string]float64, days)
	for _, snapshot := range latest {
		day := dayStart(snapshot.SampledAt)
		byDay[dayKey(day)] += snapshot.Balance
	}

	out := make([]DailyAggregate, 0, days)
	for day := since; !day.After(today); day = day.AddDate(0, 0, 1) {
		out = append(out, DailyAggregate{Day: day, Balance: byDay[dayKey(day)]})
	}
	return out, nil
}

// AggregateCostTrend 取最近 N 天的"日内最后一次今日消费"按渠道之和，作为总消费趋势。
func (r *Rates) AggregateCostTrend(days int) ([]DailyCostAggregate, error) {
	if days <= 0 {
		days = 7
	}
	today := dayStart(trendNow())
	since := today.AddDate(0, 0, -(days - 1))

	var snapshots []CostSnapshot
	if err := r.db.
		Where("sampled_at >= ?", since).
		Order("sampled_at ASC").
		Find(&snapshots).Error; err != nil {
		return nil, err
	}
	if len(snapshots) == 0 {
		return []DailyCostAggregate{}, nil
	}

	type key struct {
		ChannelID uint
		Day       time.Time
	}

	latest := make(map[key]CostSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		day := dayStart(snapshot.SampledAt)
		latest[key{ChannelID: snapshot.ChannelID, Day: day}] = snapshot
	}

	byDay := make(map[string]float64, days)
	for _, snapshot := range latest {
		day := dayStart(snapshot.SampledAt)
		byDay[dayKey(day)] += snapshot.TodayCost
	}

	out := make([]DailyCostAggregate, 0, days)
	for day := since; !day.After(today); day = day.AddDate(0, 0, 1) {
		out = append(out, DailyCostAggregate{Day: day, Cost: byDay[dayKey(day)]})
	}
	return out, nil
}

func dayStart(t time.Time) time.Time {
	local := t.In(trendLocation)
	y, m, d := local.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, trendLocation)
}

func dayKey(t time.Time) string {
	return t.Format("2006-01-02")
}
