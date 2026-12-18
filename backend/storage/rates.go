package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

type Rates struct {
	db               *gorm.DB
	nativeScope      *NativeReadScope
	currentInventory *NativeReadScope
}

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

type KeyBindingMetadata struct {
	KeyID            int64
	KeyName          string
	KeyStatus        string
	GroupID          *int64
	GroupName        string
	GroupDescription string
	GroupRatio       float64
}

func NewRates(db *gorm.DB) *Rates { return &Rates{db: db} }

// WithCurrentChannels filters current references without deleting history.
func (r *Rates) WithCurrentChannels(downstreamID uint, ids []int64) *Rates {
	copy := *r
	copy.currentInventory = (NativeReadScope{DownstreamID: downstreamID, GatewayIDs: ids}).Copy()
	return &copy
}

func (r *Rates) currentBindings(q *gorm.DB, downstreamColumn, channelColumn string) *gorm.DB {
	if r.currentInventory == nil {
		return q
	}
	return q.Where("("+downstreamColumn+" <> ? OR "+channelColumn+" IN ?)", r.currentInventory.DownstreamID, r.currentInventory.GatewayIDs)
}

var trendNow = time.Now
var trendLocation = loadTrendLocation()

func loadTrendLocation() *time.Location {
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		return time.FixedZone("Asia/Shanghai", 8*60*60)
	}
	return loc
}

func RateMatchesBinding(rate RateSnapshot, binding DownstreamKeyBinding) bool {
	if rate.GroupID != nil && binding.UpstreamGroupID != nil {
		return *rate.GroupID == *binding.UpstreamGroupID
	}
	return rate.ModelName == binding.UpstreamKeyGroup
}

func rateIdentityKey(groupID *int64, name string) string {
	if groupID != nil {
		return "id:" + strconv.FormatInt(*groupID, 10)
	}
	return "name:" + name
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
	adoptedLegacy := false
	var err error
	if snapshot.GroupID != nil {
		err = r.db.Where("channel_id = ? AND group_id = ?", snapshot.ChannelID, *snapshot.GroupID).First(&prev).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			err = r.db.Where("channel_id = ? AND group_id IS NULL AND model_name = ?", snapshot.ChannelID, snapshot.ModelName).First(&prev).Error
			adoptedLegacy = err == nil
		}
	} else {
		err = r.db.Where("channel_id = ? AND group_id IS NULL AND model_name = ?", snapshot.ChannelID, snapshot.ModelName).First(&prev).Error
	}
	switch {
	case err == nil:
		if prev.InitialRatio == nil {
			initial := prev.Ratio
			prev.InitialRatio = &initial
		}
		old := prev
		prev.GroupID = snapshot.GroupID
		prev.ModelName = snapshot.ModelName
		prev.Ratio = snapshot.Ratio
		prev.CompletionRatio = snapshot.CompletionRatio
		prev.Description = snapshot.Description
		prev.LastSeenAt = snapshot.LastSeenAt
		if err := r.db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Save(&prev).Error; err != nil {
				return err
			}
			if adoptedLegacy {
				if err := tx.Model(&RateChangeLog{}).
					Where("channel_id = ? AND group_id IS NULL AND model_name = ?", snapshot.ChannelID, old.ModelName).
					Update("group_id", snapshot.GroupID).Error; err != nil {
					return err
				}
				if snapshot.GroupID != nil {
					if err := backfillSubscriptionGroupRefs(tx, snapshot.ChannelID, *snapshot.GroupID, snapshot.ModelName, []string{old.ModelName, snapshot.ModelName}); err != nil {
						return err
					}
				}
			}
			if snapshot.GroupID != nil && old.ModelName != snapshot.ModelName {
				if err := backfillSubscriptionGroupRefs(tx, snapshot.ChannelID, *snapshot.GroupID, snapshot.ModelName, []string{old.ModelName, snapshot.ModelName}); err != nil {
					return err
				}
			}
			bindingQuery := rateBindingQuery(tx, snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName, old.ModelName)
			if err := bindingQuery.Updates(map[string]any{
				"upstream_group_id":          snapshot.GroupID,
				"upstream_key_group":         snapshot.ModelName,
				"upstream_group_description": snapshot.Description,
				"upstream_ratio":             snapshot.Ratio,
			}).Error; err != nil {
				return err
			}
			if old.Ratio != snapshot.Ratio {
				return rateBindingQuery(tx, snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName, old.ModelName).
					Where("upstream_ratio_override_mode = ?", "until_change").
					Updates(map[string]any{
						"upstream_ratio":               snapshot.Ratio,
						"upstream_ratio_override":      nil,
						"upstream_ratio_override_mode": "",
						"upstream_ratio_override_base": nil,
					}).Error
			}
			return nil
		}); err != nil {
			return nil, err
		}
		return &old, nil
	case err == gorm.ErrRecordNotFound:
		if snapshot.InitialRatio == nil {
			initial := snapshot.Ratio
			snapshot.InitialRatio = &initial
		}
		snapshot.FirstSeenAt = snapshot.LastSeenAt
		if err := r.db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Create(snapshot).Error; err != nil {
				return err
			}
			return rateBindingQuery(tx, snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName).
				Updates(map[string]any{
					"upstream_group_id":          snapshot.GroupID,
					"upstream_key_group":         snapshot.ModelName,
					"upstream_group_description": snapshot.Description,
					"upstream_ratio":             snapshot.Ratio,
				}).Error
		}); err != nil {
			return nil, err
		}
		return nil, nil
	default:
		return nil, err
	}
}

func rateBindingQuery(db *gorm.DB, channelID uint, groupID *int64, names ...string) *gorm.DB {
	query := db.Model(&DownstreamKeyBinding{}).Where("upstream_channel_id = ?", channelID)
	if groupID == nil {
		return query.Where("upstream_group_id IS NULL AND upstream_key_group = ?", firstNonEmpty(names))
	}
	uniqueNames := make([]string, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		uniqueNames = append(uniqueNames, name)
	}
	if len(uniqueNames) == 0 {
		return query.Where("upstream_group_id = ?", *groupID)
	}
	return query.Where("upstream_group_id = ? OR (upstream_group_id IS NULL AND upstream_key_group IN ?)", *groupID, uniqueNames)
}

func firstNonEmpty(values []string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

// ReplaceKeyCounts updates the current key presence for all known groups of a
// channel. It is called only after a complete upstream key listing succeeds.
func (r *Rates) ReplaceKeyCounts(channelID uint, countsByID map[int64]int, countsByName map[string]int) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&RateSnapshot{}).Where("channel_id = ?", channelID).
			Update("key_count", 0).Error; err != nil {
			return err
		}
		for groupID, count := range countsByID {
			if err := tx.Model(&RateSnapshot{}).
				Where("channel_id = ? AND group_id = ?", channelID, groupID).
				Update("key_count", count).Error; err != nil {
				return err
			}
		}
		for group, count := range countsByName {
			if err := tx.Model(&RateSnapshot{}).
				Where("channel_id = ? AND model_name = ?", channelID, group).
				Update("key_count", gorm.Expr("key_count + ?", count)).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *Rates) SyncKeyBindingMetadata(channelID uint, items []KeyBindingMetadata) error {
	if len(items) == 0 {
		return nil
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		for _, item := range items {
			if item.KeyID <= 0 {
				continue
			}
			var currentBindings []DownstreamKeyBinding
			if err := tx.Where("upstream_channel_id = ? AND upstream_key_id = ?", channelID, item.KeyID).
				Find(&currentBindings).Error; err != nil {
				return err
			}
			if item.GroupID != nil {
				names := []string{item.GroupName}
				for _, binding := range currentBindings {
					names = append(names, binding.UpstreamKeyGroup)
				}
				names = uniqueNonEmptyStrings(names)
				if err := adoptGroupIDForExistingData(tx, channelID, *item.GroupID, item.GroupName, names); err != nil {
					return err
				}
			}
			updates := map[string]any{
				"upstream_key_name":          item.KeyName,
				"upstream_key_status":        item.KeyStatus,
				"upstream_group_id":          item.GroupID,
				"upstream_key_group":         item.GroupName,
				"upstream_group_description": item.GroupDescription,
			}
			if item.GroupRatio > 0 {
				updates["upstream_ratio"] = item.GroupRatio
			}
			if err := tx.Model(&DownstreamKeyBinding{}).
				Where("upstream_channel_id = ? AND upstream_key_id = ?", channelID, item.KeyID).
				Updates(updates).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func adoptGroupIDForExistingData(tx *gorm.DB, channelID uint, groupID int64, currentName string, knownNames []string) error {
	var count int64
	if err := tx.Model(&RateSnapshot{}).Where("channel_id = ? AND group_id = ?", channelID, groupID).Count(&count).Error; err != nil {
		return err
	}
	if count == 0 {
		var candidate RateSnapshot
		err := tx.Where("channel_id = ? AND group_id IS NULL AND model_name = ?", channelID, currentName).First(&candidate).Error
		if errors.Is(err, gorm.ErrRecordNotFound) && len(knownNames) > 0 {
			err = tx.Where("channel_id = ? AND group_id IS NULL AND model_name IN ?", channelID, knownNames).
				Order("id DESC").First(&candidate).Error
		}
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err == nil {
			if err := tx.Model(&RateSnapshot{}).Where("id = ?", candidate.ID).Update("group_id", groupID).Error; err != nil {
				return err
			}
		}
	}
	if len(knownNames) > 0 {
		if err := tx.Model(&RateChangeLog{}).
			Where("channel_id = ? AND group_id IS NULL AND model_name IN ?", channelID, knownNames).
			Update("group_id", groupID).Error; err != nil {
			return err
		}
	}
	return backfillSubscriptionGroupRefs(tx, channelID, groupID, currentName, knownNames)
}

type storedSubscriptionGroup struct {
	ChannelID uint   `json:"channel_id"`
	GroupID   *int64 `json:"group_id,omitempty"`
	Name      string `json:"name"`
}

type storedSubscription struct {
	ChannelIDs []uint                    `json:"channel_ids,omitempty"`
	ChannelID  uint                      `json:"channel_id,omitempty"`
	Mode       string                    `json:"mode"`
	Groups     []string                  `json:"groups,omitempty"`
	GroupRefs  []storedSubscriptionGroup `json:"group_refs,omitempty"`
	Events     []NotificationEvent       `json:"events,omitempty"`
}

func backfillSubscriptionGroupRefs(tx *gorm.DB, channelID uint, groupID int64, currentName string, knownNames []string) error {
	known := make(map[string]struct{}, len(knownNames))
	for _, name := range knownNames {
		if name = strings.TrimSpace(name); name != "" {
			known[name] = struct{}{}
		}
	}
	if len(known) == 0 {
		return nil
	}
	var channels []NotificationChannel
	if err := tx.Find(&channels).Error; err != nil {
		return err
	}
	for _, notifyChannel := range channels {
		var subscriptions []storedSubscription
		if err := json.Unmarshal([]byte(notifyChannel.Subscriptions), &subscriptions); err != nil {
			continue
		}
		changed := false
		for i := range subscriptions {
			if subscriptions[i].Mode != "groups" || !subscriptionIncludesChannel(subscriptions[i], channelID) || !subscriptionIncludesGroup(subscriptions[i], known) {
				continue
			}
			refFound := false
			for j := range subscriptions[i].GroupRefs {
				ref := &subscriptions[i].GroupRefs[j]
				if ref.ChannelID == channelID && ref.GroupID != nil && *ref.GroupID == groupID {
					if ref.Name != currentName {
						ref.Name = currentName
						changed = true
					}
					refFound = true
				}
			}
			if !refFound {
				id := groupID
				subscriptions[i].GroupRefs = append(subscriptions[i].GroupRefs, storedSubscriptionGroup{ChannelID: channelID, GroupID: &id, Name: currentName})
				changed = true
			}
		}
		if !changed {
			continue
		}
		encoded, err := json.Marshal(subscriptions)
		if err != nil {
			return err
		}
		if err := tx.Model(&NotificationChannel{}).Where("id = ?", notifyChannel.ID).Update("subscriptions", string(encoded)).Error; err != nil {
			return err
		}
	}
	return nil
}

func subscriptionIncludesChannel(subscription storedSubscription, channelID uint) bool {
	if subscription.ChannelID == channelID {
		return true
	}
	for _, id := range subscription.ChannelIDs {
		if id == channelID {
			return true
		}
	}
	return false
}

func subscriptionIncludesGroup(subscription storedSubscription, known map[string]struct{}) bool {
	for _, name := range subscription.Groups {
		if _, ok := known[name]; ok {
			return true
		}
	}
	return false
}

func uniqueNonEmptyStrings(values []string) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func applyRateScope(q *gorm.DB, scope RateScope, channelExpr, groupIDExpr, groupNameExpr string) *gorm.DB {
	identity := "((" + groupIDExpr + " IS NOT NULL AND rs_scope.group_id = " + groupIDExpr + ") OR (" + groupIDExpr + " IS NULL AND rs_scope.group_id IS NULL AND rs_scope.model_name = " + groupNameExpr + "))"
	switch scope {
	case RateScopeWithKey:
		return q.Where("EXISTS (SELECT 1 FROM rate_snapshots rs_scope WHERE rs_scope.channel_id = " + channelExpr + " AND " + identity + " AND rs_scope.key_count > 0)")
	default:
		return q
	}
}

func (r *Rates) ListRateGroups(scope RateScope) ([]RateGroupView, error) {
	var snapshots []RateSnapshot
	q := r.applyReadScope(r.nativeScope.upstream(r.db.Model(&RateSnapshot{}), "rate_snapshots.channel_id", false), scope, "rate_snapshots.channel_id", "rate_snapshots.group_id", "rate_snapshots.model_name")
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
		groupBindings := bindings[newRateContextKey(snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName)]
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

func (r *Rates) DeleteSnapshot(channelID uint, groupID *int64, modelName string) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		query := tx.Where("channel_id = ?", channelID)
		if groupID != nil {
			query = query.Where("group_id = ?", *groupID)
		} else {
			query = query.Where("group_id IS NULL AND model_name = ?", modelName)
		}
		if err := query.Delete(&RateSnapshot{}).Error; err != nil {
			return err
		}
		return rateBindingQuery(tx, channelID, groupID, modelName).
			Where("upstream_ratio_override_mode = ?", "until_change").
			Updates(map[string]any{
				"upstream_ratio":               0,
				"upstream_ratio_override":      nil,
				"upstream_ratio_override_mode": "",
				"upstream_ratio_override_base": nil,
			}).Error
	})
}

// ListChanges 倒序拉取倍率变化日志。channelID 为 0 表示不过滤。
func (r *Rates) ListChanges(channelID uint, limit int) ([]RateChangeLog, error) {
	if limit <= 0 {
		limit = 50
	}
	q := r.nativeScope.upstream(r.db.Model(&RateChangeLog{}), "channel_id", false).Order("changed_at DESC").Limit(limit)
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

	q := r.nativeScope.upstream(r.db.Model(&RateChangeLog{}), "channel_id", false)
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

	q := r.nativeScope.upstream(r.db.Model(&RateChangeLog{}), "rate_change_logs.channel_id", false)
	if channelID != 0 {
		q = q.Where("rate_change_logs.channel_id = ?", channelID)
	}
	q = r.applyReadScope(q, scope, "rate_change_logs.channel_id", "rate_change_logs.group_id", "rate_change_logs.model_name")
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
		key := newRateContextKey(log.ChannelID, log.GroupID, log.ModelName)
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
	Identity  string
}

func newRateContextKey(channelID uint, groupID *int64, groupName string) rateContextKey {
	return rateContextKey{ChannelID: channelID, Identity: rateIdentityKey(groupID, groupName)}
}

func snapshotsToKeys(items []RateSnapshot) []rateContextKey {
	out := make([]rateContextKey, 0, len(items))
	for _, item := range items {
		out = append(out, newRateContextKey(item.ChannelID, item.GroupID, item.ModelName))
	}
	return out
}

func changesToKeys(items []RateChangeLog) []rateContextKey {
	out := make([]rateContextKey, 0, len(items))
	for _, item := range items {
		out = append(out, newRateContextKey(item.ChannelID, item.GroupID, item.ModelName))
	}
	return out
}

// Use the same effective native associations for filtering and binding details.
// Explicit legacy bindings take precedence over automatic key matches.
func (r *Rates) nativeRateAssociations() *gorm.DB {
	now := time.Now().UTC()
	q := r.db.Table("native_key_associations AS a").Where("a.retired_at IS NULL AND a.active = ? AND a.reason IN ? AND a.valid_from <= ? AND a.valid_until > ? AND a.upstream_channel_id > 0 AND a.upstream_key_id > 0", true, []string{"matched", "manual_matched"}, now, now).
		Where("NOT EXISTS (SELECT 1 FROM downstream_key_bindings b WHERE b.downstream_id = a.downstream_id AND b.downstream_channel_id = a.channel_id)")
	if s := r.nativeScope; s != nil {
		if s.DownstreamID == 0 {
			return q.Where("1 = 0")
		}
		q = q.Where("a.downstream_id = ? AND a.channel_id IN ? AND a.upstream_channel_id IN ?", s.DownstreamID, s.GatewayIDs, s.UpstreamIDs)
	}
	return r.currentBindings(q, "a.downstream_id", "a.channel_id")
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
	var bindingRows []DownstreamKeyBinding
	if err := r.currentBindings(r.nativeScope.gateway(r.db), "downstream_id", "downstream_channel_id").Where("upstream_channel_id IN ?", channelIDs).
		Order("downstream_channel_name ASC").Find(&bindingRows).Error; err != nil {
		return nil, nil, err
	}
	for _, binding := range bindingRows {
		var groups []string
		if strings.TrimSpace(binding.DownstreamGroups) != "" {
			_ = json.Unmarshal([]byte(binding.DownstreamGroups), &groups)
		}
		key := newRateContextKey(binding.UpstreamChannelID, binding.UpstreamGroupID, binding.UpstreamKeyGroup)
		bindings[key] = appendBindingRef(bindings[key], DownstreamBindingRef{
			ChannelID:   binding.DownstreamChannelID,
			ChannelName: binding.DownstreamChannelName,
			Groups:      groups,
		})
	}
	legacyKeys := make(map[string]rateContextKey)
	var currentSnapshots []RateSnapshot
	if err := r.db.Where("channel_id IN ?", channelIDs).Find(&currentSnapshots).Error; err != nil {
		return nil, nil, err
	}
	for _, snapshot := range currentSnapshots {
		legacyKeys[rateNameLookupKey(snapshot.ChannelID, snapshot.ModelName)] = newRateContextKey(snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName)
	}
	var legacyRows []DownstreamChannelBinding
	if err := r.currentBindings(r.nativeScope.gateway(r.db), "downstream_id", "downstream_channel_id").Where("channel_id IN ? AND active = ?", channelIDs, true).
		Order("downstream_channel_name ASC").Find(&legacyRows).Error; err != nil {
		return nil, nil, err
	}
	for _, binding := range legacyRows {
		var groups []string
		if strings.TrimSpace(binding.DownstreamGroups) != "" {
			_ = json.Unmarshal([]byte(binding.DownstreamGroups), &groups)
		}
		key, ok := legacyKeys[rateNameLookupKey(binding.ChannelID, binding.GroupName)]
		if !ok {
			key = newRateContextKey(binding.ChannelID, nil, binding.GroupName)
		}
		bindings[key] = appendBindingRef(bindings[key], DownstreamBindingRef{
			ChannelID: binding.DownstreamChannelID, ChannelName: binding.DownstreamChannelName, Groups: groups,
		})
	}
	var nativeRows []struct {
		NativeKeyAssociation
		ChannelName string
		GroupsJSON  string
	}
	if err := r.nativeRateAssociations().Select("a.*, h.name AS channel_name, h.downstream_groups AS groups_json").
		Joins("LEFT JOIN health_targets h ON h.downstream_id = a.downstream_id AND h.downstream_channel_id = a.channel_id").
		Where("a.upstream_channel_id IN ?", channelIDs).Order("a.channel_id ASC, a.id ASC").Scan(&nativeRows).Error; err != nil {
		return nil, nil, err
	}
	for _, binding := range nativeRows {
		key, ok := legacyKeys[rateNameLookupKey(binding.UpstreamChannelID, binding.GroupName)]
		if !ok {
			key = newRateContextKey(binding.UpstreamChannelID, nil, binding.GroupName)
		}
		var groups []string
		_ = json.Unmarshal([]byte(binding.GroupsJSON), &groups)
		name := binding.ChannelName
		if name == "" {
			name = "#" + strconv.FormatInt(binding.ChannelID, 10)
		}
		bindings[key] = appendBindingRef(bindings[key], DownstreamBindingRef{ChannelID: binding.ChannelID, ChannelName: name, Groups: groups})
	}
	return channels, bindings, nil
}

func rateNameLookupKey(channelID uint, name string) string {
	return strconv.FormatUint(uint64(channelID), 10) + "\x00" + name
}

func appendBindingRef(items []DownstreamBindingRef, item DownstreamBindingRef) []DownstreamBindingRef {
	for _, existing := range items {
		if existing.ChannelID == item.ChannelID {
			return items
		}
	}
	return append(items, item)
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
		out[newRateContextKey(snapshot.ChannelID, snapshot.GroupID, snapshot.ModelName)] = snapshot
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
// 每个渠道每天只返回最后一条采样，由数据库完成去重和聚合，避免把窗口内的全部
// 快照加载到 Go 内存。然后补齐窗口内缺失的日期。窗口内完全没有采样时返回空数组。
func (r *Rates) AggregateBalanceTrend(days int) ([]DailyAggregate, error) {
	if days <= 0 {
		days = 7
	}
	today := dayStart(trendNow())
	since := today.AddDate(0, 0, -(days - 1))

	dayExpr := trendDaySQL(r.db, "sampled_at")
	scopeWhere := ""
	args := []any{since}
	if r.nativeScope != nil {
		scopeWhere = " AND channel_id IN ?"
		args = append(args, r.nativeScope.UpstreamIDs)
	}
	query := fmt.Sprintf(`
		SELECT day, COALESCE(SUM(balance), 0) AS balance
		FROM (
			SELECT channel_id, balance, %s AS day,
				ROW_NUMBER() OVER (
					PARTITION BY channel_id, %s
					ORDER BY sampled_at DESC, id DESC
				) AS row_num
			FROM balance_snapshots
			WHERE sampled_at >= ?%s
		) AS latest
		WHERE row_num = 1
		GROUP BY day
		ORDER BY day
	`, dayExpr, dayExpr, scopeWhere)

	var rows []dailyBalanceAggregateRow
	if err := r.db.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return []DailyAggregate{}, nil
	}

	byDay := make(map[string]float64, len(rows))
	for _, row := range rows {
		byDay[row.Day] = row.Balance
	}
	return fillBalanceTrend(since, today, byDay, days), nil
}

// AggregateCostTrend 取最近 N 天的"日内最后一次今日消费"按渠道之和，作为总消费趋势。
func (r *Rates) AggregateCostTrend(days int) ([]DailyCostAggregate, error) {
	if days <= 0 {
		days = 7
	}
	today := dayStart(trendNow())
	since := today.AddDate(0, 0, -(days - 1))

	dayExpr := trendDaySQL(r.db, "sampled_at")
	scopeWhere := ""
	args := []any{since}
	if r.db.Dialector.Name() == "mysql" {
		args[0] = since.Format("2006-01-02 15:04:05")
	}
	if r.nativeScope != nil {
		scopeWhere = " AND channel_id IN ?"
		args = append(args, r.nativeScope.UpstreamIDs)
	}
	query := fmt.Sprintf(`
		SELECT day, COALESCE(SUM(today_cost), 0) AS cost
		FROM (
			SELECT channel_id, today_cost, %s AS day,
				ROW_NUMBER() OVER (
					PARTITION BY channel_id, %s
					ORDER BY sampled_at DESC, id DESC
				) AS row_num
			FROM cost_snapshots
			WHERE sampled_at >= ?%s
		) AS latest
		WHERE row_num = 1
		GROUP BY day
		ORDER BY day
	`, dayExpr, dayExpr, scopeWhere)

	var rows []dailyCostAggregateRow
	if err := r.db.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return []DailyCostAggregate{}, nil
	}

	byDay := make(map[string]float64, len(rows))
	for _, row := range rows {
		byDay[row.Day] = row.Cost
	}
	return fillCostTrend(since, today, byDay, days), nil
}

type dailyBalanceAggregateRow struct {
	Day     string  `gorm:"column:day"`
	Balance float64 `gorm:"column:balance"`
}

type dailyCostAggregateRow struct {
	Day  string  `gorm:"column:day"`
	Cost float64 `gorm:"column:cost"`
}

func trendDaySQL(db *gorm.DB, column string) string {
	if db.Dialector.Name() == "postgres" {
		return fmt.Sprintf("TO_CHAR(%s AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD')", column)
	}
	if db.Dialector.Name() == "mysql" {
		return fmt.Sprintf("DATE_FORMAT(%s, '%%Y-%%m-%%d')", column)
	}
	// SQLite stores timestamps with their offset. Convert to the configured
	// Shanghai wall-clock day before grouping; otherwise strftime groups by UTC.
	return fmt.Sprintf("strftime('%%Y-%%m-%%d', %s, '+8 hours')", column)
}

func fillBalanceTrend(since, today time.Time, byDay map[string]float64, days int) []DailyAggregate {
	out := make([]DailyAggregate, 0, days)
	for day := since; !day.After(today); day = day.AddDate(0, 0, 1) {
		out = append(out, DailyAggregate{Day: day, Balance: byDay[dayKey(day)]})
	}
	return out
}

func fillCostTrend(since, today time.Time, byDay map[string]float64, days int) []DailyCostAggregate {
	out := make([]DailyCostAggregate, 0, days)
	for day := since; !day.After(today); day = day.AddDate(0, 0, 1) {
		out = append(out, DailyCostAggregate{Day: day, Cost: byDay[dayKey(day)]})
	}
	return out
}

func dayStart(t time.Time) time.Time {
	local := t.In(trendLocation)
	y, m, d := local.Date()
	return time.Date(y, m, d, 0, 0, 0, 0, trendLocation)
}

func dayKey(t time.Time) string {
	return t.Format("2006-01-02")
}
