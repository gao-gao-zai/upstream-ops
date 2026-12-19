package storage

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Health struct {
	db          *gorm.DB
	nativeScope *NativeReadScope
	readOnly    bool
}

func NewHealth(db *gorm.DB) *Health { return &Health{db: db} }

var probeKeyAccountLocks sync.Map
var probePlanLocks sync.Map

// ProbeAccountVersion distinguishes a manually changed supplier identity from
// a normal automatic login-token refresh. Neither secret nor ciphertext enters
// lifecycle metadata or API responses.
func ProbeAccountVersion(account *Channel) string {
	data, _ := json.Marshal([]any{account.Type, strings.TrimRight(account.SiteURL, "/"), account.RelayURLs, account.Username, account.CredentialMode, account.ProbeIdentityEpoch})
	digest := sha256.Sum256(data)
	return fmt.Sprintf("%x", digest[:])
}

func lockProbePlan(id uint) func() {
	value, _ := probePlanLocks.LoadOrStore(id, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

// LockProbeKeyAccount serializes supplier-key ownership changes in one worker.
// Database transactions also lock the account row for cross-worker exclusion.
func LockProbeKeyAccount(accountID uint) func() {
	value, _ := probeKeyAccountLocks.LoadOrStore(accountID, &sync.Mutex{})
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

func probeKeyAccountTx(tx *gorm.DB, accountID uint) error {
	if accountID == 0 {
		return nil
	}
	query := tx.Select("id")
	if tx.Dialector.Name() != "sqlite" {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	var account Channel
	return query.First(&account, accountID).Error
}

// IsProbeKeyReserved includes released keys: deleting a plan never makes a
// dedicated key eligible for business traffic.
func (r *Health) IsProbeKeyReserved(accountID uint, keyID int64) (bool, error) {
	var count int64
	if err := r.db.Model(&HealthProbeKey{}).Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).Count(&count).Error; err != nil {
		return false, err
	}
	if count > 0 {
		return true, nil
	}
	err := r.db.Model(&HealthProbePlan{}).Where("probe_only = ? AND upstream_channel_id = ? AND upstream_key_id = ?", true, accountID, keyID).Count(&count).Error
	return count > 0, err
}

func (r *Health) BackfillProbeKeys() error {
	var plans []HealthProbePlan
	if err := r.db.Where("probe_only = ?", true).Order("id ASC").Find(&plans).Error; err != nil {
		return err
	}
	byKey := map[string][]HealthProbePlan{}
	for _, plan := range plans {
		if plan.UpstreamChannelID > 0 && plan.UpstreamKeyID > 0 {
			ref := fmt.Sprintf("%d:%d", plan.UpstreamChannelID, plan.UpstreamKeyID)
			byKey[ref] = append(byKey[ref], plan)
		}
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		for ref, owners := range byKey {
			first := owners[0]
			var account Channel
			if err := tx.First(&account, first.UpstreamChannelID).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					continue
				}
				return err
			}
			state := "in_use"
			var owner *uint
			if len(owners) == 1 {
				id := first.ID
				owner = &id
			} else {
				state = "conflict"
			}
			record := HealthProbeKey{KeyRef: &ref, UpstreamChannelID: first.UpstreamChannelID, UpstreamKeyID: first.UpstreamKeyID,
				Name: first.UpstreamKeyName, Source: "legacy", AccountVersion: ProbeAccountVersion(&account), State: state, ProbePlanID: owner, CreatedAt: first.CreatedAt}
			result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&record)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected > 0 && record.ID > 0 && owner != nil {
				if err := tx.Create(&HealthProbeKeyAssignment{ProbeKeyID: record.ID, PlanID: *owner, ValidFrom: first.CreatedAt}).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (r *Health) ListProbeKeys() ([]HealthProbeKey, error) {
	var list []HealthProbeKey
	err := r.nativeScope.upstream(r.db, "upstream_channel_id", false).Order("id ASC").Find(&list).Error
	if err != nil {
		return nil, err
	}
	for i := range list {
		var account Channel
		if err := r.db.First(&account, list[i].UpstreamChannelID).Error; err != nil || list[i].AccountVersion != ProbeAccountVersion(&account) {
			list[i].State = "review"
		}
	}
	return list, err
}

// BeginProbeKeyCreate durably claims an operation before any provider mutation.
// A retry may inspect the provider but can never issue a second create.
func (r *Health) BeginProbeKeyCreate(record HealthProbeKey, accountName string) (*HealthProbeKey, bool, error) {
	if record.OperationID == nil || strings.TrimSpace(*record.OperationID) == "" {
		return nil, false, errors.New("缺少探测密钥创建操作编号")
	}
	created := false
	err := r.db.Transaction(func(tx *gorm.DB) error {
		if err := probeKeyAccountTx(tx, record.UpstreamChannelID); err != nil {
			return err
		}
		var current HealthProbeKey
		err := tx.Where("operation_id = ?", *record.OperationID).First(&current).Error
		if err == nil {
			if current.RequestVersion != record.RequestVersion || current.UpstreamChannelID != record.UpstreamChannelID {
				return errors.New("创建操作参数已变化，请恢复原操作")
			}
			record = current
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		record.Source, record.State = "system", "prepared"
		if err := tx.Create(&record).Error; err != nil {
			return err
		}
		created = true
		// NewAPI limits names by UTF-8 bytes. Reserve room for both readable
		// labels and the stable suffix, without cutting a Unicode code point.
		account := []rune(strings.TrimSpace(accountName))
		group := []rune(strings.TrimSpace(record.GroupName))
		if len(account) == 0 {
			account = []rune("上游")
		}
		if len(group) == 0 {
			group = []rune("默认组")
		}
		suffix := fmt.Sprintf("%03d", record.ID)
		separator := " · "
		if len([]rune("健康探测"))+3*len([]rune(separator))+len(suffix)+2 > 30 {
			separator = "·"
		}
		availableBytes := 50 - len("健康探测") - 3*len(separator) - len(suffix)
		availableRunes := 30 - len([]rune("健康探测")) - 3*len([]rune(separator)) - len(suffix)
		accountLimit := max(len(string(account[0])), availableBytes-min(len(string(group)), max(len(string(group[0])), availableBytes/2)))
		for len(account) > 1 && (len(string(account)) > accountLimit || len(account) > min(8, availableRunes-1)) {
			account = account[:len(account)-1]
		}
		for len(group) > 1 && (len(string(group)) > availableBytes-len(string(account)) || len(group) > min(8, availableRunes-len(account))) {
			group = group[:len(group)-1]
		}
		record.Name = strings.Join([]string{"健康探测", string(account), string(group), suffix}, separator)
		return tx.Model(&record).Update("name", record.Name).Error
	})
	return &record, created, err
}

func (r *Health) CompleteProbeKeyCreate(id uint, keyID int64) error {
	var record HealthProbeKey
	if err := r.db.First(&record, id).Error; err != nil {
		return err
	}
	ref := fmt.Sprintf("%d:%d", record.UpstreamChannelID, keyID)
	return r.db.Model(&HealthProbeKey{}).Where("id = ? AND upstream_key_id = ?", id, 0).
		Updates(map[string]any{"upstream_key_id": keyID, "key_ref": ref, "state": "unused"}).Error
}

func (r *Health) ProbeKeyOperation(operationID string) (*HealthProbeKey, error) {
	var record HealthProbeKey
	if err := r.db.Where("operation_id = ?", operationID).First(&record).Error; err != nil {
		return nil, err
	}
	return &record, nil
}

func (r *Health) ClaimProbeKeyCreate(id uint, quotaPerUnit float64) (bool, error) {
	result := r.db.Model(&HealthProbeKey{}).Where("id = ? AND state = ?", id, "prepared").Updates(map[string]any{"state": "creating", "quota_per_unit": quotaPerUnit})
	return result.RowsAffected == 1, result.Error
}

func (r *Health) MarkProbeKeyReview(id uint) error {
	return r.db.Model(&HealthProbeKey{}).Where("id = ? AND upstream_key_id = ?", id, 0).Update("state", "review").Error
}

func (r *Health) HasProbePlanReferences(accountID uint, keyID int64) (bool, error) {
	var count int64
	err := r.db.Model(&HealthProbePlan{}).Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).Count(&count).Error
	return count > 0, err
}

func (r *Health) ProbeKeyUsable(accountID uint, keyID int64) (bool, error) {
	var record HealthProbeKey
	err := r.db.Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if matches, err := r.ProbeKeyAccountMatches(record); err != nil || !matches {
		return false, err
	}
	if record.State != "in_use" || record.ProbePlanID == nil {
		return false, nil
	}
	var count int64
	err = r.db.Model(&HealthProbePlan{}).Where("id = ? AND enabled = ? AND upstream_channel_id = ? AND upstream_key_id = ?", *record.ProbePlanID, true, accountID, keyID).Count(&count).Error
	return count == 1, err
}

func (r *Health) ProbeKeyAccountMatches(record HealthProbeKey) (bool, error) {
	var account Channel
	if err := r.db.First(&account, record.UpstreamChannelID).Error; err != nil {
		return false, err
	}
	return record.AccountVersion != "" && record.AccountVersion == ProbeAccountVersion(&account), nil
}

// MarkProbeKeyInvalid records an explicitly confirmed provider mutation. It
// preserves identity and historical assignments; no supplier operation occurs.
func (r *Health) MarkProbeKeyInvalid(accountID uint, keyID int64, state string) error {
	if state != "invalid" && state != "deleted" {
		return errors.New("探测密钥状态无效")
	}
	now := time.Now().UTC()
	return r.db.Transaction(func(tx *gorm.DB) error {
		var record HealthProbeKey
		err := tx.Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).First(&record).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := tx.Model(&HealthProbeKeyAssignment{}).Where("probe_key_id = ? AND valid_until IS NULL", record.ID).Update("valid_until", now).Error; err != nil {
			return err
		}
		if err := tx.Model(&HealthProbePlan{}).Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).Update("enabled", false).Error; err != nil {
			return err
		}
		return tx.Model(&record).Updates(map[string]any{"state": state, "released_at": now, "probe_plan_id": nil}).Error
	})
}

func (r *Health) ProbeKeyPlanAt(recordID uint, usedAt time.Time) (*uint, error) {
	var assignments []HealthProbeKeyAssignment
	query := r.db.Where("probe_key_id = ? AND (valid_until IS NULL OR valid_until > ?)", recordID, usedAt)
	if usedAt.Nanosecond() == 0 {
		// Whole-second provider records can overlap a subsecond assignment
		// change. Keep plan attribution only when this bucket has one owner.
		query = query.Where("valid_from < ?", usedAt.Add(time.Second))
	} else {
		query = query.Where("valid_from <= ?", usedAt)
	}
	if err := query.Select("plan_id").Distinct().Limit(2).Find(&assignments).Error; err != nil {
		return nil, err
	}
	if len(assignments) != 1 {
		return nil, nil
	}
	id := assignments[0].PlanID
	return &id, nil
}

func validateProbeKeyOwnership(tx *gorm.DB, plan HealthProbePlan) error {
	reserved, err := NewHealth(tx).IsProbeKeyReserved(plan.UpstreamChannelID, plan.UpstreamKeyID)
	if err != nil {
		return err
	}
	if !plan.ProbeOnly {
		if reserved {
			return errors.New("该密钥保留为探测专用，不能取消专用身份")
		}
		return nil
	}
	var count int64
	if err := tx.Model(&HealthProbePlan{}).Where("upstream_channel_id = ? AND upstream_key_id = ? AND id <> ?", plan.UpstreamChannelID, plan.UpstreamKeyID, plan.ID).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return errors.New("该探测密钥已被其他计划使用，请复用已有计划")
	}
	if err := tx.Model(&DownstreamKeyBinding{}).Where("upstream_channel_id = ? AND upstream_key_id = ?", plan.UpstreamChannelID, plan.UpstreamKeyID).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return errors.New("该密钥已绑定业务渠道，不能标记为探测专用")
	}
	if err := tx.Model(&NativeKeyAssociation{}).Where("upstream_channel_id = ? AND upstream_key_id = ? AND retired_at IS NULL", plan.UpstreamChannelID, plan.UpstreamKeyID).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return errors.New("该密钥存在原生业务关联，不能标记为探测专用")
	}
	var commands []ExternalAPIIdempotencyRecord
	if err := tx.Select("response_body").Where("client_id = ? AND path LIKE ? AND status = ? AND expires_at > ?", 0, "native-relay-key/%", 202, time.Now().UTC()).Limit(501).Find(&commands).Error; err != nil {
		return err
	}
	if len(commands) > 500 {
		return errors.New("待恢复密钥操作过多，请先恢复")
	}
	for _, row := range commands {
		var journal NativeRelayKeyJournal
		var command struct {
			UpstreamChannelID uint  `json:"upstream_channel_id"`
			UpstreamKeyID     int64 `json:"upstream_key_id"`
		}
		if json.Unmarshal([]byte(row.ResponseBody), &journal) != nil || json.Unmarshal([]byte(journal.CommandBody), &command) != nil {
			return errors.New("待恢复密钥操作记录无效")
		}
		if command.UpstreamChannelID == plan.UpstreamChannelID && command.UpstreamKeyID == plan.UpstreamKeyID {
			return errors.New("该密钥存在待恢复业务操作，不能标记为探测专用")
		}
	}
	return nil
}

func attachProbePlanKey(tx *gorm.DB, plan HealthProbePlan) error {
	if !plan.ProbeOnly {
		return nil
	}
	var record HealthProbeKey
	err := tx.Where("upstream_channel_id = ? AND upstream_key_id = ?", plan.UpstreamChannelID, plan.UpstreamKeyID).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		var account Channel
		if err := tx.First(&account, plan.UpstreamChannelID).Error; err != nil {
			return err
		}
		ref := fmt.Sprintf("%d:%d", plan.UpstreamChannelID, plan.UpstreamKeyID)
		record = HealthProbeKey{KeyRef: &ref, UpstreamChannelID: plan.UpstreamChannelID, UpstreamKeyID: plan.UpstreamKeyID,
			Name: plan.UpstreamKeyName, Source: "existing", AccountVersion: ProbeAccountVersion(&account), State: "unused"}
		if err := tx.Create(&record).Error; err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	var account Channel
	if err := tx.First(&account, plan.UpstreamChannelID).Error; err != nil {
		return err
	}
	currentVersion := ProbeAccountVersion(&account)
	if record.AccountVersion != currentVersion && !plan.RestoreValidated {
		return errors.New("上游账号身份已变化，请显式重新核对探测计划")
	}
	if record.State == "deleted" || record.State == "conflict" || (record.State == "invalid" && (!plan.Enabled || !plan.RestoreValidated)) {
		return errors.New("探测密钥状态需要人工核对")
	}
	if record.State == "invalid" && record.GroupKey != "" && record.GroupKey != plan.ValidatedGroupKey {
		return errors.New("探测密钥上游分组已变化，请核对原分组")
	}
	var open int64
	if err := tx.Model(&HealthProbeKeyAssignment{}).Where("probe_key_id = ? AND valid_until IS NULL", record.ID).Count(&open).Error; err != nil {
		return err
	}
	if open == 0 {
		if err := tx.Create(&HealthProbeKeyAssignment{ProbeKeyID: record.ID, PlanID: plan.ID, ValidFrom: time.Now().UTC()}).Error; err != nil {
			return err
		}
	}
	updates := map[string]any{"state": "in_use", "probe_plan_id": plan.ID, "released_at": nil}
	if plan.RestoreValidated {
		updates["account_version"] = currentVersion
	}
	if plan.ValidatedGroupKey != "" {
		updates["group_key"], updates["group_name"] = plan.ValidatedGroupKey, plan.ValidatedGroupName
	}
	return tx.Model(&record).Updates(updates).Error
}

func releaseProbePlanKey(tx *gorm.DB, plan HealthProbePlan) error {
	if !plan.ProbeOnly {
		return nil
	}
	var record HealthProbeKey
	err := tx.Where("upstream_channel_id = ? AND upstream_key_id = ?", plan.UpstreamChannelID, plan.UpstreamKeyID).First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		// Old rows may predate lifecycle migration in an imported database.
		if err := attachProbePlanKey(tx, plan); err != nil {
			return err
		}
		if err := tx.Where("upstream_channel_id = ? AND upstream_key_id = ?", plan.UpstreamChannelID, plan.UpstreamKeyID).First(&record).Error; err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	now := time.Now().UTC()
	if err := tx.Model(&HealthProbeKeyAssignment{}).Where("probe_key_id = ? AND plan_id = ? AND valid_until IS NULL", record.ID, plan.ID).Update("valid_until", now).Error; err != nil {
		return err
	}
	var remaining int64
	if err := tx.Model(&HealthProbePlan{}).Where("upstream_channel_id = ? AND upstream_key_id = ? AND id <> ?", plan.UpstreamChannelID, plan.UpstreamKeyID, plan.ID).Count(&remaining).Error; err != nil {
		return err
	}
	if remaining > 0 {
		return tx.Model(&record).Updates(map[string]any{"state": "conflict", "probe_plan_id": nil}).Error
	}
	state := record.State
	if state == "in_use" || state == "conflict" {
		state = "unused"
	}
	return tx.Model(&record).Updates(map[string]any{"state": state, "released_at": now, "probe_plan_id": nil}).Error
}

// NativeHealthRecord is a narrow view of a persisted channel snapshot. It does
// not sync targets, hydrate settings, calculate new metrics, or collect probes.
type NativeHealthRecord struct {
	TargetID          uint                  `json:"target_id" gorm:"column:id"`
	UpstreamChannelID uint                  `json:"-"`
	Enabled           bool                  `json:"enabled"`
	RetiredAt         *time.Time            `json:"retired_at,omitempty"`
	LastCollectedAt   *time.Time            `json:"last_collected_at,omitempty"`
	Snapshot          *NativeHealthSnapshot `json:"snapshot,omitempty" gorm:"-"`
}

type NativeHealthSnapshot struct {
	State           HealthState `json:"state"`
	Availability    *float64    `json:"availability,omitempty"`
	RequestCount    int         `json:"request_count"`
	SuccessCount    int         `json:"success_count"`
	FailureCount    int         `json:"failure_count"`
	DownstreamCount int         `json:"downstream_count"`
	UpstreamCount   int         `json:"upstream_count"`
	TTFTP95MS       *int64      `json:"ttft_p95_ms,omitempty"`
	ObservedAt      *time.Time  `json:"observed_at,omitempty"`
	WindowStart     time.Time   `json:"window_start"`
	WindowEnd       time.Time   `json:"window_end"`
	EvaluatedAt     time.Time   `json:"evaluated_at"`
}

func (r *Health) NativeChannelRecord(ctx context.Context, downstreamID uint, channelID int64) (*NativeHealthRecord, error) {
	if downstreamID == 0 || channelID <= 0 {
		return nil, gorm.ErrRecordNotFound
	}
	var record NativeHealthRecord
	query := r.db.WithContext(ctx)
	err := query.Model(&HealthTarget{}).Select("id", "upstream_channel_id", "enabled", "retired_at", "last_collected_at").
		Where("downstream_id = ? AND downstream_channel_id = ?", downstreamID, channelID).
		Take(&record).Error
	if err != nil {
		return nil, err
	}
	var snapshot NativeHealthSnapshot
	err = query.Model(&HealthSnapshot{}).Select("State", "Availability", "RequestCount", "SuccessCount", "FailureCount", "DownstreamCount", "UpstreamCount", "TTFTP95MS", "ObservedAt", "WindowStart", "WindowEnd", "EvaluatedAt").
		Where("target_id = ?", record.TargetID).Take(&snapshot).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &record, nil
	}
	if err != nil {
		return nil, err
	}
	record.Snapshot = &snapshot
	return &record, nil
}

func (r *Health) WithContext(ctx context.Context) *Health {
	return &Health{db: r.db.WithContext(ctx), nativeScope: r.nativeScope, readOnly: r.readOnly}
}

// ReadOnly prevents settings initialization and normalization from persisting
// during an explicitly observational request.
func (r *Health) ReadOnly() *Health {
	return &Health{db: r.db, nativeScope: r.nativeScope, readOnly: true}
}

func EncodeHealthTargetGroups(groups []string) string {
	normalized := normalizeHealthTargetGroups(groups)
	data, _ := json.Marshal(normalized)
	return string(data)
}

func HealthTargetGroups(target HealthTarget) []string {
	if strings.TrimSpace(target.DownstreamGroups) == "" {
		return nil
	}
	var groups []string
	if err := json.Unmarshal([]byte(target.DownstreamGroups), &groups); err != nil {
		return nil
	}
	return normalizeHealthTargetGroups(groups)
}

// StrategyHealthyStates returns the non-healthy snapshot states that this
// channel is allowed to treat as healthy while making strategy decisions.
func StrategyHealthyStates(target HealthTarget) []HealthState {
	if strings.TrimSpace(target.StrategyHealthyStatesJSON) == "" {
		return []HealthState{}
	}
	var states []HealthState
	if err := json.Unmarshal([]byte(target.StrategyHealthyStatesJSON), &states); err != nil {
		return []HealthState{}
	}
	normalized, err := NormalizeStrategyHealthyStates(states)
	if err != nil {
		return []HealthState{}
	}
	return normalized
}

func EncodeStrategyHealthyStates(states []HealthState) string {
	normalized, err := NormalizeStrategyHealthyStates(states)
	if err != nil {
		return ""
	}
	data, _ := json.Marshal(normalized)
	return string(data)
}

func NormalizeStrategyHealthyStates(states []HealthState) ([]HealthState, error) {
	allowed := map[HealthState]int{
		HealthStateUnknown:   0,
		HealthStateDegraded:  1,
		HealthStateHalfOpen:  2,
		HealthStateOpen:      3,
		HealthStateManualOff: 4,
	}
	seen := make(map[HealthState]struct{}, len(states))
	normalized := make([]HealthState, 0, len(states))
	for _, state := range states {
		if _, ok := allowed[state]; !ok {
			return nil, errors.New("策略健康豁免状态无效")
		}
		if _, ok := seen[state]; ok {
			continue
		}
		seen[state] = struct{}{}
		normalized = append(normalized, state)
	}
	sort.Slice(normalized, func(i, j int) bool { return allowed[normalized[i]] < allowed[normalized[j]] })
	return normalized, nil
}

func StrategyHealthStateExempt(target HealthTarget, state HealthState) bool {
	for _, exempt := range target.StrategyHealthyStates {
		if exempt == state {
			return true
		}
	}
	return false
}

func normalizeHealthTargetGroups(groups []string) []string {
	out := make([]string, 0, len(groups))
	seen := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		group = strings.TrimSpace(group)
		if group == "" {
			continue
		}
		if _, ok := seen[group]; ok {
			continue
		}
		seen[group] = struct{}{}
		out = append(out, group)
	}
	sort.Strings(out)
	return out
}

func defaultHealthSettings() HealthSettings {
	settings := HealthSettings{
		ID:                              1,
		BackfillDelaySeconds:            90,
		BackfillIntervalHealthySeconds:  DefaultBackfillHealthyInterval,
		BackfillIntervalDegradedSeconds: DefaultBackfillDegradedInterval,
		BackfillIntervalOpenSeconds:     DefaultBackfillOpenInterval,
		BackfillIntervalHalfOpenSeconds: DefaultBackfillHalfOpenInterval,
		BackfillIntervalUnknownSeconds:  DefaultBackfillUnknownInterval,
		StaleAfterSeconds:               300,
		AvailabilityDegraded:            0.95,
		AvailabilityOpen:                0.80,
		TTFTDegradedMS:                  8000,
		PollIntervalSeconds:             30,
		ProbeConcurrency:                DefaultHealthProbeConcurrency,
		ProbeTimeoutSeconds:             DefaultHealthProbeTimeout,
		CollectTimeoutSeconds:           DefaultHealthCollectTimeout,
		Thresholds:                      DefaultHealthThresholdPolicy(),
		PolicyVersion:                   1,
	}
	settings.ThresholdsJSON = EncodeHealthThresholdPolicy(settings.Thresholds)
	return settings
}

func normalizeHealthSettings(settings *HealthSettings) {
	defaults := defaultHealthSettings()
	if settings.ID == 0 {
		settings.ID = defaults.ID
	}
	if settings.BackfillDelaySeconds <= 0 {
		settings.BackfillDelaySeconds = defaults.BackfillDelaySeconds
	}
	NormalizeHealthBackfillIntervals(settings)
	if settings.StaleAfterSeconds <= 0 {
		settings.StaleAfterSeconds = defaults.StaleAfterSeconds
	}
	if settings.AvailabilityDegraded <= 0 || settings.AvailabilityDegraded > 1 {
		settings.AvailabilityDegraded = defaults.AvailabilityDegraded
	}
	if settings.AvailabilityOpen <= 0 || settings.AvailabilityOpen >= settings.AvailabilityDegraded {
		settings.AvailabilityOpen = defaults.AvailabilityOpen
	}
	if settings.TTFTDegradedMS <= 0 {
		settings.TTFTDegradedMS = defaults.TTFTDegradedMS
	}
	if settings.PollIntervalSeconds <= 0 {
		settings.PollIntervalSeconds = defaults.PollIntervalSeconds
	}
	if settings.ProbeConcurrency < HealthProbeConcurrencyMin || settings.ProbeConcurrency > HealthProbeConcurrencyMax {
		settings.ProbeConcurrency = defaults.ProbeConcurrency
	}
	if settings.ProbeTimeoutSeconds < HealthProbeTimeoutSecondsMin || settings.ProbeTimeoutSeconds > HealthProbeTimeoutSecondsMax {
		settings.ProbeTimeoutSeconds = defaults.ProbeTimeoutSeconds
	}
	if settings.CollectTimeoutSeconds < HealthCollectTimeoutSecondsMin || settings.CollectTimeoutSeconds > HealthCollectTimeoutSecondsMax {
		settings.CollectTimeoutSeconds = defaults.CollectTimeoutSeconds
	}
	if settings.Thresholds.EvaluationWindowSeconds > 0 {
		NormalizeHealthThresholdPolicy(&settings.Thresholds)
	} else {
		fallback := HealthThresholdPolicyFromLegacy(*settings)
		settings.Thresholds = DecodeHealthThresholdPolicy(settings.ThresholdsJSON, fallback)
	}
	if settings.PolicyVersion == 0 {
		settings.PolicyVersion = 1
	}
	ApplyHealthThresholdPolicyLegacyFields(settings)
	settings.ThresholdsJSON = EncodeHealthThresholdPolicy(settings.Thresholds)
}

func hydrateHealthTarget(target *HealthTarget, settings HealthSettings) {
	target.StrategyHealthyStates = StrategyHealthyStates(*target)
	target.StrategyHealthyStatesJSON = EncodeStrategyHealthyStates(target.StrategyHealthyStates)
	override := HealthThresholdPolicyOverrideFromLegacy(*target, settings.Thresholds)
	if strings.TrimSpace(target.ThresholdOverridesJSON) != "" {
		policy := DecodeHealthThresholdPolicy(target.ThresholdOverridesJSON, settings.Thresholds)
		override = &policy
	}
	target.ThresholdOverrides = override
	target.EffectiveThresholds = settings.Thresholds
	if override != nil {
		target.EffectiveThresholds = *override
		target.ThresholdOverridesJSON = EncodeHealthThresholdPolicy(*override)
	} else {
		target.ThresholdOverridesJSON = ""
	}
	ApplyHealthTargetThresholdLegacyFields(target)
}

func (r *Health) Settings() (*HealthSettings, error) {
	var settings HealthSettings
	err := r.db.First(&settings, 1).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		settings = defaultHealthSettings()
		if r.readOnly {
			return &settings, nil
		}
		err := r.db.Transaction(func(tx *gorm.DB) error {
			if err := tx.Create(&settings).Error; err != nil {
				return err
			}
			var targets []HealthTarget
			if err := tx.Find(&targets).Error; err != nil {
				return err
			}
			for _, target := range targets {
				overrides := map[string]any{}
				if target.BackfillDelaySeconds != settings.BackfillDelaySeconds {
					value := target.BackfillDelaySeconds
					overrides["backfill_delay_seconds_override"] = &value
				}
				if target.StaleAfterSeconds != settings.StaleAfterSeconds {
					value := target.StaleAfterSeconds
					overrides["stale_after_seconds_override"] = &value
				}
				if target.AvailabilityDegraded != settings.AvailabilityDegraded {
					value := target.AvailabilityDegraded
					overrides["availability_degraded_override"] = &value
				}
				if target.AvailabilityOpen != settings.AvailabilityOpen {
					value := target.AvailabilityOpen
					overrides["availability_open_override"] = &value
				}
				if target.TTFTDegradedMS != settings.TTFTDegradedMS {
					value := target.TTFTDegradedMS
					overrides["ttft_degraded_ms_override"] = &value
				}
				if target.PollIntervalSeconds != settings.PollIntervalSeconds {
					value := target.PollIntervalSeconds
					overrides["poll_interval_seconds_override"] = &value
				}
				if len(overrides) > 0 {
					if err := tx.Model(&HealthTarget{}).Where("id = ?", target.ID).Updates(overrides).Error; err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		return &settings, nil
	}
	if err != nil {
		return nil, err
	}
	stored := settings
	normalizeHealthSettings(&settings)
	if r.readOnly {
		return &settings, nil
	}
	updates := map[string]any{}
	if stored.ThresholdsJSON != settings.ThresholdsJSON {
		updates["thresholds_json"] = settings.ThresholdsJSON
	}
	if stored.BackfillIntervalHealthySeconds != settings.BackfillIntervalHealthySeconds {
		updates["backfill_interval_healthy_seconds"] = settings.BackfillIntervalHealthySeconds
	}
	if stored.BackfillIntervalDegradedSeconds != settings.BackfillIntervalDegradedSeconds {
		updates["backfill_interval_degraded_seconds"] = settings.BackfillIntervalDegradedSeconds
	}
	if stored.BackfillIntervalOpenSeconds != settings.BackfillIntervalOpenSeconds {
		updates["backfill_interval_open_seconds"] = settings.BackfillIntervalOpenSeconds
	}
	if stored.BackfillIntervalHalfOpenSeconds != settings.BackfillIntervalHalfOpenSeconds {
		updates["backfill_interval_half_open_seconds"] = settings.BackfillIntervalHalfOpenSeconds
	}
	if stored.BackfillIntervalUnknownSeconds != settings.BackfillIntervalUnknownSeconds {
		updates["backfill_interval_unknown_seconds"] = settings.BackfillIntervalUnknownSeconds
	}
	if stored.PolicyVersion != settings.PolicyVersion {
		updates["policy_version"] = settings.PolicyVersion
	}
	if stored.StaleAfterSeconds != settings.StaleAfterSeconds {
		updates["stale_after_seconds"] = settings.StaleAfterSeconds
	}
	if stored.AvailabilityDegraded != settings.AvailabilityDegraded {
		updates["availability_degraded"] = settings.AvailabilityDegraded
	}
	if stored.AvailabilityOpen != settings.AvailabilityOpen {
		updates["availability_open"] = settings.AvailabilityOpen
	}
	if stored.TTFTDegradedMS != settings.TTFTDegradedMS {
		updates["ttft_degraded_ms"] = settings.TTFTDegradedMS
	}
	if stored.ProbeConcurrency != settings.ProbeConcurrency {
		updates["probe_concurrency"] = settings.ProbeConcurrency
	}
	if stored.ProbeTimeoutSeconds != settings.ProbeTimeoutSeconds {
		updates["probe_timeout_seconds"] = settings.ProbeTimeoutSeconds
	}
	if stored.CollectTimeoutSeconds != settings.CollectTimeoutSeconds {
		updates["collect_timeout_seconds"] = settings.CollectTimeoutSeconds
	}
	if len(updates) > 0 {
		if err := r.db.Model(&HealthSettings{}).Where("id = ?", settings.ID).Updates(updates).Error; err != nil {
			return nil, err
		}
	}
	return &settings, nil
}

func NormalizeHealthBackfillIntervals(settings *HealthSettings) {
	if settings.BackfillIntervalHealthySeconds <= 0 {
		settings.BackfillIntervalHealthySeconds = DefaultBackfillHealthyInterval
	}
	if settings.BackfillIntervalDegradedSeconds <= 0 {
		settings.BackfillIntervalDegradedSeconds = DefaultBackfillDegradedInterval
	}
	if settings.BackfillIntervalOpenSeconds <= 0 {
		settings.BackfillIntervalOpenSeconds = DefaultBackfillOpenInterval
	}
	if settings.BackfillIntervalHalfOpenSeconds <= 0 {
		settings.BackfillIntervalHalfOpenSeconds = DefaultBackfillHalfOpenInterval
	}
	if settings.BackfillIntervalUnknownSeconds <= 0 {
		settings.BackfillIntervalUnknownSeconds = DefaultBackfillUnknownInterval
	}
}

func HealthBackfillIntervalSeconds(settings HealthSettings, state HealthState) int {
	NormalizeHealthBackfillIntervals(&settings)
	switch state {
	case HealthStateHealthy:
		return settings.BackfillIntervalHealthySeconds
	case HealthStateDegraded:
		return settings.BackfillIntervalDegradedSeconds
	case HealthStateOpen:
		return settings.BackfillIntervalOpenSeconds
	case HealthStateHalfOpen:
		return settings.BackfillIntervalHalfOpenSeconds
	default:
		return settings.BackfillIntervalUnknownSeconds
	}
}

func (r *Health) SyncTargets(downstreamID uint, incoming []HealthTarget, at time.Time) error {
	settings, err := r.Settings()
	if err != nil {
		return err
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		var existing []HealthTarget
		if err := tx.Where("downstream_id = ?", downstreamID).Find(&existing).Error; err != nil {
			return err
		}
		byRemote := make(map[int64]HealthTarget, len(existing))
		for _, target := range existing {
			byRemote[target.DownstreamChannelID] = target
		}
		seen := make(map[int64]struct{}, len(incoming))
		for i := range incoming {
			target := incoming[i]
			target.DownstreamID = downstreamID
			target.LastSeenAt = at
			target.RetiredAt = nil
			seen[target.DownstreamChannelID] = struct{}{}
			if current, ok := byRemote[target.DownstreamChannelID]; ok {
				target.ID = current.ID
				target.Enabled = current.Enabled
				target.BackfillDelaySeconds = current.BackfillDelaySeconds
				target.StaleAfterSeconds = current.StaleAfterSeconds
				target.AvailabilityDegraded = current.AvailabilityDegraded
				target.AvailabilityOpen = current.AvailabilityOpen
				target.TTFTDegradedMS = current.TTFTDegradedMS
				target.PollIntervalSeconds = current.PollIntervalSeconds
				target.BackfillDelaySecondsOverride = current.BackfillDelaySecondsOverride
				target.StaleAfterSecondsOverride = current.StaleAfterSecondsOverride
				target.AvailabilityDegradedOverride = current.AvailabilityDegradedOverride
				target.AvailabilityOpenOverride = current.AvailabilityOpenOverride
				target.TTFTDegradedMSOverride = current.TTFTDegradedMSOverride
				target.PollIntervalSecondsOverride = current.PollIntervalSecondsOverride
				target.ThresholdOverridesJSON = current.ThresholdOverridesJSON
				target.StrategyHealthyStatesJSON = current.StrategyHealthyStatesJSON
				target.ProbePlanID = current.ProbePlanID
				target.AutoBackfillEnabled = current.AutoBackfillEnabled
				target.BackfillModel = current.BackfillModel
				target.BackfillAPIFormat = current.BackfillAPIFormat
				target.BackfillProbeGroup = current.BackfillProbeGroup
				target.LastCollectedAt = current.LastCollectedAt
				target.CreatedAt = current.CreatedAt
			} else {
				applyHealthTargetDefaults(&target, *settings)
			}
			if err := tx.Save(&target).Error; err != nil {
				return err
			}
		}
		for i := range existing {
			if _, ok := seen[existing[i].DownstreamChannelID]; ok || existing[i].RetiredAt != nil {
				continue
			}
			if err := tx.Model(&HealthTarget{}).Where("id = ?", existing[i].ID).Update("retired_at", at).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func applyHealthTargetDefaults(target *HealthTarget, settings HealthSettings) {
	if target.BackfillDelaySeconds <= 0 {
		target.BackfillDelaySeconds = settings.BackfillDelaySeconds
	}
	if target.StaleAfterSeconds <= 0 {
		target.StaleAfterSeconds = settings.StaleAfterSeconds
	}
	if target.AvailabilityDegraded <= 0 || target.AvailabilityDegraded > 1 {
		target.AvailabilityDegraded = settings.AvailabilityDegraded
	}
	if target.AvailabilityOpen <= 0 || target.AvailabilityOpen >= target.AvailabilityDegraded {
		target.AvailabilityOpen = settings.AvailabilityOpen
	}
	if target.TTFTDegradedMS <= 0 {
		target.TTFTDegradedMS = settings.TTFTDegradedMS
	}
	if target.PollIntervalSeconds <= 0 {
		target.PollIntervalSeconds = settings.PollIntervalSeconds
	}
	hydrateHealthTarget(target, settings)
}

func (r *Health) ListTargets(includeRetired bool) ([]HealthTarget, error) {
	return r.ListTargetsBounded(includeRetired, -1)
}

func (r *Health) ListTargetsBounded(includeRetired bool, limit int) ([]HealthTarget, error) {
	var list []HealthTarget
	q := r.nativeScope.targets(r.db).Limit(limit).Order("retired_at IS NOT NULL ASC").Order("name ASC")
	if !includeRetired {
		q = q.Where("retired_at IS NULL")
	}
	if err := q.Find(&list).Error; err != nil {
		return nil, err
	}
	settings, err := r.Settings()
	if err != nil {
		return nil, err
	}
	for i := range list {
		hydrateHealthTarget(&list[i], *settings)
		if list[i].ThresholdOverrides != nil && strings.TrimSpace(list[i].ThresholdOverridesJSON) == "" {
			list[i].ThresholdOverridesJSON = EncodeHealthThresholdPolicy(*list[i].ThresholdOverrides)
		}
	}
	return list, nil
}

func (r *Health) EnabledTargets() ([]HealthTarget, error) {
	var list []HealthTarget
	err := r.db.Where("enabled = ? AND remote_status = ? AND retired_at IS NULL", true, 1).
		Order("id ASC").Find(&list).Error
	if err != nil {
		return nil, err
	}
	settings, err := r.Settings()
	if err != nil {
		return nil, err
	}
	for i := range list {
		hydrateHealthTarget(&list[i], *settings)
	}
	return list, err
}

func (r *Health) FindTarget(id uint) (*HealthTarget, error) {
	var target HealthTarget
	if err := r.nativeScope.targets(r.db).First(&target, id).Error; err != nil {
		return nil, err
	}
	settings, err := r.Settings()
	if err != nil {
		return nil, err
	}
	hydrateHealthTarget(&target, *settings)
	return &target, nil
}

type HealthTargetUpdate struct {
	ID                   uint
	Enabled              bool
	BackfillDelaySeconds int
	StaleAfterSeconds    int
	AvailabilityDegraded float64
	AvailabilityOpen     float64
	TTFTDegradedMS       int64
}

type HealthTargetSettingsUpdate struct {
	ID                    uint
	Enabled               bool
	Overrides             HealthTargetOverrides
	ThresholdOverrides    *HealthThresholdPolicy
	StrategyHealthyStates []HealthState
	ProbePlanID           *uint
	AutoBackfillEnabled   bool
	BackfillModel         string
	BackfillAPIFormat     string
	BackfillProbeGroup    string
}

func (r *Health) ListProbePlans() ([]HealthProbePlan, error) {
	var plans []HealthProbePlan
	if err := r.nativeScope.upstream(r.db, "upstream_channel_id", false).Order("name ASC, id ASC").Find(&plans).Error; err != nil {
		return nil, err
	}
	return plans, nil
}

func (plan HealthProbePlan) ValidateOptions() error {
	_, _, err := (connector.HealthProbeRequest{
		Model: plan.Model, APIFormat: plan.APIFormat,
		MaxOutputTokens: plan.MaxOutputTokens, ReasoningEffort: plan.ReasoningEffort,
	}).ResolveProbeOptions()
	return err
}

func (r *Health) CreateProbePlan(plan HealthProbePlan) (*HealthProbePlan, error) {
	unlock := LockProbeKeyAccount(plan.UpstreamChannelID)
	defer unlock()
	plan.ID = 0
	plan.Name = strings.TrimSpace(plan.Name)
	plan.Model = strings.TrimSpace(plan.Model)
	plan.APIFormat = strings.TrimSpace(plan.APIFormat)
	if err := plan.ValidateOptions(); err != nil {
		return nil, err
	}
	plan.UpstreamChannelName = strings.TrimSpace(plan.UpstreamChannelName)
	plan.UpstreamKeyName = strings.TrimSpace(plan.UpstreamKeyName)
	if err := r.db.Transaction(func(tx *gorm.DB) error {
		if err := probeKeyAccountTx(tx, plan.UpstreamChannelID); err != nil {
			return err
		}
		if err := validateProbeKeyOwnership(tx, plan); err != nil {
			return err
		}
		if err := tx.Create(&plan).Error; err != nil {
			return err
		}
		return attachProbePlanKey(tx, plan)
	}); err != nil {
		return nil, err
	}
	return &plan, nil
}

func (r *Health) UpdateProbePlan(plan HealthProbePlan) (*HealthProbePlan, error) {
	unlockPlan := lockProbePlan(plan.ID)
	defer unlockPlan()
	var source HealthProbePlan
	if err := r.db.First(&source, plan.ID).Error; err != nil {
		return nil, err
	}
	accountIDs := []uint{source.UpstreamChannelID}
	if source.UpstreamChannelID != plan.UpstreamChannelID {
		accountIDs = append(accountIDs, plan.UpstreamChannelID)
	}
	sort.Slice(accountIDs, func(i, j int) bool { return accountIDs[i] < accountIDs[j] })
	for _, id := range accountIDs {
		unlock := LockProbeKeyAccount(id)
		defer unlock()
	}
	var current HealthProbePlan
	err := r.db.Transaction(func(tx *gorm.DB) error {
		for _, id := range accountIDs {
			if err := probeKeyAccountTx(tx, id); err != nil {
				return err
			}
		}
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := query.First(&current, plan.ID).Error; err != nil {
			return err
		}
		if current.UpstreamChannelID != source.UpstreamChannelID || current.UpstreamKeyID != source.UpstreamKeyID || !current.UpdatedAt.Equal(source.UpdatedAt) {
			return errors.New("探测计划已变化，请重新读取后修改")
		}
		if err := validateProbeKeyOwnership(tx, plan); err != nil {
			return err
		}
		if current.UpstreamChannelID != plan.UpstreamChannelID || current.UpstreamKeyID != plan.UpstreamKeyID {
			if err := releaseProbePlanKey(tx, current); err != nil {
				return err
			}
		}
		current.Name = strings.TrimSpace(plan.Name)
		current.Enabled, current.ProbeOnly = plan.Enabled, plan.ProbeOnly
		current.UpstreamChannelID, current.UpstreamKeyID = plan.UpstreamChannelID, plan.UpstreamKeyID
		current.UpstreamChannelName, current.UpstreamKeyName = strings.TrimSpace(plan.UpstreamChannelName), strings.TrimSpace(plan.UpstreamKeyName)
		current.Model, current.APIFormat = strings.TrimSpace(plan.Model), strings.TrimSpace(plan.APIFormat)
		// Older clients omit these fields. Merge under the plan lock.
		if plan.MaxOutputTokens != 0 {
			current.MaxOutputTokens = plan.MaxOutputTokens
		}
		if plan.ReasoningEffort != "" {
			current.ReasoningEffort = plan.ReasoningEffort
		}
		if err := current.ValidateOptions(); err != nil {
			return err
		}
		current.RestoreValidated, current.ValidatedGroupKey, current.ValidatedGroupName = plan.RestoreValidated, plan.ValidatedGroupKey, plan.ValidatedGroupName
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		return attachProbePlanKey(tx, current)
	})
	if err != nil {
		return nil, err
	}
	return &current, nil
}

// UpdateProbePlanModel deliberately updates only model (and GORM's updated_at).
// It does not save a fetched snapshot, overwrite unrelated concurrent edits, or upsert IDs.
func (r *Health) UpdateProbePlanModel(id uint, model string) (*HealthProbePlan, error) {
	if id == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return nil, errors.New("探测模型不能为空")
	}
	unlock := lockProbePlan(id)
	defer unlock()
	var current HealthProbePlan
	err := r.db.Transaction(func(tx *gorm.DB) error {
		query := tx
		if tx.Dialector.Name() != "sqlite" {
			query = query.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if err := query.First(&current, id).Error; err != nil {
			return err
		}
		current.Model = model
		if err := current.ValidateOptions(); err != nil {
			return err
		}
		return tx.Model(&current).Update("model", model).Error
	})
	if err != nil {
		return nil, err
	}
	return &current, nil
}

func (r *Health) DeleteProbePlan(id uint) error {
	unlockPlan := lockProbePlan(id)
	defer unlockPlan()
	var source HealthProbePlan
	if err := r.db.First(&source, id).Error; err != nil {
		return err
	}
	unlock := LockProbeKeyAccount(source.UpstreamChannelID)
	defer unlock()
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := probeKeyAccountTx(tx, source.UpstreamChannelID); err != nil {
			return err
		}
		var plan HealthProbePlan
		if err := tx.First(&plan, id).Error; err != nil {
			return err
		}
		if plan.UpstreamChannelID != source.UpstreamChannelID {
			return errors.New("探测计划已变化，请重新读取")
		}
		if err := releaseProbePlanKey(tx, plan); err != nil {
			return err
		}
		if err := tx.Model(&HealthTarget{}).
			Where("probe_plan_id = ?", id).
			Updates(map[string]any{
				"probe_plan_id":         nil,
				"auto_backfill_enabled": false,
			}).Error; err != nil {
			return err
		}
		return tx.Delete(&plan).Error
	})
}

func intOverride(defaultValue int, override *int) int {
	if override != nil {
		return *override
	}
	return defaultValue
}

func int64Override(defaultValue int64, override *int64) int64 {
	if override != nil {
		return *override
	}
	return defaultValue
}

func intIntervalOverride(defaultValue int, override *int) int {
	if override != nil {
		return *override
	}
	return defaultValue
}

func floatOverride(defaultValue float64, override *float64) float64 {
	if override != nil {
		return *override
	}
	return defaultValue
}

func (r *Health) UpdateSettings(settings HealthSettings, updates []HealthTargetSettingsUpdate) error {
	normalizeHealthSettings(&settings)
	return r.db.Transaction(func(tx *gorm.DB) error {
		var current HealthSettings
		currentExists := false
		if err := tx.First(&current, 1).Error; err == nil {
			normalizeHealthSettings(&current)
			currentExists = true
			settings.PolicyVersion = current.PolicyVersion
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		policyChanged := currentExists &&
			EncodeHealthThresholdPolicy(current.Thresholds) != EncodeHealthThresholdPolicy(settings.Thresholds)

		byID := make(map[uint]HealthTargetSettingsUpdate, len(updates))
		requestedPlanIDs := make(map[uint]struct{})
		for _, update := range updates {
			strategyHealthyStates, err := NormalizeStrategyHealthyStates(update.StrategyHealthyStates)
			if err != nil {
				return err
			}
			update.StrategyHealthyStates = strategyHealthyStates
			if update.ID != 0 {
				byID[update.ID] = update
			}
			if update.ProbePlanID != nil {
				requestedPlanIDs[*update.ProbePlanID] = struct{}{}
			}
		}
		if len(requestedPlanIDs) > 0 {
			ids := make([]uint, 0, len(requestedPlanIDs))
			for id := range requestedPlanIDs {
				if id == 0 {
					return gorm.ErrRecordNotFound
				}
				ids = append(ids, id)
			}
			var count int64
			if err := tx.Model(&HealthProbePlan{}).Where("id IN ?", ids).Count(&count).Error; err != nil {
				return err
			}
			if count != int64(len(ids)) {
				return gorm.ErrRecordNotFound
			}
		}
		var targets []HealthTarget
		if err := tx.Find(&targets).Error; err != nil {
			return err
		}
		for _, target := range targets {
			before := target
			if currentExists {
				hydrateHealthTarget(&before, current)
			} else {
				hydrateHealthTarget(&before, settings)
			}
			if update, ok := byID[target.ID]; ok {
				target.Enabled = update.Enabled
				target.ProbePlanID = update.ProbePlanID
				target.AutoBackfillEnabled = update.AutoBackfillEnabled
				target.BackfillModel = strings.TrimSpace(update.BackfillModel)
				target.BackfillAPIFormat = strings.TrimSpace(update.BackfillAPIFormat)
				target.BackfillProbeGroup = strings.TrimSpace(update.BackfillProbeGroup)
				target.BackfillDelaySecondsOverride = update.Overrides.BackfillDelaySeconds
				target.StaleAfterSecondsOverride = update.Overrides.StaleAfterSeconds
				target.AvailabilityDegradedOverride = update.Overrides.AvailabilityDegraded
				target.AvailabilityOpenOverride = update.Overrides.AvailabilityOpen
				target.TTFTDegradedMSOverride = update.Overrides.TTFTDegradedMS
				target.PollIntervalSecondsOverride = update.Overrides.PollIntervalSeconds
				target.ThresholdOverrides = update.ThresholdOverrides
				target.StrategyHealthyStatesJSON = EncodeStrategyHealthyStates(update.StrategyHealthyStates)
				target.StrategyHealthyStates = StrategyHealthyStates(target)
				if target.ThresholdOverrides == nil {
					hasLegacyThresholdOverride := update.Overrides.StaleAfterSeconds != nil ||
						update.Overrides.AvailabilityDegraded != nil ||
						update.Overrides.AvailabilityOpen != nil ||
						update.Overrides.TTFTDegradedMS != nil
					if hasLegacyThresholdOverride {
						legacyTarget := HealthTarget{
							StaleAfterSecondsOverride:    update.Overrides.StaleAfterSeconds,
							AvailabilityDegradedOverride: update.Overrides.AvailabilityDegraded,
							AvailabilityOpenOverride:     update.Overrides.AvailabilityOpen,
							TTFTDegradedMSOverride:       update.Overrides.TTFTDegradedMS,
						}
						target.ThresholdOverrides = HealthThresholdPolicyOverrideFromLegacy(legacyTarget, settings.Thresholds)
					}
				}
				if target.ThresholdOverrides != nil {
					NormalizeHealthThresholdPolicy(target.ThresholdOverrides)
					target.ThresholdOverridesJSON = EncodeHealthThresholdPolicy(*target.ThresholdOverrides)
					stale := target.ThresholdOverrides.Unknown.StaleAfterSeconds
					degraded := target.ThresholdOverrides.Degraded.AvailabilityEnter
					open := target.ThresholdOverrides.Open.AvailabilityEnter
					ttft := target.ThresholdOverrides.Degraded.TTFTEnterMS
					target.StaleAfterSecondsOverride = &stale
					target.AvailabilityDegradedOverride = &degraded
					target.AvailabilityOpenOverride = &open
					target.TTFTDegradedMSOverride = &ttft
				} else {
					target.ThresholdOverridesJSON = ""
					target.StaleAfterSecondsOverride = nil
					target.AvailabilityDegradedOverride = nil
					target.AvailabilityOpenOverride = nil
					target.TTFTDegradedMSOverride = nil
				}
			}
			target.BackfillDelaySeconds = intOverride(settings.BackfillDelaySeconds, target.BackfillDelaySecondsOverride)
			target.PollIntervalSeconds = intIntervalOverride(settings.PollIntervalSeconds, target.PollIntervalSecondsOverride)
			hydrateHealthTarget(&target, settings)
			if EncodeHealthThresholdPolicy(before.EffectiveThresholds) != EncodeHealthThresholdPolicy(target.EffectiveThresholds) {
				policyChanged = true
			}

			result := tx.Model(&HealthTarget{}).Where("id = ?", target.ID).Updates(map[string]any{
				"enabled":                         target.Enabled,
				"probe_plan_id":                   target.ProbePlanID,
				"auto_backfill_enabled":           target.AutoBackfillEnabled,
				"backfill_model":                  target.BackfillModel,
				"backfill_api_format":             target.BackfillAPIFormat,
				"backfill_probe_group":            target.BackfillProbeGroup,
				"backfill_delay_seconds":          target.BackfillDelaySeconds,
				"stale_after_seconds":             target.StaleAfterSeconds,
				"availability_degraded":           target.AvailabilityDegraded,
				"availability_open":               target.AvailabilityOpen,
				"ttft_degraded_ms":                target.TTFTDegradedMS,
				"poll_interval_seconds":           target.PollIntervalSeconds,
				"backfill_delay_seconds_override": target.BackfillDelaySecondsOverride,
				"stale_after_seconds_override":    target.StaleAfterSecondsOverride,
				"availability_degraded_override":  target.AvailabilityDegradedOverride,
				"availability_open_override":      target.AvailabilityOpenOverride,
				"ttft_degraded_ms_override":       target.TTFTDegradedMSOverride,
				"poll_interval_seconds_override":  target.PollIntervalSecondsOverride,
				"threshold_overrides_json":        target.ThresholdOverridesJSON,
				"strategy_healthy_states_json":    target.StrategyHealthyStatesJSON,
			})
			if result.Error != nil {
				return result.Error
			}
		}
		if currentExists && policyChanged {
			settings.PolicyVersion = current.PolicyVersion + 1
		}
		settings.ID = 1
		settings.ThresholdsJSON = EncodeHealthThresholdPolicy(settings.Thresholds)
		return tx.Save(&settings).Error
	})
}

func (r *Health) UpdateTargets(updates []HealthTargetUpdate) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		for _, update := range updates {
			if update.ID == 0 {
				continue
			}
			target := HealthTarget{
				BackfillDelaySeconds: update.BackfillDelaySeconds,
				StaleAfterSeconds:    update.StaleAfterSeconds,
				AvailabilityDegraded: update.AvailabilityDegraded,
				AvailabilityOpen:     update.AvailabilityOpen,
				TTFTDegradedMS:       update.TTFTDegradedMS,
			}
			settings, err := r.Settings()
			if err != nil {
				return err
			}
			applyHealthTargetDefaults(&target, *settings)
			override := target.EffectiveThresholds
			target.ThresholdOverridesJSON = EncodeHealthThresholdPolicy(override)
			result := tx.Model(&HealthTarget{}).Where("id = ?", update.ID).Updates(map[string]any{
				"enabled":                         update.Enabled,
				"backfill_delay_seconds":          target.BackfillDelaySeconds,
				"stale_after_seconds":             target.StaleAfterSeconds,
				"availability_degraded":           target.AvailabilityDegraded,
				"availability_open":               target.AvailabilityOpen,
				"ttft_degraded_ms":                target.TTFTDegradedMS,
				"backfill_delay_seconds_override": target.BackfillDelaySeconds,
				"stale_after_seconds_override":    target.StaleAfterSeconds,
				"availability_degraded_override":  target.AvailabilityDegraded,
				"availability_open_override":      target.AvailabilityOpen,
				"ttft_degraded_ms_override":       target.TTFTDegradedMS,
				"threshold_overrides_json":        target.ThresholdOverridesJSON,
			})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected == 0 {
				return gorm.ErrRecordNotFound
			}
		}
		return nil
	})
}

func (r *Health) MarkTargetsCollected(targetIDs []uint, at time.Time) error {
	if len(targetIDs) == 0 {
		return nil
	}
	return r.db.Model(&HealthTarget{}).Where("id IN ?", targetIDs).Update("last_collected_at", at).Error
}

func (r *Health) CollectionStart(downstreamID uint, fallback time.Time) (time.Time, error) {
	// 先取该下游的 target id（小表，走 downstream_id 索引），再单独查大表。
	// 原来的 JOIN 会让 MySQL 走 (target_id, source, source_record_id) 唯一索引
	// 并对数万行做 filesort，实测 9s+ 的超慢查询正是它；拆成两步后可直接用
	// (source, started_at) 索引反向扫描，几乎 O(1)。
	var targetIDs []uint
	if err := r.db.Model(&HealthTarget{}).Where("downstream_id = ?", downstreamID).Pluck("id", &targetIDs).Error; err != nil {
		return fallback, err
	}
	if len(targetIDs) == 0 {
		return fallback, nil
	}
	var latest struct {
		StartedAt time.Time
	}
	result := r.db.Model(&HealthObservation{}).
		Select("started_at").
		Where("target_id IN ? AND source = ?", targetIDs, "downstream").
		Order("started_at DESC").
		Limit(1).
		Find(&latest)
	if result.Error != nil {
		return fallback, result.Error
	}
	if result.RowsAffected == 0 {
		return fallback, nil
	}
	// Re-read a short overlap so delayed downstream records are not skipped.
	return latest.StartedAt.Add(-2 * time.Minute), nil
}

func (r *Health) UpsertObservations(observations []HealthObservation) (int64, error) {
	if len(observations) == 0 {
		return 0, nil
	}
	conflictColumns := []clause.Column{
		{Name: "target_id"},
		{Name: "source"},
		{Name: "source_record_id"},
	}
	result := r.db.Clauses(clause.OnConflict{
		Columns: conflictColumns,
		DoUpdates: clause.AssignmentColumns([]string{
			"total_latency_ms",
			"output_duration_ms",
			"output_tps",
			"output_tps_estimated",
		}),
		Where: clause.Where{Exprs: []clause.Expression{
			clause.Expr{SQL: "health_observations.output_tps IS NULL AND excluded.output_tps IS NOT NULL"},
		}},
	}).CreateInBatches(observations, 200)
	if result.Error != nil {
		return result.RowsAffected, result.Error
	}
	// Historical compatible collectors could have treated a billed stream as
	// success without terminal evidence. An authoritative replay must be able to
	// correct that classification, while retaining bindings and reconciled usage.
	corrections := make([]HealthObservation, 0)
	for _, observation := range observations {
		if observation.Source == "downstream" && (observation.FailureOrigin == "unknown_outcome" || observation.FailureOrigin == "ignored_outcome" || observation.FailureOrigin == "health_ignored_failure") {
			corrections = append(corrections, observation)
		}
	}
	if len(corrections) > 0 {
		corrected := r.db.Clauses(clause.OnConflict{
			Columns:   conflictColumns,
			DoUpdates: clause.AssignmentColumns([]string{"success", "status_code", "error_class", "failure_origin", "reconcile_status", "output_tps", "output_duration_ms", "output_tps_estimated"}),
		}).CreateInBatches(corrections, 200)
		if corrected.Error != nil {
			return result.RowsAffected, corrected.Error
		}
	}

	groupBackfills := make([]HealthObservation, 0, len(observations))
	for _, observation := range observations {
		if observation.Source == "downstream" && strings.TrimSpace(observation.DownstreamGroup) != "" {
			groupBackfills = append(groupBackfills, observation)
		}
	}
	if len(groupBackfills) == 0 {
		return result.RowsAffected, nil
	}
	groupResult := r.db.Clauses(clause.OnConflict{
		Columns:   conflictColumns,
		DoUpdates: clause.AssignmentColumns([]string{"downstream_group"}),
	}).CreateInBatches(groupBackfills, 200)
	return result.RowsAffected, groupResult.Error
}

func (r *Health) SaveObservation(observation *HealthObservation) error {
	return r.db.Save(observation).Error
}

func (r *Health) PendingObservations(before time.Time, limit int) ([]HealthObservation, error) {
	if limit <= 0 {
		limit = 200
	}
	query := r.db.Model(&HealthObservation{})
	if r.db.Dialector.Name() == "mysql" {
		query = query.Table("health_observations FORCE INDEX (idx_health_observation_pending_v2)")
	}
	var list []HealthObservation
	err := query.Where("source = ? AND reconcile_status = ? AND reconcile_attempts < 3 AND started_at <= ?",
		"downstream", "pending", before).
		Order("started_at ASC").Limit(limit).Find(&list).Error
	return list, err
}

// ProbeRetryAttempt marks a non-final physical attempt. Existing active_probe
// rows remain final observations; time proximity cannot identify old retries.
const ProbeRetryAttempt = "active_probe_retry"

// Filter before pagination, aggregation and projections that omit match_confidence.
// Legacy observations may have NULL instead of an empty marker.
func healthVerdicts(db *gorm.DB) *gorm.DB {
	return db.Where("(match_confidence IS NULL OR match_confidence <> ?)", ProbeRetryAttempt)
}

func (r *Health) Observations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := healthVerdicts(r.db).Where("target_id IN ? AND started_at >= ? AND started_at < ?", targetIDs, start, end).
		Order("started_at ASC").Find(&list).Error
	return list, err
}

func (r *Health) OverviewObservations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	return r.OverviewObservationsBounded(targetIDs, start, end, -1)
}

// OverviewObservationsBounded limits retained rows for a diagnostic query. A
// caller uses one extra row to distinguish a complete result from a scan cap.
func (r *Health) OverviewObservationsBounded(targetIDs []uint, start, end time.Time, limit int) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.scopedObservations(healthVerdicts(r.db)).Limit(limit).Select([]string{
		"target_id",
		"source",
		"downstream_group",
		"success",
		"status_code",
		"error_class",
		"failure_origin",
		"upstream_record_id",
		"started_at",
		"first_token_ms",
		"total_latency_ms",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"output_tps",
	}).Where("target_id IN ? AND started_at >= ? AND started_at < ?", targetIDs, start, end).
		Find(&list).Error
	return list, err
}

type ProbeConsumptionObservation struct {
	ProbeRequestID   string
	ProbePlanID      *uint
	Success          bool
	PromptTokens     *int64
	CompletionTokens *int64
	CacheTokens      *int64
	StartedAt        time.Time
	MatchConfidence  string
}

func (r *Health) ProbeConsumptionObservations(start, end time.Time) ([]ProbeConsumptionObservation, error) {
	var list []ProbeConsumptionObservation
	query := r.db.Model(&HealthObservation{})
	if r.nativeScope != nil {
		query = r.nativeScope.upstream(query, "upstream_channel_id", false)
	}
	err := query.Select([]string{
		"probe_request_id",
		"probe_plan_id",
		"success",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"started_at",
		"match_confidence",
	}).Where(
		"source = ? AND match_confidence IN ? AND started_at >= ? AND started_at < ?",
		"upstream", []string{"active_probe", ProbeRetryAttempt}, start, end,
	).Order("started_at ASC").Find(&list).Error
	return list, err
}

func (r *Health) UpsertProbeUsageRecords(records []HealthProbeUsageRecord) error {
	if len(records) == 0 {
		return nil
	}
	return r.db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "usage_key"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"upstream_channel_id",
			"upstream_key_id",
			"upstream_record_id",
			"model_name",
			"group_name",
			"quota",
			"quota_per_unit",
			"actual_cost",
			"prompt_tokens",
			"completion_tokens",
			"cache_tokens",
			"used_at",
			"collected_at",
			"updated_at",
		}),
	}).Create(&records).Error
}

type ProbeUsageAggregateRow struct {
	ProbePlanID      *uint   `gorm:"column:probe_plan_id"`
	UsageRecordCount int     `gorm:"column:usage_record_count"`
	ActualCost       float64 `gorm:"column:actual_cost"`
}

func (r *Health) ProbeUsageAggregates(start, end time.Time) ([]ProbeUsageAggregateRow, error) {
	var rows []ProbeUsageAggregateRow
	err := r.nativeScope.upstream(r.db.Model(&HealthProbeUsageRecord{}), "upstream_channel_id", false).
		Select("probe_plan_id, COUNT(*) AS usage_record_count, COALESCE(SUM(actual_cost), 0) AS actual_cost").
		Where("used_at >= ? AND used_at < ?", start, end).
		Group("probe_plan_id").Scan(&rows).Error
	return rows, err
}
func (r *Health) ProbeUsageRecords(start, end time.Time) ([]HealthProbeUsageRecord, error) {
	var list []HealthProbeUsageRecord
	err := r.db.Where("used_at >= ? AND used_at < ?", start, end).
		Order("used_at ASC, id ASC").
		Find(&list).Error
	return list, err
}

func (r *Health) MetricObservations(targetIDs []uint, start, end time.Time) ([]HealthObservation, error) {
	if len(targetIDs) == 0 {
		return nil, nil
	}
	var list []HealthObservation
	err := r.scopedObservations(healthVerdicts(r.db)).Select([]string{
		"target_id",
		"source",
		"probe_plan_id",
		"success",
		"status_code",
		"error_class",
		"failure_origin",
		"started_at",
		"first_token_ms",
		"total_latency_ms",
		"prompt_tokens",
		"completion_tokens",
		"cache_tokens",
		"output_tps",
		"match_confidence",
		"collected_at",
	}).Where("target_id IN ? AND started_at >= ? AND started_at < ?", targetIDs, start, end).
		Find(&list).Error
	return list, err
}

type LatestHealthObservationTimes struct {
	Downstream *time.Time
	Upstream   *time.Time
}

func (r *Health) LatestObservationTimes(targetIDs []uint) (map[uint]LatestHealthObservationTimes, error) {
	result := make(map[uint]LatestHealthObservationTimes, len(targetIDs))
	if len(targetIDs) == 0 {
		return result, nil
	}
	if r.db.Dialector.Name() == "sqlite" {
		var rows []struct {
			TargetID   uint
			Source     string
			LatestUnix int64 `gorm:"column:latest_unix"`
		}
		err := r.db.Model(&HealthObservation{}).
			Select("target_id, source, MAX(unixepoch(started_at)) AS latest_unix").
			Where("target_id IN ? AND source IN ?", targetIDs, []string{"downstream", "upstream"}).
			Where("failure_origin IS NULL OR failure_origin NOT IN ?", []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure"}).
			Where("source = ? OR match_confidence = ?", "downstream", "active_probe").
			Group("target_id, source").
			Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			entry := result[row.TargetID]
			value := time.Unix(row.LatestUnix, 0)
			if row.Source == "downstream" {
				entry.Downstream = &value
			} else if row.Source == "upstream" {
				entry.Upstream = &value
			}
			result[row.TargetID] = entry
		}
		return result, nil
	}
	var rows []struct {
		TargetID uint
		Source   string
		LatestAt time.Time `gorm:"column:latest_at"`
	}
	query := r.db.Model(&HealthObservation{})
	if r.db.Dialector.Name() == "mysql" {
		query = query.Table("health_observations FORCE INDEX (idx_health_observation_target_source_started)")
	}
	err := query.Select("target_id, source, MAX(started_at) AS latest_at").
		Where("target_id IN ? AND source IN ?", targetIDs, []string{"downstream", "upstream"}).
		Where("failure_origin IS NULL OR failure_origin NOT IN ?", []string{"unknown_outcome", "ignored_outcome", "health_ignored_failure"}).
		Where("source = ? OR match_confidence = ?", "downstream", "active_probe").
		Group("target_id, source").
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		entry := result[row.TargetID]
		value := row.LatestAt
		switch row.Source {
		case "downstream":
			entry.Downstream = &value
		case "upstream":
			entry.Upstream = &value
		}
		result[row.TargetID] = entry
	}
	return result, nil
}

// RecoveryObservations returns only the recent evidence needed to evaluate a
// channel recovering from open/half-open. It intentionally bounds the result;
// the full history remains available through Observations and is never deleted.
func (r *Health) RecoveryObservations(targetID uint, start, end time.Time, policy HealthThresholdPolicy) ([]HealthObservation, error) {
	NormalizeHealthThresholdPolicy(&policy)
	useActiveProbes := false
	var probe HealthObservation
	err := r.db.Select("id").
		Where("target_id = ? AND source = ? AND match_confidence = ? AND started_at >= ? AND started_at < ?",
			targetID, "upstream", "active_probe", start, end).
		Order("started_at DESC").Take(&probe).Error
	switch {
	case err == nil:
		useActiveProbes = true
	case !errors.Is(err, gorm.ErrRecordNotFound):
		return nil, err
	}
	baseQuery := func() *gorm.DB {
		query := r.db.Where("target_id = ? AND started_at >= ? AND started_at < ?", targetID, start, end)
		if useActiveProbes {
			return query.Where("source = ? AND match_confidence = ?", "upstream", "active_probe")
		}
		query = query.Where("source = ?", "downstream")
		filter := policy.ObservationFilter
		if len(filter.IgnoredStatusCodes) > 0 {
			query = query.Where("success = ? OR status_code NOT IN ?", true, filter.IgnoredStatusCodes)
		}
		if filter.IgnoreClientCancelled {
			query = query.Where("success = ? OR error_class <> ?", true, "client_cancelled")
		}
		return query
	}
	latestLimit := policy.HalfOpen.ConsecutiveProbeSuccesses + 1
	if latestLimit < 1 {
		latestLimit = 1
	}
	var latest []HealthObservation
	if err := baseQuery().Order("started_at DESC, id DESC").Limit(latestLimit).Find(&latest).Error; err != nil {
		return nil, err
	}
	var failures []HealthObservation
	if policy.HalfOpen.MaximumFailures > 0 {
		if err := baseQuery().Where("success = ?", false).
			Order("started_at DESC, id DESC").
			Limit(policy.HalfOpen.MaximumFailures).
			Find(&failures).Error; err != nil {
			return nil, err
		}
	}
	byID := make(map[uint]HealthObservation, len(latest)+len(failures))
	for _, row := range append(latest, failures...) {
		byID[row.ID] = row
	}
	list := make([]HealthObservation, 0, len(byID))
	for _, row := range byID {
		list = append(list, row)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].StartedAt.Equal(list[j].StartedAt) {
			return list[i].ID < list[j].ID
		}
		return list[i].StartedAt.Before(list[j].StartedAt)
	})
	return list, nil
}

func (r *Health) ObservationsPage(targetID uint, start, end time.Time, page, pageSize int) ([]HealthObservation, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 50
	}
	if pageSize > 200 {
		pageSize = 200
	}
	q := r.scopedObservations(healthVerdicts(r.db.Model(&HealthObservation{}))).
		Where("target_id = ? AND started_at >= ? AND started_at < ?", targetID, start, end)
	var total int64
	if err := q.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var list []HealthObservation
	err := q.Order("started_at DESC").Offset((page - 1) * pageSize).Limit(pageSize).Find(&list).Error
	return list, total, err
}

func (r *Health) LatestObservation(targetID uint, source string) (*HealthObservation, error) {
	var observation HealthObservation
	q := healthVerdicts(r.db).Where("target_id = ?", targetID)
	if source != "" {
		q = q.Where("source = ?", source)
	}
	if err := q.Order("started_at DESC").Take(&observation).Error; err != nil {
		return nil, err
	}
	return &observation, nil
}

func (r *Health) Snapshot(targetID uint) (*HealthSnapshot, error) {
	var snapshot HealthSnapshot
	if err := r.db.First(&snapshot, "target_id = ?", targetID).Error; err != nil {
		return nil, err
	}
	return &snapshot, nil
}

func (r *Health) ListSnapshots() ([]HealthSnapshot, error) {
	var list []HealthSnapshot
	q := r.db
	if r.nativeScope != nil {
		q = q.Where("target_id IN (?)", r.nativeScope.targets(r.db.Model(&HealthTarget{})).Select("id"))
	}
	err := q.Order("target_id ASC").Find(&list).Error
	if r.nativeScope != nil {
		for i := range list {
			list[i].Reason = ""
		}
	}
	return list, err
}

func (r *Health) SaveSnapshot(snapshot *HealthSnapshot) (*HealthStateTransition, error) {
	var transition *HealthStateTransition
	err := r.db.Transaction(func(tx *gorm.DB) error {
		var previous HealthSnapshot
		err := tx.First(&previous, "target_id = ?", snapshot.TargetID).Error
		switch {
		case err == nil:
			if previous.State == snapshot.State {
				snapshot.StateSince = previous.StateSince
			} else {
				transition = &HealthStateTransition{
					TargetID: snapshot.TargetID, FromState: previous.State, ToState: snapshot.State,
					Reason: snapshot.Reason, ChangedAt: snapshot.EvaluatedAt,
				}
				if err := tx.Create(transition).Error; err != nil {
					return err
				}
			}
		case errors.Is(err, gorm.ErrRecordNotFound):
			if snapshot.StateSince.IsZero() {
				snapshot.StateSince = snapshot.EvaluatedAt
			}
		default:
			return err
		}
		if snapshot.StateSince.IsZero() {
			snapshot.StateSince = snapshot.EvaluatedAt
		}
		return tx.Save(snapshot).Error
	})
	return transition, err
}

func (r *Health) Transitions(targetID uint, limit int) ([]HealthStateTransition, error) {
	if limit <= 0 {
		limit = 100
	}
	var list []HealthStateTransition
	err := r.db.Where("target_id = ?", targetID).Order("changed_at DESC").Limit(limit).Find(&list).Error
	if r.nativeScope != nil {
		for i := range list {
			list[i].Reason = ""
		}
	}
	return list, err
}

func (r *Health) DeleteObservationsBefore(cutoff time.Time) (int64, error) {
	result := r.db.Where("started_at < ?", cutoff).Delete(&HealthObservation{})
	return result.RowsAffected, result.Error
}

func (r *Health) DeleteProbeUsageBefore(cutoff time.Time) (int64, error) {
	result := r.db.Where("used_at < ?", cutoff).Delete(&HealthProbeUsageRecord{})
	return result.RowsAffected, result.Error
}

func SortedTargetIDs(targets []HealthTarget) []uint {
	ids := make([]uint, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
