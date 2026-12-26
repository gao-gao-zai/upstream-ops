package storage

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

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
			Where("probe_plan_id = ? OR demand_probe_plan_id = ?", id, id).
			Updates(map[string]any{
				"probe_plan_id":         nil,
				"demand_probe_plan_id":  nil,
				"demand_probe_group":    "",
				"auto_backfill_enabled": false,
			}).Error; err != nil {
			return err
		}
		return tx.Delete(&plan).Error
	})
}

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
	if err := r.nativeScope.upstream(r.db, "upstream_channel_id", false).
		Select("id", "upstream_channel_id", "upstream_key_id", "upstream_key_name", "created_at").
		Where("probe_only = ?", true).Order("id ASC").Find(&plans).Error; err != nil {
		return err
	}
	byKey := map[string][]HealthProbePlan{}
	for _, plan := range plans {
		if plan.UpstreamChannelID > 0 && plan.UpstreamKeyID > 0 {
			ref := fmt.Sprintf("%d:%d", plan.UpstreamChannelID, plan.UpstreamKeyID)
			byKey[ref] = append(byKey[ref], plan)
		}
	}
	if len(byKey) == 0 {
		return nil
	}
	return r.db.Transaction(func(tx *gorm.DB) error {
		// Once backfilled, avoid re-reading accounts and attempting a write
		// per key. Keep OnConflict below for concurrent first-time inserts.
		for refs := range slices.Chunk(slices.Collect(maps.Keys(byKey)), 500) {
			var existing []string
			if err := tx.Model(&HealthProbeKey{}).Where("key_ref IN ?", refs).Pluck("key_ref", &existing).Error; err != nil {
				return err
			}
			for _, ref := range existing {
				delete(byKey, ref)
			}
		}
		ids := make(map[uint]struct{})
		for _, owners := range byKey {
			ids[owners[0].UpstreamChannelID] = struct{}{}
		}
		versions, err := probeAccountVersions(tx, ids)
		if err != nil {
			return err
		}
		for ref, owners := range byKey {
			first := owners[0]
			version, ok := versions[first.UpstreamChannelID]
			if !ok {
				continue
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
				Name: first.UpstreamKeyName, Source: "legacy", AccountVersion: version, State: state, ProbePlanID: owner, CreatedAt: first.CreatedAt}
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

func probeAccountVersions(db *gorm.DB, ids map[uint]struct{}) (map[uint]string, error) {
	versions := make(map[uint]string, len(ids))
	for batch := range slices.Chunk(slices.Collect(maps.Keys(ids)), 500) {
		var accounts []Channel
		if err := db.Select("id", "type", "site_url", "relay_urls", "username", "credential_mode", "probe_identity_epoch").
			Where("id IN ?", batch).Find(&accounts).Error; err != nil {
			return nil, err
		}
		for i := range accounts {
			versions[accounts[i].ID] = ProbeAccountVersion(&accounts[i])
		}
	}
	return versions, nil
}

func (r *Health) ListProbeKeys() ([]HealthProbeKey, error) {
	var list []HealthProbeKey
	err := r.nativeScope.upstream(r.db, "upstream_channel_id", false).Order("id ASC").Find(&list).Error
	if err != nil {
		return nil, err
	}
	ids := make(map[uint]struct{})
	for i := range list {
		ids[list[i].UpstreamChannelID] = struct{}{}
	}
	versions, err := probeAccountVersions(r.db, ids)
	if err != nil {
		return nil, err
	}
	for i := range list {
		if version, ok := versions[list[i].UpstreamChannelID]; !ok || list[i].AccountVersion != version {
			list[i].State = "review"
		}
	}
	return list, err
}

// ProbeKeysForUsage returns all lifecycle states for one account version.
// The caller checks the current account identity separately before writing.
func (r *Health) ProbeKeysForUsage(channelID uint, version string) ([]HealthProbeKey, error) {
	var keys []HealthProbeKey
	err := r.nativeScope.upstream(r.db, "upstream_channel_id", false).
		Where("upstream_channel_id = ? AND account_version = ?", channelID, version).
		Order("id ASC").Find(&keys).Error
	return keys, err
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
