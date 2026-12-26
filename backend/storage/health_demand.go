package storage

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"gorm.io/gorm"
)

var ErrDemandAssignment = errors.New("按需补测设置无效")

// Omission by a pre-demand client must never turn a gated plan into a
// continuous one. Clearing both fields explicitly releases the assignment.
func ValidateDemandAssignment(target HealthTarget, planID *uint, group *string, continuous bool) error {
	if group == nil {
		if planID != nil || (target.DemandProbePlanID != nil && continuous) {
			return fmt.Errorf("%w，请显式指定按需分组或传空字符串解除", ErrDemandAssignment)
		}
		return nil
	}
	if *group == "" && planID == nil {
		return nil
	}
	if continuous || planID == nil || *planID == 0 || strings.TrimSpace(*group) == "" || strings.TrimSpace(*group) != *group {
		return fmt.Errorf("%w，必须指定分组和独立计划，不能同时启用常规补测", ErrDemandAssignment)
	}
	if target.DemandProbePlanID != nil && *planID == *target.DemandProbePlanID && *group == target.DemandProbeGroup {
		return nil // topology may have drifted; allow disabling monitoring
	}
	if !slices.Equal(HealthTargetGroups(target), []string{*group}) {
		return fmt.Errorf("%w，仅支持单一归属的下游分组", ErrDemandAssignment)
	}
	return nil
}

func validateDemandAssignments(tx *gorm.DB, targets []HealthTarget, updates map[uint]HealthTargetSettingsUpdate) error {
	counts := make(map[uint]int)
	owners := make(map[uint]bool)
	demand := make(map[uint]HealthTarget)
	for _, t := range targets {
		if u, ok := updates[t.ID]; ok {
			if err := ValidateDemandAssignment(t, u.DemandProbePlanID, u.DemandProbeGroup, u.ProbePlanID != nil || u.AutoBackfillEnabled); err != nil {
				return err
			}
			t.ProbePlanID = u.ProbePlanID
			if u.DemandProbeGroup != nil {
				if u.DemandProbePlanID != nil && (t.DemandProbePlanID == nil || *u.DemandProbePlanID != *t.DemandProbePlanID || t.DemandProbeGroup != *u.DemandProbeGroup) {
					demand[*u.DemandProbePlanID] = t
				}
				t.DemandProbePlanID = u.DemandProbePlanID
			}
		}
		if t.ProbePlanID != nil {
			counts[*t.ProbePlanID]++
		}
		if t.DemandProbePlanID != nil {
			counts[*t.DemandProbePlanID]++
			owners[*t.DemandProbePlanID] = true
		}
	}
	for id := range owners {
		if counts[id] > 1 {
			return fmt.Errorf("%w，按需计划不能与其他目标共享", ErrDemandAssignment)
		}
	}
	if len(demand) == 0 {
		return nil
	}
	repo := NewHealth(tx)
	plans, err := repo.ListProbePlans()
	if err != nil {
		return err
	}
	keys, err := repo.ListProbeKeys()
	if err != nil {
		return err
	}
	for _, p := range plans {
		if t, ok := demand[p.ID]; ok && counts[p.ID] == 1 {
			if _, ok := DemandProbeKey(t, p, keys); ok {
				delete(demand, p.ID)
			}
		}
	}
	if len(demand) != 0 {
		return fmt.Errorf("%w，请独享同账号同分组、系统创建且限额的专用计划，最大输出不超过 64 Token", ErrDemandAssignment)
	}
	return nil
}

// A dedicated key is a separate identity from the business key. It must be
// backed by an actual provider-side budget, not a name or legacy probe flag.
func DemandProbeKey(t HealthTarget, p HealthProbePlan, keys []HealthProbeKey) (HealthProbeKey, bool) {
	if p.Enabled && p.ProbeOnly && p.UpstreamChannelID == t.UpstreamChannelID && p.UpstreamKeyID > 0 &&
		p.UpstreamKeyID != t.UpstreamKeyID && t.UpstreamGroup != "" && p.MaxOutputTokens > 0 && p.MaxOutputTokens <= 64 && p.ValidateOptions() == nil {
		for _, k := range keys {
			if k.ProbePlanID != nil && *k.ProbePlanID == p.ID && k.State == "in_use" && k.Source == "system" &&
				k.UpstreamChannelID == t.UpstreamChannelID && k.UpstreamKeyID == p.UpstreamKeyID && k.GroupName == t.UpstreamGroup &&
				k.Budget > 0 && !math.IsInf(k.Budget, 0) && k.QuotaPerUnit > 0 && !math.IsInf(k.QuotaPerUnit, 0) {
				return k, true
			}
		}
	}
	return HealthProbeKey{}, false
}

// An atomic, durable charge before dispatch. Even a cancelled supplier call
// or a failed observation commit consumes the signal and the key's cooldown.
func (r *Health) ClaimDemandProbe(key HealthProbeKey, target HealthTarget, signal, now time.Time, cooldown time.Duration) (bool, error) {
	if r.readOnly || r.nativeScope != nil || key.ProbePlanID == nil || target.DemandProbePlanID == nil || *target.DemandProbePlanID != *key.ProbePlanID {
		return false, nil
	}
	plan := r.db.Model(&HealthProbePlan{}).Select("id").
		Where("id = ? AND enabled = ? AND probe_only = ? AND upstream_channel_id = ? AND upstream_key_id = ?", *key.ProbePlanID, true, true, key.UpstreamChannelID, key.UpstreamKeyID).
		Where("model = ? AND api_format = ? AND max_output_tokens = ? AND reasoning_effort = ?", target.BackfillModel, target.BackfillAPIFormat, target.ProbeMaxOutputTokens, target.ProbeReasoningEffort)
	owner := r.db.Model(&HealthTarget{}).Select("demand_probe_plan_id").
		Where("id = ? AND enabled = ? AND remote_status = 1 AND retired_at IS NULL AND probe_plan_id IS NULL AND auto_backfill_enabled = ?", target.ID, true, false).
		Where("demand_probe_group = ? AND upstream_channel_id = ? AND upstream_group = ?", target.DemandProbeGroup, key.UpstreamChannelID, key.GroupName)
	result := r.db.Model(&HealthProbeKey{}).
		Where("id = ? AND state = ? AND account_version = ? AND upstream_channel_id = ? AND upstream_key_id = ?", key.ID, "in_use", key.AccountVersion, key.UpstreamChannelID, key.UpstreamKeyID).
		Where("probe_plan_id IN (?) AND probe_plan_id IN (?)", plan, owner).
		Where("last_demand_at IS NULL OR (last_demand_at <= ? AND last_demand_at < ?)", now.Add(-cooldown), signal).
		UpdateColumn("last_demand_at", now)
	return result.RowsAffected == 1, result.Error
}

// Revalidate the exact assignment under the channel's key-use lock. Ordinary
// probes permit keys without a lifecycle row; demand probes never do.
func (r *Health) DemandProbeUsable(accountID uint, keyID int64, req connector.HealthProbeRequest, now time.Time) (bool, error) {
	k, err := r.DemandProbeCredential(accountID, keyID, req, now)
	return k != nil, err
}

// Return the same checked lifecycle record for comparison with the provider's
// observed group and quota. A changed plan cannot supply either value.
func (r *Health) DemandProbeCredential(accountID uint, keyID int64, req connector.HealthProbeRequest, now time.Time) (*HealthProbeKey, error) {
	if req.DemandTargetID == 0 || req.DemandPlanID == 0 || req.DemandGroup == "" || !req.SingleAttempt {
		return nil, nil
	}
	var owners []HealthTarget
	if err := r.db.Where("probe_plan_id = ? OR demand_probe_plan_id = ?", req.DemandPlanID, req.DemandPlanID).Limit(2).Find(&owners).Error; err != nil {
		return nil, err
	}
	if len(owners) != 1 {
		return nil, nil
	}
	t := owners[0]
	if t.ID != req.DemandTargetID || t.UpstreamKeyID <= 0 || t.ProbePlanID != nil || t.AutoBackfillEnabled || !t.Enabled || t.RemoteStatus != 1 || t.RetiredAt != nil ||
		t.DemandProbeGroup != req.DemandGroup || !slices.Equal(HealthTargetGroups(t), []string{req.DemandGroup}) {
		return nil, nil
	}
	var plan HealthProbePlan
	if err := r.db.First(&plan, req.DemandPlanID).Error; err != nil {
		return nil, err
	}
	if plan.UpstreamChannelID != accountID || plan.UpstreamKeyID != keyID || plan.Model != req.Model ||
		plan.APIFormat != req.APIFormat || plan.MaxOutputTokens != req.MaxOutputTokens || plan.ReasoningEffort != req.ReasoningEffort {
		return nil, nil
	}
	var k HealthProbeKey
	if err := r.db.Where("upstream_channel_id = ? AND upstream_key_id = ?", accountID, keyID).First(&k).Error; err != nil {
		return nil, err
	}
	if _, ok := DemandProbeKey(t, plan, []HealthProbeKey{k}); !ok || k.LastDemandAt == nil || now.Sub(*k.LastDemandAt) > 2*time.Minute || k.LastDemandAt.After(now) {
		return nil, nil
	}
	if ok, err := r.ProbeKeyAccountMatches(k); err != nil || !ok {
		return nil, err
	}
	return &k, nil
}

// Only retain provider metadata for currently assigned, system-created keys.
func (r *Health) DemandProbeKeyIDs(account *Channel) ([]int64, error) {
	plans := r.db.Model(&HealthTarget{}).Select("demand_probe_plan_id").
		Where("upstream_channel_id = ? AND demand_probe_plan_id IS NOT NULL AND retired_at IS NULL", account.ID)
	var ids []int64
	err := r.db.Model(&HealthProbeKey{}).
		Where("upstream_channel_id = ? AND account_version = ? AND state = ? AND source = ?", account.ID, ProbeAccountVersion(account), "in_use", "system").
		Where("probe_plan_id IN (?) AND upstream_key_id > 0", plans).Pluck("upstream_key_id", &ids).Error
	return ids, err
}

// A truncated window is insufficient evidence of either quietness or demand.
// Restrict columns and targets before materializing the bounded window.
func (r *Health) DemandProbeRows(ids []uint, start, now time.Time, limit int) ([]HealthObservation, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var rows []HealthObservation
	err := r.scopedObservations(healthVerdicts(r.db.Model(&HealthObservation{}))).
		Select("target_id, source, downstream_group, model_name, success, failure_origin, status_code, error_class, started_at, collected_at, match_confidence, probe_plan_id, upstream_channel_id, upstream_key_id").
		Where("target_id IN ? AND started_at >= ? AND started_at <= ?", ids, start, now).
		Where("source = ? OR (source = ? AND match_confidence = ?)", "downstream", "upstream", finalProbeAttempt).
		Limit(limit + 1).Find(&rows).Error
	if err != nil || len(rows) > limit {
		return nil, err
	}
	return rows, nil
}
