package storage

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Health struct {
	db          *gorm.DB
	nativeScope *NativeReadScope
	readOnly    bool
}

func NewHealth(db *gorm.DB) *Health { return &Health{db: db} }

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

// Before the first settings migration the legacy columns hold per-channel
// overrides. A read-only projection must show exactly what migration would keep.
func legacyHealthOverrides(target *HealthTarget, settings HealthSettings) map[string]any {
	overrides := map[string]any{}
	if target.BackfillDelaySeconds != settings.BackfillDelaySeconds {
		value := target.BackfillDelaySeconds
		target.BackfillDelaySecondsOverride = &value
		overrides["backfill_delay_seconds_override"] = &value
	}
	if target.StaleAfterSeconds != settings.StaleAfterSeconds {
		value := target.StaleAfterSeconds
		target.StaleAfterSecondsOverride = &value
		overrides["stale_after_seconds_override"] = &value
	}
	if target.AvailabilityDegraded != settings.AvailabilityDegraded {
		value := target.AvailabilityDegraded
		target.AvailabilityDegradedOverride = &value
		overrides["availability_degraded_override"] = &value
	}
	if target.AvailabilityOpen != settings.AvailabilityOpen {
		value := target.AvailabilityOpen
		target.AvailabilityOpenOverride = &value
		overrides["availability_open_override"] = &value
	}
	if target.TTFTDegradedMS != settings.TTFTDegradedMS {
		value := target.TTFTDegradedMS
		target.TTFTDegradedMSOverride = &value
		overrides["ttft_degraded_ms_override"] = &value
	}
	if target.PollIntervalSeconds != settings.PollIntervalSeconds {
		value := target.PollIntervalSeconds
		target.PollIntervalSecondsOverride = &value
		overrides["poll_interval_seconds_override"] = &value
	}
	return overrides
}

func (r *Health) Settings() (*HealthSettings, error) {
	settings, _, err := r.settingsForTargets()
	return settings, err
}

// The second result indicates a read-only load before the first migration.
func (r *Health) settingsForTargets() (*HealthSettings, bool, error) {
	var settings HealthSettings
	err := r.db.First(&settings, 1).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		settings = defaultHealthSettings()
		if r.readOnly {
			return &settings, true, nil
		}
		err := r.db.Transaction(func(tx *gorm.DB) error {
			result := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&settings)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected == 0 {
				// Another initializer committed both settings and overrides.
				// Use its policy and never reapply legacy values to migrated rows.
				settings = HealthSettings{}
				if err := tx.First(&settings, 1).Error; err != nil {
					return err
				}
				normalizeHealthSettings(&settings)
				return nil
			}
			var targets []HealthTarget
			if err := tx.Find(&targets).Error; err != nil {
				return err
			}
			for _, target := range targets {
				overrides := legacyHealthOverrides(&target, settings)
				if len(overrides) > 0 {
					if err := tx.Model(&HealthTarget{}).Where("id = ?", target.ID).Updates(overrides).Error; err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, false, err
		}
		return &settings, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	stored := settings
	normalizeHealthSettings(&settings)
	if r.readOnly {
		return &settings, false, nil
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
			return nil, false, err
		}
	}
	return &settings, false, nil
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
				target.DemandProbePlanID = current.DemandProbePlanID
				target.DemandProbeGroup = current.DemandProbeGroup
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
	targets, _, err := r.LoadHealthTargets(includeRetired, limit, nil)
	return targets, err
}

// LoadHealthTargets returns the exact policy used to hydrate this selection.
// A nil ID filter lists all visible targets. A non-nil empty selection reads
// neither targets nor settings and returns a nil policy.
func (r *Health) LoadHealthTargets(includeRetired bool, limit int, ids []uint) ([]HealthTarget, *HealthSettings, error) {
	if ids != nil && len(ids) == 0 {
		return nil, nil, nil
	}
	q := r.nativeScope.targets(r.db).Limit(limit).Order("retired_at IS NOT NULL ASC").Order("name ASC")
	if ids != nil {
		q = q.Where("id IN ?", ids)
	}
	if !includeRetired {
		q = q.Where("retired_at IS NULL")
	}
	return r.loadTargetSelection(q)
}

func (r *Health) loadTargetSelection(q *gorm.DB) ([]HealthTarget, *HealthSettings, error) {
	// Settings and migrated overrides commit together. Reading settings first
	// prevents applying a post-migration policy to pre-migration target rows.
	settings, legacy, err := r.settingsForTargets()
	if err != nil {
		return nil, nil, err
	}
	var list []HealthTarget
	query := q.Session(&gorm.Session{})
	if err := query.Find(&list).Error; err != nil {
		return nil, nil, err
	}
	if legacy {
		// A writer may have migrated and changed defaults before our target
		// query. Only infer overrides if the rows are still pre-migration.
		settings, legacy, err = r.settingsForTargets()
		if err != nil {
			return nil, nil, err
		}
		if !legacy {
			// The writer may also have committed *after* our target query.
			// Reload the same selection to pick up its persisted overrides.
			list = nil
			if err := query.Find(&list).Error; err != nil {
				return nil, nil, err
			}
		}
	}
	for i := range list {
		if legacy {
			legacyHealthOverrides(&list[i], *settings)
		}
		hydrateHealthTarget(&list[i], *settings)
	}
	return list, settings, nil
}

// LiveTargetsByChannels projects only the identity fields consumed by passive
// log ingestion. Disabled targets still receive facts until they are retired.
func (r *Health) LiveTargetsByChannels(downstreamID uint, channelIDs []int64) ([]HealthTarget, error) {
	if len(channelIDs) == 0 || downstreamID == 0 {
		return nil, nil
	}
	var targets []HealthTarget
	err := r.nativeScope.targets(r.db).
		Select("id", "downstream_channel_id", "name", "upstream_channel_id", "upstream_key_id").
		Where("downstream_id = ? AND retired_at IS NULL AND downstream_channel_id IN ?", downstreamID, channelIDs).
		Find(&targets).Error
	return targets, err
}

func (r *Health) EnabledTargets() ([]HealthTarget, error) {
	q := r.nativeScope.targets(r.db).
		Where("enabled = ? AND remote_status = ? AND retired_at IS NULL", true, 1).
		Order("id ASC")
	list, _, err := r.ReadOnly().loadTargetSelection(q)
	return list, err
}

func (r *Health) FindTarget(id uint) (*HealthTarget, error) {
	// A scoped authorization lookup must never initialize global settings.
	q := r.nativeScope.targets(r.db).Where("id = ?", id).Limit(1)
	list, _, err := r.ReadOnly().loadTargetSelection(q)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return nil, gorm.ErrRecordNotFound
	}
	return &list[0], nil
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
	DemandProbePlanID     *uint
	DemandProbeGroup      *string
	AutoBackfillEnabled   bool
	BackfillModel         string
	BackfillAPIFormat     string
	BackfillProbeGroup    string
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
		if err := validateDemandAssignments(tx, targets, byID); err != nil {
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
				if update.DemandProbeGroup != nil {
					target.DemandProbePlanID = update.DemandProbePlanID
					target.DemandProbeGroup = *update.DemandProbeGroup
				}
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
				"demand_probe_plan_id":            target.DemandProbePlanID,
				"demand_probe_group":              target.DemandProbeGroup,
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

func SortedTargetIDs(targets []HealthTarget) []uint {
	ids := make([]uint, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}
