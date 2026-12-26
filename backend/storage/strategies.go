package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

type Strategies struct{ db *gorm.DB }

func NewStrategies(db *gorm.DB) *Strategies { return &Strategies{db: db} }

// Optional diagnostics must fit alongside the original plan. MySQL stores
// summary_json as TEXT, which has a 65535-byte limit (not character count).
func (r *Strategies) PlanDiagnosticBudget(summaryBytes int) int {
	const limit = 32 * 1024
	if r == nil || r.db == nil || r.db.Dialector.Name() == "mysql" {
		return min(limit, max(0, 65535-summaryBytes))
	}
	return limit
}

// DefaultStrategyPolicy 返回新建策略的默认值。
//
// 这里的门禁参数刻意**非零**。下层判定普遍写作 `if X > 0`（如
// DailyMaxLowerPct、MaxConsecutiveLowers、MinRevenue），因此 0 的语义是
// “该保护被关闭”，而不是“使用保守缺省”。历史上这些字段全为 0，等于新建
// 策略默认关闭了全部降价护栏：线上实例的 daily_max_lower_pct=0、
// min_revenue=0、lower_min_coverage=0 正是由此而来，并直接参与造成了
// 一次 -35% 的自动降价。
//
// 保持 0 的字段（DailyMaxRaisePct、MaxConsecutiveRaises、
// LowerToRaiseLockMinutes）是安全方向的限制：它们只影响涨价，而涨价本身
// 需要利润率证据，且不会造成低于成本的定价。
//
// MaxRaisePct 也保持原值 0.05：它受校验约束（启用紧急涨幅时不得小于
// EmergencyMaxRaisePct），且成本底线修复路径已经在 planner 中显式覆盖
// 涨幅上限——需要一次性把价格拉回成本底线时，算术结论优先于涨幅限额，
// 因此不必靠放大默认涨幅来实现。
func DefaultStrategyPolicy() StrategyPolicy {
	return StrategyPolicy{
		Name: "默认利润策略", Enabled: true, Mode: "recommend",
		TargetMargin: 0.15, BandLow: 0.13, BandHigh: 0.17, HardFloor: 0.10,
		PriceControlMode: "band", TargetDeadband: 0.01,
		RaiseWindowMinutes: 1440, LowerWindowMinutes: 60, LowerStableWindowMinutes: 1440, LowerConfirmations: 3,
		MinRatioChangePct: 0, RaiseCooldownMinutes: 30, LowerCooldownMinutes: 30,
		RaiseMinCoverage: 0.50, LowerMinCoverage: 0.80, MinRevenue: 1.0,
		DailyMaxRaisePct: 0, DailyMaxLowerPct: 0.10,
		MaxConsecutiveRaises: 0, MaxConsecutiveLowers: 3, ConsecutiveResetMinutes: 1440,
		RaiseToLowerLockMinutes: 180, LowerToRaiseLockMinutes: 0,
		EmergencyRaiseEnabled: false, EmergencyMargin: 0.08, EmergencyMaxRaisePct: 0.05,
		MaxPrimaryShare: 0.70, MinPrimaryChannels: 2,
		MaxRaisePct: 0.05, MaxLowerPct: 0.02, PriceGain: 0.40,
		RatioPrecision: 4,
		AutoWeight:     true, EnforceModelCoverage: true, AutoHealthFailover: false,
		IgnoreChannelModels:     false,
		AutoAllowHalfOpenSource: false, AutoAllowUnknownSource: false,
		AutoAllowDegradedTarget: false, AutoAllowHalfOpenTarget: false, AutoAllowUnknownTarget: false,
		AutoMinCostConfidence:  "high",
		CooldownMinutes:        30,
		EventTriggersJSON:      "[]",
		EventTriggers:          []string{},
		GroupTargetMarginsJSON: "{}",
		GroupTargetMargins:     map[string]float64{},
		GroupBandLowsJSON:      "{}",
		GroupBandLows:          map[string]float64{},
		GroupBandHighsJSON:     "{}",
		GroupBandHighs:         map[string]float64{},
		GroupPriceControlsJSON: "{}",
		GroupPriceControls:     map[string]StrategyGroupPriceControl{},
		ModelExclusionsJSON:    "{}",
		ModelExclusions:        map[string][]string{},
		EventDebounceSecs:      30,
		Version:                1,
	}
}

func (r *Strategies) EnsureDefaultPolicy() (*StrategyPolicy, error) {
	policy, err := r.Policy()
	if err == nil {
		return policy, nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	item := DefaultStrategyPolicy()
	if err := encodeStrategyPolicy(&item); err != nil {
		return nil, err
	}
	if err := r.db.Create(&item).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Strategies) Policy() (*StrategyPolicy, error) {
	var item StrategyPolicy
	err := r.db.Order("id ASC").First(&item).Error
	if err == nil {
		err = decodeStrategyPolicy(&item)
	}
	return &item, err
}

func (r *Strategies) SavePolicy(policy *StrategyPolicy) error {
	if err := encodeStrategyPolicy(policy); err != nil {
		return err
	}
	return r.db.Save(policy).Error
}

func decodeStrategyPolicy(policy *StrategyPolicy) error {
	if strings.TrimSpace(policy.PriceControlMode) == "" {
		policy.PriceControlMode = "band"
	}
	if err := decodeStrategyEventTriggers(policy); err != nil {
		return err
	}
	groupTargets, err := decodeStrategyGroupMarginMap(policy.GroupTargetMarginsJSON, "目标")
	if err != nil {
		return err
	}
	groupLows, err := decodeStrategyGroupMarginMap(policy.GroupBandLowsJSON, "下限")
	if err != nil {
		return err
	}
	groupHighs, err := decodeStrategyGroupMarginMap(policy.GroupBandHighsJSON, "上限")
	if err != nil {
		return err
	}
	groupControls, err := decodeStrategyGroupPriceControls(policy.GroupPriceControlsJSON)
	if err != nil {
		return err
	}
	modelExclusions, err := decodeStrategyModelExclusions(policy.ModelExclusionsJSON)
	if err != nil {
		return err
	}
	policy.GroupTargetMargins = groupTargets
	policy.GroupBandLows = groupLows
	policy.GroupBandHighs = groupHighs
	policy.GroupPriceControls = groupControls
	policy.ModelExclusions = modelExclusions
	return nil
}

func encodeStrategyPolicy(policy *StrategyPolicy) error {
	if err := encodeStrategyEventTriggers(policy); err != nil {
		return err
	}
	groupTargets, targetsJSON, err := encodeStrategyGroupMarginMap(policy.GroupTargetMargins, "目标")
	if err != nil {
		return err
	}
	groupLows, lowsJSON, err := encodeStrategyGroupMarginMap(policy.GroupBandLows, "下限")
	if err != nil {
		return err
	}
	groupHighs, highsJSON, err := encodeStrategyGroupMarginMap(policy.GroupBandHighs, "上限")
	if err != nil {
		return err
	}
	groupControls, controlsJSON, err := encodeStrategyGroupPriceControls(policy.GroupPriceControls)
	if err != nil {
		return err
	}
	modelExclusions, exclusionsJSON, err := encodeStrategyModelExclusions(policy.ModelExclusions)
	if err != nil {
		return err
	}
	policy.GroupTargetMargins = groupTargets
	policy.GroupTargetMarginsJSON = targetsJSON
	policy.GroupBandLows = groupLows
	policy.GroupBandLowsJSON = lowsJSON
	policy.GroupBandHighs = groupHighs
	policy.GroupBandHighsJSON = highsJSON
	policy.GroupPriceControls = groupControls
	policy.GroupPriceControlsJSON = controlsJSON
	policy.ModelExclusions = modelExclusions
	policy.ModelExclusionsJSON = exclusionsJSON
	return nil
}

func NormalizeStrategyGroupTargetMargins(values map[string]float64) (map[string]float64, error) {
	return normalizeStrategyGroupMargins(values, "目标")
}

func NormalizeStrategyGroupBandLows(values map[string]float64) (map[string]float64, error) {
	return normalizeStrategyGroupMargins(values, "下限")
}

func NormalizeStrategyGroupBandHighs(values map[string]float64) (map[string]float64, error) {
	return normalizeStrategyGroupMargins(values, "上限")
}

func normalizeStrategyGroupMargins(values map[string]float64, kind string) (map[string]float64, error) {
	if len(values) > 500 {
		return nil, fmt.Errorf("分组%s利润率数量不能超过 500", kind)
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	normalized := make(map[string]float64, len(values))
	for _, key := range keys {
		group := strings.TrimSpace(key)
		target := values[key]
		if group == "" || len(group) > 191 {
			return nil, errors.New("分组名称无效")
		}
		if math.IsNaN(target) || math.IsInf(target, 0) || target <= 0 || target >= 1 {
			return nil, fmt.Errorf("分组 %s 的%s利润率必须在 0%% 到 100%% 之间", group, kind)
		}
		if _, exists := normalized[group]; exists {
			return nil, fmt.Errorf("分组 %s 的%s利润率重复", group, kind)
		}
		normalized[group] = target
	}
	return normalized, nil
}

func decodeStrategyGroupMarginMap(raw, kind string) (map[string]float64, error) {
	values := map[string]float64{}
	if strings.TrimSpace(raw) == "" {
		return values, nil
	}
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, err
	}
	return normalizeStrategyGroupMargins(values, kind)
}

func encodeStrategyGroupMarginMap(values map[string]float64, kind string) (map[string]float64, string, error) {
	normalized, err := normalizeStrategyGroupMargins(values, kind)
	if err != nil {
		return nil, "", err
	}
	value, err := json.Marshal(normalized)
	if err != nil {
		return nil, "", err
	}
	return normalized, string(value), nil
}

func NormalizeStrategyGroupPriceControls(values map[string]StrategyGroupPriceControl) (map[string]StrategyGroupPriceControl, error) {
	if len(values) > 500 {
		return nil, errors.New("分组调价覆写数量不能超过 500")
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	normalized := make(map[string]StrategyGroupPriceControl, len(values))
	for _, key := range keys {
		group := strings.TrimSpace(key)
		if group == "" || len(group) > 191 {
			return nil, errors.New("分组名称无效")
		}
		if _, exists := normalized[group]; exists {
			return nil, fmt.Errorf("分组 %s 的调价覆写重复", group)
		}
		normalized[group] = values[key]
	}
	return normalized, nil
}

func decodeStrategyGroupPriceControls(raw string) (map[string]StrategyGroupPriceControl, error) {
	values := map[string]StrategyGroupPriceControl{}
	if strings.TrimSpace(raw) == "" {
		return values, nil
	}
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, err
	}
	return NormalizeStrategyGroupPriceControls(values)
}

func encodeStrategyGroupPriceControls(values map[string]StrategyGroupPriceControl) (map[string]StrategyGroupPriceControl, string, error) {
	normalized, err := NormalizeStrategyGroupPriceControls(values)
	if err != nil {
		return nil, "", err
	}
	value, err := json.Marshal(normalized)
	if err != nil {
		return nil, "", err
	}
	return normalized, string(value), nil
}

// NormalizeStrategyModelExclusions 校验并规范化渠道模型排除表。
// 键为下游渠道 ID（字符串形式的正整数），值为该渠道被排除的模型名列表。
// 排除的含义：策略规划时视为此渠道不提供这些模型，它们不参与成本置信度
// 门禁、路由覆盖和权重计算。
func NormalizeStrategyModelExclusions(values map[string][]string) (map[string][]string, error) {
	if values == nil {
		return map[string][]string{}, nil
	}
	if len(values) > 200 {
		return nil, errors.New("模型排除的渠道数量不能超过 200")
	}
	normalized := make(map[string][]string, len(values))
	for rawChannel, models := range values {
		channel := strings.TrimSpace(rawChannel)
		if channel == "" {
			return nil, errors.New("模型排除的渠道 ID 无效")
		}
		channelID, err := strconv.ParseInt(channel, 10, 64)
		if err != nil || channelID <= 0 {
			return nil, fmt.Errorf("模型排除的渠道 ID 无效：%q", rawChannel)
		}
		if _, exists := normalized[channel]; exists {
			return nil, fmt.Errorf("渠道 %d 的模型排除重复", channelID)
		}
		if len(models) > 100 {
			return nil, fmt.Errorf("渠道 %d 的排除模型数量不能超过 100", channelID)
		}
		seen := map[string]struct{}{}
		list := make([]string, 0, len(models))
		for _, rawModel := range models {
			model := strings.TrimSpace(rawModel)
			if model == "" {
				continue
			}
			if len(model) > 256 {
				return nil, fmt.Errorf("渠道 %d 的排除模型名无效", channelID)
			}
			if _, exists := seen[model]; exists {
				continue
			}
			seen[model] = struct{}{}
			list = append(list, model)
		}
		if len(list) == 0 {
			continue
		}
		sort.Strings(list)
		normalized[channel] = list
	}
	return normalized, nil
}

func decodeStrategyModelExclusions(raw string) (map[string][]string, error) {
	values := map[string][]string{}
	if strings.TrimSpace(raw) == "" {
		return values, nil
	}
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
		return nil, err
	}
	return NormalizeStrategyModelExclusions(values)
}

func encodeStrategyModelExclusions(values map[string][]string) (map[string][]string, string, error) {
	normalized, err := NormalizeStrategyModelExclusions(values)
	if err != nil {
		return nil, "", err
	}
	value, err := json.Marshal(normalized)
	if err != nil {
		return nil, "", err
	}
	return normalized, string(value), nil
}

func StrategyMarginBandOverrideGroups(policy StrategyPolicy) []string {
	groups := make(map[string]struct{}, len(policy.GroupTargetMargins)+len(policy.GroupBandLows)+len(policy.GroupBandHighs)+len(policy.GroupPriceControls))
	for group := range policy.GroupTargetMargins {
		groups[strings.TrimSpace(group)] = struct{}{}
	}
	for group := range policy.GroupBandLows {
		groups[strings.TrimSpace(group)] = struct{}{}
	}
	for group := range policy.GroupBandHighs {
		groups[strings.TrimSpace(group)] = struct{}{}
	}
	for group := range policy.GroupPriceControls {
		groups[strings.TrimSpace(group)] = struct{}{}
	}
	result := make([]string, 0, len(groups))
	for group := range groups {
		if group != "" {
			result = append(result, group)
		}
	}
	sort.Strings(result)
	return result
}

func StrategyMarginBandForGroup(policy StrategyPolicy, group string) (target, low, high float64) {
	group = strings.TrimSpace(group)
	target = policy.TargetMargin
	if override, ok := policy.GroupTargetMargins[group]; ok {
		target = override
	}
	low = target - (policy.TargetMargin - policy.BandLow)
	high = target + (policy.BandHigh - policy.TargetMargin)
	if override, ok := policy.GroupBandLows[group]; ok {
		low = override
	}
	if override, ok := policy.GroupBandHighs[group]; ok {
		high = override
	}
	return target, low, high
}

type EffectiveStrategyPriceControl struct {
	TargetDeadband           float64
	RaiseWindowMinutes       int
	LowerWindowMinutes       int
	LowerStableWindowMinutes int
	LowerConfirmations       int
	MinRatioChangePct        float64
	RaiseCooldownMinutes     int
	LowerCooldownMinutes     int
	RaiseMinCoverage         float64
	LowerMinCoverage         float64
	MinRevenue               float64
	DailyMaxRaisePct         float64
	DailyMaxLowerPct         float64
	MaxConsecutiveRaises     int
	MaxConsecutiveLowers     int
	ConsecutiveResetMinutes  int
	RaiseToLowerLockMinutes  int
	LowerToRaiseLockMinutes  int
	EmergencyRaiseEnabled    bool
	EmergencyMargin          float64
	EmergencyMaxRaisePct     float64
	AutoRaisePrice           bool
	AutoLowerPrice           bool
}

func EffectiveStrategyPriceControlForGroup(policy StrategyPolicy, group string) EffectiveStrategyPriceControl {
	value := EffectiveStrategyPriceControl{
		TargetDeadband:           policy.TargetDeadband,
		RaiseWindowMinutes:       policy.RaiseWindowMinutes,
		LowerWindowMinutes:       policy.LowerWindowMinutes,
		LowerStableWindowMinutes: policy.LowerStableWindowMinutes,
		LowerConfirmations:       policy.LowerConfirmations,
		MinRatioChangePct:        policy.MinRatioChangePct,
		RaiseCooldownMinutes:     policy.RaiseCooldownMinutes,
		LowerCooldownMinutes:     policy.LowerCooldownMinutes,
		RaiseMinCoverage:         policy.RaiseMinCoverage,
		LowerMinCoverage:         policy.LowerMinCoverage,
		MinRevenue:               policy.MinRevenue,
		DailyMaxRaisePct:         policy.DailyMaxRaisePct,
		DailyMaxLowerPct:         policy.DailyMaxLowerPct,
		MaxConsecutiveRaises:     policy.MaxConsecutiveRaises,
		MaxConsecutiveLowers:     policy.MaxConsecutiveLowers,
		ConsecutiveResetMinutes:  policy.ConsecutiveResetMinutes,
		RaiseToLowerLockMinutes:  policy.RaiseToLowerLockMinutes,
		LowerToRaiseLockMinutes:  policy.LowerToRaiseLockMinutes,
		EmergencyRaiseEnabled:    policy.EmergencyRaiseEnabled,
		EmergencyMargin:          policy.EmergencyMargin,
		EmergencyMaxRaisePct:     policy.EmergencyMaxRaisePct,
		// Global switches are master gates, never implicit group selections.
		// Missing entries or nil direction pointers deny automatic pricing.
	}
	override, ok := policy.GroupPriceControls[strings.TrimSpace(group)]
	if !ok {
		return value
	}
	if override.TargetDeadband != nil {
		value.TargetDeadband = *override.TargetDeadband
	}
	if override.RaiseWindowMinutes != nil {
		value.RaiseWindowMinutes = *override.RaiseWindowMinutes
	}
	if override.LowerWindowMinutes != nil {
		value.LowerWindowMinutes = *override.LowerWindowMinutes
	}
	if override.LowerStableWindowMinutes != nil {
		value.LowerStableWindowMinutes = *override.LowerStableWindowMinutes
	}
	if override.MinRevenue != nil {
		value.MinRevenue = *override.MinRevenue
	}
	if override.AutoRaisePrice != nil {
		value.AutoRaisePrice = policy.AutoRaisePrice && *override.AutoRaisePrice
	}
	if override.AutoLowerPrice != nil {
		value.AutoLowerPrice = policy.AutoLowerPrice && *override.AutoLowerPrice
	}
	return value
}

func StrategyPriceControlBandForGroup(policy StrategyPolicy, group string) (target, low, high float64) {
	target, low, high = StrategyMarginBandForGroup(policy, group)
	if policy.PriceControlMode == "target" {
		control := EffectiveStrategyPriceControlForGroup(policy, group)
		low = target - control.TargetDeadband
		high = target + control.TargetDeadband
	}
	return target, low, high
}

func decodeStrategyEventTriggers(policy *StrategyPolicy) error {
	policy.EventTriggers = []string{}
	if policy.EventTriggersJSON == "" {
		return nil
	}
	return json.Unmarshal([]byte(policy.EventTriggersJSON), &policy.EventTriggers)
}

func encodeStrategyEventTriggers(policy *StrategyPolicy) error {
	if policy.EventTriggers == nil {
		policy.EventTriggers = []string{}
	}
	value, err := json.Marshal(policy.EventTriggers)
	if err != nil {
		return err
	}
	policy.EventTriggersJSON = string(value)
	return nil
}

func (r *Strategies) CreatePlan(plan *RecommendationPlan, actions []RecommendationAction, scenarios []StrategyScenarioResult) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(plan).Error; err != nil {
			return err
		}
		for i := range actions {
			actions[i].PlanID = plan.ID
		}
		if len(actions) > 0 {
			if err := tx.Create(&actions).Error; err != nil {
				return err
			}
		}
		for i := range scenarios {
			scenarios[i].PlanID = plan.ID
		}
		if len(scenarios) > 0 {
			if err := tx.Create(&scenarios).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

func (r *Strategies) Plan(id uint) (*RecommendationPlan, error) {
	var item RecommendationPlan
	err := r.db.First(&item, id).Error
	return &item, err
}

func (r *Strategies) PlanByDigest(digest string) (*RecommendationPlan, error) {
	var item RecommendationPlan
	err := r.db.Where("plan_digest = ?", digest).First(&item).Error
	return &item, err
}

func (r *Strategies) ListPlans(limit int) ([]RecommendationPlan, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var list []RecommendationPlan
	err := r.db.Order("created_at DESC, id DESC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *Strategies) Actions(planID uint) ([]RecommendationAction, error) {
	var list []RecommendationAction
	err := r.db.Where("plan_id = ?", planID).Order("sequence ASC").Find(&list).Error
	return list, err
}

// ActionsByPlanIDs loads actions for several plans with one indexed query.
// The strategy list only needs per-plan counts, but returning the rows keeps
// the counting rules in the service layer identical to Plan().
func (r *Strategies) ActionsByPlanIDs(planIDs []uint) (map[uint][]RecommendationAction, error) {
	result := make(map[uint][]RecommendationAction, len(planIDs))
	if len(planIDs) == 0 {
		return result, nil
	}
	var list []RecommendationAction
	if err := r.db.Where("plan_id IN ?", planIDs).Order("plan_id ASC, sequence ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	for _, action := range list {
		result[action.PlanID] = append(result[action.PlanID], action)
	}
	return result, nil
}

type RatioActionHistory struct {
	ID            uint
	Status        string
	ScopeID       string
	BeforeJSON    string
	AfterJSON     string
	ExecutedAt    *time.Time
	ObservationAt time.Time
}

func (r *Strategies) SuccessfulRatioActions(group string, from, to time.Time, limit int) ([]RatioActionHistory, error) {
	if limit <= 0 || limit > 2000 {
		limit = 2000
	}
	var list []RatioActionHistory
	err := r.db.Table("recommendation_actions AS a").
		Select("a.id, a.status, a.scope_id, a.before_json, a.after_json, a.executed_at, p.observation_at").
		Joins("JOIN recommendation_plans AS p ON p.id = a.plan_id").
		Joins("JOIN strategy_execution_runs AS r ON r.id = a.execution_run_id AND r.status = ?", "applied").
		Where("a.action_type = ? AND a.scope_type = ? AND a.scope_id = ?", "set_group_ratio", "group", strings.TrimSpace(group)).
		Where("a.status = ? AND a.executed_at IS NOT NULL AND a.executed_at >= ? AND a.executed_at < ?", "applied", from, to).
		Order("a.executed_at DESC, a.id DESC").Limit(limit).Scan(&list).Error
	return list, err
}

func (r *Strategies) RecentRatioRecommendations(group string, before time.Time, limit int) ([]RatioActionHistory, error) {
	if limit <= 0 || limit > 100 {
		limit = 100
	}
	var list []RatioActionHistory
	err := r.db.Table("recommendation_actions AS a").
		Select("a.id, a.status, a.scope_id, a.before_json, a.after_json, a.executed_at, p.observation_at").
		Joins("JOIN recommendation_plans AS p ON p.id = a.plan_id").
		Where("a.action_type = ? AND a.scope_type = ? AND a.scope_id = ?", "set_group_ratio", "group", strings.TrimSpace(group)).
		Where("(a.blocked_reason IS NULL OR a.blocked_reason = '')").
		Where("p.observation_at < ?", before).
		Order("p.observation_at DESC, a.id DESC").Limit(limit).Scan(&list).Error
	return list, err
}

func (r *Strategies) Action(planID, actionID uint) (*RecommendationAction, error) {
	var item RecommendationAction
	err := r.db.Where("plan_id = ? AND id = ?", planID, actionID).First(&item).Error
	return &item, err
}

func (r *Strategies) UpdateActionExecution(id uint, status, actor string, runID *uint, at *time.Time) error {
	values := map[string]any{"status": status, "executed_by": actor, "execution_run_id": runID, "executed_at": at}
	return r.db.Model(&RecommendationAction{}).Where("id = ?", id).Updates(values).Error
}

func (r *Strategies) ConfirmAction(id uint, actor, reason string, at time.Time) error {
	return r.db.Model(&RecommendationAction{}).Where("id = ?", id).Updates(map[string]any{
		"confirmed_at":        at,
		"confirmed_by":        actor,
		"confirmation_reason": reason,
	}).Error
}

func (r *Strategies) Scenarios(planID uint) ([]StrategyScenarioResult, error) {
	var list []StrategyScenarioResult
	err := r.db.Where("plan_id = ?", planID).Order("scope_id ASC, scenario_code ASC").Find(&list).Error
	return list, err
}

func (r *Strategies) UpdatePlanStatus(id uint, status, reason string) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": status, "blocked_reason": reason, "updated_at": time.Now()}).Error
}

func (r *Strategies) ApprovePlan(id uint, actor string, at time.Time) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": "approved", "approved_by": actor, "approved_at": at, "updated_at": at}).Error
}

func (r *Strategies) MarkPlanExecuted(id uint, status string, at time.Time) error {
	return r.db.Model(&RecommendationPlan{}).Where("id = ?", id).
		Updates(map[string]any{"status": status, "executed_at": at, "updated_at": at}).Error
}

// RecentRoutingChanges includes applied actions in partially applied plans.
func (r *Strategies) RecentRoutingChanges(since time.Time) ([]RecommendationAction, error) {
	var rows []RecommendationAction
	err := r.db.Select("action_type", "scope_type", "scope_id", "reason_code", "impact_json", "after_json", "executed_at").
		Where("status = ? AND executed_at >= ? AND action_type IN ?", "applied", since, []string{"set_group_routing", "set_weight", "set_priority"}).
		Find(&rows).Error
	return rows, err
}

func (r *Strategies) LastSuccessfulExecution() (*StrategyExecutionRun, error) {
	var run StrategyExecutionRun
	err := r.db.Where("status = ?", "applied").Order("finished_at DESC, id DESC").First(&run).Error
	return &run, err
}

func (r *Strategies) LastAppliedRunForPlan(planID uint) (*StrategyExecutionRun, error) {
	var run StrategyExecutionRun
	err := r.db.Where("plan_id = ? AND status = ? AND final_state_hash <> ''", planID, "applied").Order("finished_at DESC, id DESC").First(&run).Error
	return &run, err
}

func (r *Strategies) CreateRun(run *StrategyExecutionRun) error { return r.db.Create(run).Error }

func (r *Strategies) SaveRun(run *StrategyExecutionRun) error { return r.db.Save(run).Error }

func (r *Strategies) CreateStep(step *StrategyExecutionStep) error { return r.db.Create(step).Error }

func (r *Strategies) SaveStep(step *StrategyExecutionStep) error { return r.db.Save(step).Error }

func (r *Strategies) ListRuns(limit int) ([]StrategyExecutionRun, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var list []StrategyExecutionRun
	err := r.db.Order("started_at DESC, id DESC").Limit(limit).Find(&list).Error
	return list, err
}

func (r *Strategies) Steps(runID uint) ([]StrategyExecutionStep, error) {
	var list []StrategyExecutionStep
	err := r.db.Where("run_id = ?", runID).Order("sequence ASC").Find(&list).Error
	return list, err
}
