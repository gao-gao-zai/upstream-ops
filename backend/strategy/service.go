package strategy

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/optimizer"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const plannerVersion = 20

type controlClient interface {
	ReadControlState(ctx context.Context) (*downstream.ControlState, error)
	UpdateChannelControl(ctx context.Context, change downstream.ChannelControlChange) error
	UpdateGroupRatio(ctx context.Context, group string, ratio float64, expectedHash string) error
}

type Service struct {
	repo        *storage.Strategies
	margins     *storage.Margins
	downstreams *storage.Downstreams
	rates       *storage.Rates
	channels    *storage.Channels
	health      *storage.Health
	control     controlClient
	log         *slog.Logger
	events      eventbus.Publisher
	advice      adviceCache
	evaluateMu  sync.Mutex
	executeMu   sync.Mutex
}

func NewService(repo *storage.Strategies, margins *storage.Margins, downstreams *storage.Downstreams, rates *storage.Rates, channels *storage.Channels, health *storage.Health, control controlClient, log *slog.Logger) (*Service, error) {
	service := &Service{repo: repo, margins: margins, downstreams: downstreams, rates: rates, channels: channels, health: health, control: control, log: log}
	if _, err := repo.EnsureDefaultPolicy(); err != nil {
		return nil, err
	}
	return service, nil
}

func (s *Service) SetEventPublisher(p eventbus.Publisher) {
	if p == nil {
		s.events = eventbus.NopPublisher{}
		return
	}
	s.events = p
}

func (s *Service) publish(ctx context.Context, event eventbus.Event) {
	if s.events == nil {
		return
	}
	_ = s.events.Publish(ctx, event)
}

type PolicyUpdate struct {
	Enabled                  bool                                         `json:"enabled"`
	Mode                     string                                       `json:"mode"`
	TargetMargin             float64                                      `json:"target_margin"`
	BandLow                  float64                                      `json:"band_low"`
	BandHigh                 float64                                      `json:"band_high"`
	HardFloor                float64                                      `json:"hard_floor"`
	PriceControlMode         string                                       `json:"price_control_mode"`
	TargetDeadband           float64                                      `json:"target_deadband"`
	RaiseWindowMinutes       int                                          `json:"raise_window_minutes"`
	LowerWindowMinutes       int                                          `json:"lower_window_minutes"`
	LowerStableWindowMinutes int                                          `json:"lower_stable_window_minutes"`
	LowerConfirmations       int                                          `json:"lower_confirmations"`
	MinRatioChangePct        float64                                      `json:"min_ratio_change_pct"`
	RaiseCooldownMinutes     int                                          `json:"raise_cooldown_minutes"`
	LowerCooldownMinutes     int                                          `json:"lower_cooldown_minutes"`
	RaiseMinCoverage         float64                                      `json:"raise_min_coverage"`
	LowerMinCoverage         float64                                      `json:"lower_min_coverage"`
	MinRevenue               float64                                      `json:"min_revenue"`
	DailyMaxRaisePct         float64                                      `json:"daily_max_raise_pct"`
	DailyMaxLowerPct         float64                                      `json:"daily_max_lower_pct"`
	MaxConsecutiveRaises     int                                          `json:"max_consecutive_raises"`
	MaxConsecutiveLowers     int                                          `json:"max_consecutive_lowers"`
	ConsecutiveResetMinutes  *int                                         `json:"consecutive_reset_minutes,omitempty"`
	RaiseToLowerLockMinutes  int                                          `json:"raise_to_lower_lock_minutes"`
	LowerToRaiseLockMinutes  int                                          `json:"lower_to_raise_lock_minutes"`
	EmergencyRaiseEnabled    bool                                         `json:"emergency_raise_enabled"`
	EmergencyMargin          float64                                      `json:"emergency_margin"`
	EmergencyMaxRaisePct     float64                                      `json:"emergency_max_raise_pct"`
	MaxPrimaryShare          float64                                      `json:"max_primary_share"`
	MinPrimaryChannels       int                                          `json:"min_primary_channels"`
	MaxRaisePct              float64                                      `json:"max_raise_pct"`
	MaxLowerPct              float64                                      `json:"max_lower_pct"`
	PriceGain                float64                                      `json:"price_gain"`
	RatioPrecision           int                                          `json:"ratio_precision"`
	AutoWeight               bool                                         `json:"auto_weight"`
	AutoPriority             bool                                         `json:"auto_priority"`
	EnforceModelCoverage     bool                                         `json:"enforce_model_coverage"`
	IgnoreChannelModels      bool                                         `json:"ignore_channel_models"`
	AutoHealthFailover       bool                                         `json:"auto_health_failover"`
	AutoAllowHalfOpenSource  bool                                         `json:"auto_allow_half_open_source"`
	AutoAllowUnknownSource   bool                                         `json:"auto_allow_unknown_source"`
	AutoAllowDegradedTarget  bool                                         `json:"auto_allow_degraded_target"`
	AutoAllowHalfOpenTarget  bool                                         `json:"auto_allow_half_open_target"`
	AutoAllowUnknownTarget   bool                                         `json:"auto_allow_unknown_target"`
	AutoMinCostConfidence    string                                       `json:"auto_min_cost_confidence"`
	AutoRaisePrice           bool                                         `json:"auto_raise_price"`
	AutoLowerPrice           bool                                         `json:"auto_lower_price"`
	CooldownMinutes          int                                          `json:"cooldown_minutes"`
	EventTriggers            []string                                     `json:"event_triggers"`
	GroupTargetMargins       map[string]float64                           `json:"group_target_margins"`
	GroupBandLows            map[string]float64                           `json:"group_band_lows"`
	GroupBandHighs           map[string]float64                           `json:"group_band_highs"`
	GroupPriceControls       map[string]storage.StrategyGroupPriceControl `json:"group_price_controls"`
	ModelExclusions          map[string][]string                          `json:"model_exclusions"`
	EventDebounceSecs        int                                          `json:"event_debounce_seconds"`
}

func (s *Service) Policy() (*storage.StrategyPolicy, error) { return s.repo.Policy() }

func (s *Service) UpdatePolicy(input PolicyUpdate) (*storage.StrategyPolicy, error) {
	// Serialize policy changes with the final execution check in both modes.
	s.executeMu.Lock()
	defer s.executeMu.Unlock()
	floatValues := []float64{
		input.TargetMargin, input.BandLow, input.BandHigh, input.HardFloor, input.TargetDeadband,
		input.MinRatioChangePct, input.RaiseMinCoverage, input.LowerMinCoverage, input.MinRevenue,
		input.DailyMaxRaisePct, input.DailyMaxLowerPct, input.EmergencyMargin, input.EmergencyMaxRaisePct,
		input.MaxPrimaryShare, input.MaxRaisePct, input.MaxLowerPct, input.PriceGain,
	}
	for _, value := range floatValues {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, errors.New("策略数值必须是有限数")
		}
	}
	if input.Mode != "observe" && input.Mode != "recommend" && input.Mode != "execute" {
		return nil, errors.New("策略模式必须是 observe、recommend 或 execute")
	}
	if input.HardFloor < 0 || input.HardFloor >= input.BandLow || input.BandLow >= input.TargetMargin || input.TargetMargin >= input.BandHigh || input.BandHigh >= 1 {
		return nil, errors.New("利润率必须满足 hard_floor < band_low < target < band_high < 1")
	}
	if input.PriceControlMode == "" {
		input.PriceControlMode = "band"
	}
	if input.PriceControlMode != "band" && input.PriceControlMode != "target" {
		return nil, errors.New("调价触发方式必须是 band 或 target")
	}
	if input.TargetDeadband < 0 || input.TargetDeadband > 0.25 {
		return nil, errors.New("中心目标死区必须在 0 到 25% 之间")
	}
	if input.PriceControlMode == "target" && input.TargetDeadband <= 0 {
		return nil, errors.New("向中心靠拢模式的目标死区必须大于 0")
	}
	if input.RaiseWindowMinutes < 15 || input.RaiseWindowMinutes > 1440 || input.LowerWindowMinutes < 15 || input.LowerWindowMinutes > 1440 {
		return nil, errors.New("涨价和降价统计窗口必须在 15 到 1440 分钟之间")
	}
	if input.LowerStableWindowMinutes < input.LowerWindowMinutes || input.LowerStableWindowMinutes > 1440 {
		return nil, errors.New("降价稳定窗口必须不短于降价窗口且不超过 1440 分钟")
	}
	if input.LowerConfirmations < 1 || input.LowerConfirmations > 12 {
		return nil, errors.New("降价连续确认次数必须在 1 到 12 之间")
	}
	if input.MinRatioChangePct < 0 || input.MinRatioChangePct > 0.25 {
		return nil, errors.New("最小倍率变化必须在 0 到 25% 之间")
	}
	if input.RaiseCooldownMinutes < 0 || input.RaiseCooldownMinutes > 10080 || input.LowerCooldownMinutes < 0 || input.LowerCooldownMinutes > 10080 {
		return nil, errors.New("涨跌价冷却必须在 0 到 10080 分钟之间")
	}
	if input.RaiseMinCoverage < 0 || input.RaiseMinCoverage > 1 || input.LowerMinCoverage < 0 || input.LowerMinCoverage > 1 {
		return nil, errors.New("成本覆盖率门槛必须在 0% 到 100% 之间")
	}
	if input.MinRevenue < 0 || input.MinRevenue > 1e9 {
		return nil, errors.New("最低有效收入必须在 0 到 10 亿之间")
	}
	if input.DailyMaxRaisePct < 0 || input.DailyMaxRaisePct > 1 || input.DailyMaxLowerPct < 0 || input.DailyMaxLowerPct > 1 {
		return nil, errors.New("单日累计涨跌幅必须在 0% 到 100% 之间")
	}
	if input.MaxConsecutiveRaises < 0 || input.MaxConsecutiveRaises > 100 || input.MaxConsecutiveLowers < 0 || input.MaxConsecutiveLowers > 100 {
		return nil, errors.New("连续同向调整次数必须在 0 到 100 之间")
	}
	if input.ConsecutiveResetMinutes != nil && (*input.ConsecutiveResetMinutes < 0 || *input.ConsecutiveResetMinutes > 43200) {
		return nil, errors.New("连续同向调整计数重置时间必须在 0 到 43200 分钟之间")
	}
	if input.RaiseToLowerLockMinutes < 0 || input.RaiseToLowerLockMinutes > 10080 || input.LowerToRaiseLockMinutes < 0 || input.LowerToRaiseLockMinutes > 10080 {
		return nil, errors.New("反向调价锁定时间必须在 0 到 10080 分钟之间")
	}
	if input.EmergencyMargin < 0 || input.EmergencyMargin >= input.TargetMargin {
		return nil, errors.New("紧急止损利润率必须大于等于 0 且低于中心目标")
	}
	if input.EmergencyMaxRaisePct < 0 || input.EmergencyMaxRaisePct > 1 || (input.EmergencyRaiseEnabled && input.EmergencyMaxRaisePct < input.MaxRaisePct) {
		return nil, errors.New("紧急最大涨幅必须在 0% 到 100% 之间，启用时不得小于普通最大涨幅")
	}
	if input.AutoMinCostConfidence == "" {
		input.AutoMinCostConfidence = "high"
	}
	if input.AutoMinCostConfidence != "high" && input.AutoMinCostConfidence != "medium" && input.AutoMinCostConfidence != "low" {
		return nil, errors.New("自动执行最低成本置信度必须是 high、medium 或 low")
	}
	groupTargets, err := storage.NormalizeStrategyGroupTargetMargins(input.GroupTargetMargins)
	if err != nil {
		return nil, err
	}
	groupLows, err := storage.NormalizeStrategyGroupBandLows(input.GroupBandLows)
	if err != nil {
		return nil, err
	}
	groupHighs, err := storage.NormalizeStrategyGroupBandHighs(input.GroupBandHighs)
	if err != nil {
		return nil, err
	}
	groupControls, err := storage.NormalizeStrategyGroupPriceControls(input.GroupPriceControls)
	if err != nil {
		return nil, err
	}
	modelExclusions, err := storage.NormalizeStrategyModelExclusions(input.ModelExclusions)
	if err != nil {
		return nil, err
	}
	validationPolicy := storage.StrategyPolicy{
		TargetMargin: input.TargetMargin, BandLow: input.BandLow,
		BandHigh: input.BandHigh, HardFloor: input.HardFloor,
		PriceControlMode: input.PriceControlMode, TargetDeadband: input.TargetDeadband,
		RaiseWindowMinutes: input.RaiseWindowMinutes, LowerWindowMinutes: input.LowerWindowMinutes,
		LowerStableWindowMinutes: input.LowerStableWindowMinutes, LowerConfirmations: input.LowerConfirmations,
		MinRatioChangePct: input.MinRatioChangePct, RaiseCooldownMinutes: input.RaiseCooldownMinutes,
		LowerCooldownMinutes: input.LowerCooldownMinutes, RaiseMinCoverage: input.RaiseMinCoverage,
		LowerMinCoverage: input.LowerMinCoverage, MinRevenue: input.MinRevenue,
		DailyMaxRaisePct: input.DailyMaxRaisePct, DailyMaxLowerPct: input.DailyMaxLowerPct,
		MaxConsecutiveRaises: input.MaxConsecutiveRaises, MaxConsecutiveLowers: input.MaxConsecutiveLowers,
		RaiseToLowerLockMinutes: input.RaiseToLowerLockMinutes, LowerToRaiseLockMinutes: input.LowerToRaiseLockMinutes,
		EmergencyRaiseEnabled: input.EmergencyRaiseEnabled, EmergencyMargin: input.EmergencyMargin,
		EmergencyMaxRaisePct: input.EmergencyMaxRaisePct,
		AutoRaisePrice:       input.AutoRaisePrice, AutoLowerPrice: input.AutoLowerPrice,
		GroupTargetMargins: groupTargets, GroupBandLows: groupLows, GroupBandHighs: groupHighs,
		GroupPriceControls: groupControls,
	}
	for _, group := range storage.StrategyMarginBandOverrideGroups(validationPolicy) {
		target, low, high := storage.StrategyMarginBandForGroup(validationPolicy, group)
		if low <= input.HardFloor || target <= low || target >= high || high >= 1 {
			return nil, fmt.Errorf("分组 %s 的利润率必须满足硬底线 < 下限 < 目标 < 上限 < 100%%", group)
		}
	}
	for group := range groupControls {
		control := storage.EffectiveStrategyPriceControlForGroup(validationPolicy, group)
		if control.RaiseWindowMinutes < 15 || control.RaiseWindowMinutes > 1440 || control.LowerWindowMinutes < 15 || control.LowerWindowMinutes > 1440 {
			return nil, fmt.Errorf("分组 %s 的涨跌统计窗口必须在 15 到 1440 分钟之间", group)
		}
		if control.LowerStableWindowMinutes < control.LowerWindowMinutes || control.LowerStableWindowMinutes > 1440 {
			return nil, fmt.Errorf("分组 %s 的降价稳定窗口必须不短于降价窗口且不超过 1440 分钟", group)
		}
		if math.IsNaN(control.TargetDeadband) || math.IsInf(control.TargetDeadband, 0) || math.IsNaN(control.MinRevenue) || math.IsInf(control.MinRevenue, 0) {
			return nil, fmt.Errorf("分组 %s 的调价数值必须是有限数", group)
		}
		if control.TargetDeadband < 0 || control.TargetDeadband > 0.25 || (input.PriceControlMode == "target" && control.TargetDeadband <= 0) || control.MinRevenue < 0 || control.MinRevenue > 1e9 {
			return nil, fmt.Errorf("分组 %s 的中心死区或最低收入无效", group)
		}
	}
	if input.PriceControlMode == "target" {
		controlPolicy := validationPolicy
		controlPolicy.PriceControlMode = input.PriceControlMode
		controlPolicy.TargetDeadband = input.TargetDeadband
		groups := storage.StrategyMarginBandOverrideGroups(controlPolicy)
		groups = append(groups, "")
		for _, group := range groups {
			_, low, high := storage.StrategyPriceControlBandForGroup(controlPolicy, group)
			if low <= input.HardFloor || high >= 1 {
				label := group
				if label == "" {
					label = "默认"
				}
				return nil, fmt.Errorf("%s分组的中心死区必须满足硬底线 < 下边界 < 上边界 < 100%%", label)
			}
		}
	}
	if input.MaxPrimaryShare <= 0 || input.MaxPrimaryShare > 1 || input.MinPrimaryChannels < 1 || input.MinPrimaryChannels > 20 {
		return nil, errors.New("路由集中度或主渠道数量无效")
	}
	if input.MaxRaisePct < 0 || input.MaxRaisePct > 0.5 || input.MaxLowerPct < 0 || input.MaxLowerPct > 0.5 || input.PriceGain <= 0 || input.PriceGain > 1 {
		return nil, errors.New("倍率控制参数无效")
	}
	if input.RatioPrecision == 0 {
		input.RatioPrecision = optimizer.DefaultRatioPrecision
	}
	if input.RatioPrecision < optimizer.MinRatioPrecision || input.RatioPrecision > optimizer.MaxRatioPrecision {
		return nil, errors.New("倍率精度必须在 2 到 6 位之间")
	}
	if input.CooldownMinutes < 0 || input.CooldownMinutes > 10080 {
		return nil, errors.New("冷却时间无效")
	}
	eventTriggers, err := normalizeEventTriggers(input.EventTriggers)
	if err != nil {
		return nil, err
	}
	if input.EventDebounceSecs < 0 || input.EventDebounceSecs > 3600 {
		return nil, errors.New("事件触发防抖时间必须在 0 到 3600 秒之间")
	}
	policy, err := s.repo.Policy()
	if err != nil {
		return nil, err
	}
	policy.Enabled, policy.Mode = input.Enabled, input.Mode
	policy.TargetMargin, policy.BandLow, policy.BandHigh, policy.HardFloor = input.TargetMargin, input.BandLow, input.BandHigh, input.HardFloor
	policy.PriceControlMode, policy.TargetDeadband = input.PriceControlMode, input.TargetDeadband
	policy.RaiseWindowMinutes, policy.LowerWindowMinutes = input.RaiseWindowMinutes, input.LowerWindowMinutes
	policy.LowerStableWindowMinutes, policy.LowerConfirmations = input.LowerStableWindowMinutes, input.LowerConfirmations
	policy.MinRatioChangePct = input.MinRatioChangePct
	policy.RaiseCooldownMinutes, policy.LowerCooldownMinutes = input.RaiseCooldownMinutes, input.LowerCooldownMinutes
	policy.RaiseMinCoverage, policy.LowerMinCoverage, policy.MinRevenue = input.RaiseMinCoverage, input.LowerMinCoverage, input.MinRevenue
	policy.DailyMaxRaisePct, policy.DailyMaxLowerPct = input.DailyMaxRaisePct, input.DailyMaxLowerPct
	policy.MaxConsecutiveRaises, policy.MaxConsecutiveLowers = input.MaxConsecutiveRaises, input.MaxConsecutiveLowers
	// ConsecutiveResetMinutes is optional: full-object PUTs from older clients
	// omit it and must keep the stored value instead of disabling the reset.
	if input.ConsecutiveResetMinutes != nil {
		policy.ConsecutiveResetMinutes = *input.ConsecutiveResetMinutes
	}
	policy.RaiseToLowerLockMinutes, policy.LowerToRaiseLockMinutes = input.RaiseToLowerLockMinutes, input.LowerToRaiseLockMinutes
	policy.EmergencyRaiseEnabled, policy.EmergencyMargin, policy.EmergencyMaxRaisePct = input.EmergencyRaiseEnabled, input.EmergencyMargin, input.EmergencyMaxRaisePct
	policy.MaxPrimaryShare, policy.MinPrimaryChannels = input.MaxPrimaryShare, input.MinPrimaryChannels
	policy.MaxRaisePct, policy.MaxLowerPct, policy.PriceGain = input.MaxRaisePct, input.MaxLowerPct, input.PriceGain
	policy.RatioPrecision = input.RatioPrecision
	policy.AutoWeight, policy.AutoPriority = input.AutoWeight, input.AutoPriority
	policy.EnforceModelCoverage = input.EnforceModelCoverage
	policy.IgnoreChannelModels = input.IgnoreChannelModels
	policy.AutoHealthFailover = input.AutoHealthFailover
	policy.AutoAllowHalfOpenSource = input.AutoAllowHalfOpenSource
	policy.AutoAllowUnknownSource = input.AutoAllowUnknownSource
	policy.AutoAllowDegradedTarget = input.AutoAllowDegradedTarget
	policy.AutoAllowHalfOpenTarget = input.AutoAllowHalfOpenTarget
	policy.AutoAllowUnknownTarget = input.AutoAllowUnknownTarget
	policy.AutoMinCostConfidence = input.AutoMinCostConfidence
	policy.AutoRaisePrice, policy.AutoLowerPrice = input.AutoRaisePrice, input.AutoLowerPrice
	policy.CooldownMinutes = input.CooldownMinutes
	policy.EventTriggers = eventTriggers
	policy.GroupTargetMargins = groupTargets
	policy.GroupBandLows = groupLows
	policy.GroupBandHighs = groupHighs
	policy.GroupPriceControls = groupControls
	policy.ModelExclusions = modelExclusions
	policy.EventDebounceSecs = input.EventDebounceSecs
	policy.Version++
	if err := s.repo.SavePolicy(policy); err != nil {
		return nil, err
	}
	s.publish(context.Background(), eventbus.Event{
		Type:    "strategy.policy.updated",
		Source:  "strategy",
		Summary: "策略配置已更新",
		Data: map[string]any{
			"version": policy.Version, "enabled": policy.Enabled, "mode": policy.Mode,
			"price_control_mode": policy.PriceControlMode, "target_deadband": policy.TargetDeadband,
			"enforce_model_coverage": policy.EnforceModelCoverage,
			"ignore_channel_models":  policy.IgnoreChannelModels,
			"event_triggers":         policy.EventTriggers, "event_debounce_seconds": policy.EventDebounceSecs,
			"group_target_margins": policy.GroupTargetMargins,
			"group_band_lows":      policy.GroupBandLows, "group_band_highs": policy.GroupBandHighs,
			"model_exclusions": policy.ModelExclusions,
		},
	})
	return policy, nil
}

type ActionView struct {
	storage.RecommendationAction
	Before map[string]any `json:"before"`
	After  map[string]any `json:"after"`
	Impact map[string]any `json:"impact"`
}

type ScenarioView struct {
	storage.StrategyScenarioResult
	Result map[string]any `json:"result"`
}

type PlanDetail struct {
	storage.RecommendationPlan
	Summary   map[string]any `json:"summary"`
	Actions   []ActionView   `json:"actions"`
	Scenarios []ScenarioView `json:"scenarios"`
}

type Overview struct {
	V2Advice                *V2Advice                     `json:"v2_advice,omitempty"`
	Policy                  *storage.StrategyPolicy       `json:"policy"`
	LatestPlan              *PlanDetail                   `json:"latest_plan,omitempty"`
	PendingApprovals        int                           `json:"pending_approvals"`
	LastExecution           *storage.StrategyExecutionRun `json:"last_execution,omitempty"`
	NativeRoutingReady      bool                          `json:"native_routing_ready"`
	NativePricingReady      bool                          `json:"native_pricing_ready"`
	NativePricingAllowed    bool                          `json:"native_pricing_allowed"`
	NativePricingAutomation *NativeAutomationView         `json:"native_pricing_automation,omitempty"`
	NativeAutomation        *NativeAutomationView         `json:"native_automation,omitempty"`
}

// NativeRoutingReady reports transport capabilities without reading shared
// automation settings or producing global statistics.
func (s *Service) NativeRoutingReady() bool {
	control, ok := s.control.(nativeStrategyControl)
	return ok && control.NativeDataEnabled() && control.ChannelControlsReady()
}

func (s *Service) Overview() (*Overview, error) {
	policy, err := s.repo.Policy()
	if err != nil {
		return nil, err
	}
	plans, err := s.repo.ListPlans(50)
	if err != nil {
		return nil, err
	}
	overview := &Overview{Policy: policy}
	if control, ok := s.control.(nativeStrategyPricingControl); ok {
		overview.NativePricingReady = control.StrategyPricingControlsReady()
	}
	if control, ok := s.control.(nativeStrategyControl); ok {
		overview.NativeRoutingReady = control.NativeDataEnabled() && control.ChannelControlsReady()
		if overview.NativeRoutingReady {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			overview.NativeAutomation, _ = s.NativeAutomation(ctx)
			overview.NativePricingAutomation, _ = s.NativePricingAutomation(ctx)
			cancel()
		}
	}
	for _, plan := range plans {
		if plan.Status == "approval_required" || plan.Status == "approved" || plan.Status == "partially_applied" || plan.Status == "applied_with_blocks" {
			overview.PendingApprovals++
		}
	}
	if len(plans) > 0 {
		overview.LatestPlan, _ = s.Plan(plans[0].ID)
	}
	if run, runErr := s.repo.LastSuccessfulExecution(); runErr == nil {
		overview.LastExecution = run
	}
	overview.V2Advice = s.adviceForOverview(overview, time.Now())
	return overview, nil
}

func (s *Service) ListPlans(limit int) ([]RecommendationPlanSummary, error) {
	plans, err := s.repo.ListPlans(limit)
	if err != nil {
		return nil, err
	}
	planIDs := make([]uint, 0, len(plans))
	for _, plan := range plans {
		planIDs = append(planIDs, plan.ID)
	}
	actionsByPlan, err := s.repo.ActionsByPlanIDs(planIDs)
	if err != nil {
		return nil, err
	}
	out := make([]RecommendationPlanSummary, 0, len(plans))
	for _, plan := range plans {
		actions := normalizeRecommendationActions(actionsByPlan[plan.ID])
		executable, blocked := 0, 0
		for _, action := range actions {
			if action.ActionType != "notify_only" && action.Status != "applied" && (action.BlockedReason == "" || action.ConfirmedAt != nil) {
				executable++
			} else if (action.BlockedReason != "" && action.ConfirmedAt == nil) || action.ActionType == "notify_only" {
				blocked++
			}
		}
		out = append(out, RecommendationPlanSummary{RecommendationPlan: plan, ActionCount: len(actions), ExecutableCount: executable, BlockedCount: blocked})
	}
	return out, nil
}

type RecommendationPlanSummary struct {
	storage.RecommendationPlan
	ActionCount     int `json:"action_count"`
	ExecutableCount int `json:"executable_count"`
	BlockedCount    int `json:"blocked_count"`
}

func (s *Service) Plan(id uint) (*PlanDetail, error) {
	plan, err := s.repo.Plan(id)
	if err != nil {
		return nil, err
	}
	actions, err := s.repo.Actions(id)
	if err != nil {
		return nil, err
	}
	actions = normalizeRecommendationActions(actions)
	scenarios, err := s.repo.Scenarios(id)
	if err != nil {
		return nil, err
	}
	detail := &PlanDetail{
		RecommendationPlan: *plan,
		Summary:            decodeMap(plan.SummaryJSON),
		Actions:            make([]ActionView, 0, len(actions)),
		Scenarios:          make([]ScenarioView, 0, len(scenarios)),
	}
	for _, action := range actions {
		detail.Actions = append(detail.Actions, ActionView{RecommendationAction: action, Before: decodeMap(action.BeforeJSON), After: decodeMap(action.AfterJSON), Impact: decodeMap(action.ImpactJSON)})
	}
	for _, scenario := range scenarios {
		detail.Scenarios = append(detail.Scenarios, ScenarioView{StrategyScenarioResult: scenario, Result: decodeMap(scenario.ResultJSON)})
	}
	return detail, nil
}

func (s *Service) Evaluate(ctx context.Context, trigger string) (*PlanDetail, error) {
	s.evaluateMu.Lock()
	defer s.evaluateMu.Unlock()
	s.advice.latest.Store(nil)

	policy, err := s.repo.Policy()
	if err != nil {
		return nil, err
	}
	if err := s.recoverNativeAutomation(ctx); err != nil {
		return nil, err
	}
	if !policy.Enabled {
		return nil, errors.New("策略已停用")
	}
	downstreamItem, err := s.downstreams.Get()
	if err != nil {
		return nil, err
	}
	if !downstreamItem.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	state, err := s.control.ReadControlState(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	facts24, err := s.margins.ListFacts(downstreamItem.ID, now.Add(-24*time.Hour), now)
	if err != nil {
		return nil, err
	}
	facts1, err := s.margins.ListFacts(downstreamItem.ID, now.Add(-time.Hour), now)
	if err != nil {
		return nil, err
	}
	healthSignals, healthSummary, err := s.healthSignals(downstreamItem.ID)
	if err != nil {
		return nil, err
	}
	healthSummary = summarizeChannelHealth(state.Channels, healthSignals, healthSummary)
	input := adviceInputs{policy: *policy, facts: facts24, signals: healthSignals}
	if len(state.Channels) <= 4096 && len(state.GroupRatios) <= 16384 && len(facts24) <= 100000 {
		input.contracts = make(observedContracts)
	}
	plan, actions, scenarios, err := s.buildPlanWithCosts(input.contracts.record(s.currentChannelCostBase), *policy, state, facts24, facts1, healthSignals, healthSummary, trigger, now)
	if err != nil {
		return nil, err
	}
	finish := func(detail *PlanDetail) *PlanDetail {
		input.capture(state, s.control)
		detail = s.maybeExecuteAutomatically(ctx, *policy, detail, now)
		if detail != nil {
			s.advice.submit(input, adviceSnapshot{
				view:              V2Advice{ObservedAt: now, ValidUntil: detail.ValidUntil, PlanID: detail.ID, PolicyVersion: policy.Version, DownstreamID: downstreamItem.ID},
				downstreamUpdated: downstreamItem.UpdatedAt, baseHash: plan.BaseStateHash,
			})
		}
		return detail
	}
	if existing, existingErr := s.preparePlanDigest(plan, now); existingErr != nil {
		return nil, existingErr
	} else if existing != nil {
		return finish(existing), nil
	}
	if err := s.repo.CreatePlan(plan, actions, scenarios); err != nil {
		return nil, err
	}
	s.publish(ctx, eventbus.Event{
		Type:          "strategy.plan.generated",
		Source:        "strategy",
		AggregateType: "strategy_plan",
		AggregateID:   fmt.Sprint(plan.ID),
		Summary:       "策略推荐计划已生成",
		Data: map[string]any{
			"plan_id":      plan.ID,
			"trigger":      trigger,
			"status":       plan.Status,
			"action_count": len(actions),
			"valid_until":  plan.ValidUntil,
		},
	})
	detail, err := s.Plan(plan.ID)
	if err != nil {
		return nil, err
	}
	return finish(detail), nil
}

func (s *Service) maybeExecuteAutomatically(ctx context.Context, policy storage.StrategyPolicy, detail *PlanDetail, now time.Time) *PlanDetail {
	if detail == nil || policy.Mode != "execute" {
		return detail
	}
	actions, err := s.repo.Actions(detail.ID)
	if err != nil {
		return detail
	}
	actions = normalizeRecommendationActions(actions)
	if !hasAutomaticExecution(actions) {
		return detail
	}
	if cooldownReason := s.automaticCooldownReason(policy, actions, now); cooldownReason != "" {
		reason := mergePlanBlockedReasons(intrinsicPlanBlockedReason(actions), cooldownReason)
		_ = s.repo.UpdatePlanStatus(detail.ID, "approval_required", reason)
		if refreshed, err := s.Plan(detail.ID); err == nil {
			return refreshed
		}
		return detail
	}
	var executeErr error
	if control, ok := s.control.(nativeStrategyControl); ok && control.NativeDataEnabled() {
		executeErr = s.executeNativeAutomatically(ctx, policy, detail.ID)
	} else {
		_, executeErr = s.execute(ctx, detail.ID, 0, "scheduler", false, "", true)
	}
	if err := executeErr; err != nil {
		if s.log != nil {
			s.log.Warn("automatic strategy execution failed", "plan", detail.ID, "err", err)
		}
	}
	if refreshed, err := s.Plan(detail.ID); err == nil {
		return refreshed
	}
	return detail
}

func (s *Service) preparePlanDigest(plan *storage.RecommendationPlan, now time.Time) (*PlanDetail, error) {
	contentDigest := plan.PlanDigest
	candidateDigest := contentDigest
	for {
		existing, err := s.repo.PlanByDigest(candidateDigest)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			plan.PlanDigest = candidateDigest
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if reusableEvaluationPlan(existing, now) {
			return s.Plan(existing.ID)
		}
		candidateDigest = digest(map[string]any{
			"content_digest":       contentDigest,
			"previous_plan_digest": candidateDigest,
			"previous_plan_id":     existing.ID,
		})
	}
}

func reusableEvaluationPlan(plan *storage.RecommendationPlan, now time.Time) bool {
	if plan.Status == "executing" {
		return true
	}
	if !plan.ValidUntil.After(now) {
		return false
	}
	switch plan.Status {
	case "rejected", "applied", "superseded", "conflicted":
		return false
	default:
		return true
	}
}

type channelHealth struct {
	state      storage.HealthState
	rawState   storage.HealthState
	reason     string
	fresh      bool
	stateSince time.Time
}

type healthSummary struct {
	downstreamID uint
	used         bool
	configured   int
	healthy      int
	degraded     int
	halfOpen     int
	open         int
	unknown      int
	manualOff    int
}

func (s *Service) healthSignals(downstreamID uint) (map[int64]channelHealth, healthSummary, error) {
	summary := healthSummary{used: s.health != nil, downstreamID: downstreamID}
	if s.health == nil {
		return nil, summary, nil
	}
	targets, err := s.health.ListTargets(false)
	if err != nil {
		return nil, summary, err
	}
	snapshots, err := s.health.ListSnapshots()
	if err != nil {
		return nil, summary, err
	}
	snapshotByTarget := make(map[uint]storage.HealthSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		snapshotByTarget[snapshot.TargetID] = snapshot
	}
	signals := make(map[int64]channelHealth)
	now := time.Now()
	for _, target := range targets {
		if target.DownstreamID != downstreamID {
			continue
		}
		signal := channelHealth{state: storage.HealthStateUnknown, rawState: storage.HealthStateUnknown, reason: "暂无健康快照"}
		if snapshot, ok := snapshotByTarget[target.ID]; ok {
			signal.state, signal.rawState, signal.reason = snapshot.State, snapshot.State, snapshot.Reason
			signal.stateSince = snapshot.StateSince
			policy := target.EffectiveThresholds
			storage.NormalizeHealthThresholdPolicy(&policy)
			freshAfter := now.Add(-time.Duration(policy.Unknown.StaleAfterSeconds) * time.Second)
			signal.fresh = target.Enabled && snapshot.ObservedAt != nil && !snapshot.ObservedAt.Before(freshAfter) &&
				!snapshot.ObservedAt.After(now) && snapshot.PendingState == ""
			if baseline := healthservice.RecoveryBaseline(&snapshot); baseline.State != snapshot.State {
				signal.state = baseline.State
				signal.reason = "健康证据过期，等待故障恢复验证"
			}
		}
		if !target.Enabled {
			// Disabling monitoring means health is unknown; it does not disable the
			// remote channel itself. Keep it available for manual planning while
			// preventing automatic execution.
			signal.state, signal.rawState, signal.reason = storage.HealthStateUnknown, storage.HealthStateUnknown, "渠道健康监控未启用"
		}
		if storage.StrategyHealthStateExempt(target, signal.rawState) {
			reason := signal.reason
			if reason == "" {
				reason = "无"
			}
			signal.state = storage.HealthStateHealthy
			signal.reason = fmt.Sprintf("原健康状态 %s 已按渠道豁免视为健康（%s）", signal.rawState, reason)
		}
		signals[target.DownstreamChannelID] = signal
		summary.configured++
	}
	return signals, summary, nil
}

func summarizeChannelHealth(channels []downstream.RemoteChannel, signals map[int64]channelHealth, summary healthSummary) healthSummary {
	summary.healthy, summary.degraded, summary.halfOpen = 0, 0, 0
	summary.open, summary.unknown, summary.manualOff = 0, 0, 0
	if !summary.used {
		return summary
	}
	for _, channel := range channels {
		if channel.Status != 1 {
			continue
		}
		signal := signals[channel.ID]
		rawState := signal.rawState
		if rawState == "" {
			rawState = signal.state
		}
		switch rawState {
		case storage.HealthStateHealthy:
			summary.healthy++
		case storage.HealthStateDegraded:
			summary.degraded++
		case storage.HealthStateHalfOpen:
			summary.halfOpen++
		case storage.HealthStateOpen:
			summary.open++
		case storage.HealthStateManualOff:
			summary.manualOff++
		default:
			summary.unknown++
		}
	}
	return summary
}

func (s *Service) automaticCooldownReason(policy storage.StrategyPolicy, actions []storage.RecommendationAction, now time.Time) string {
	if hasV2Groups(policy) {
		return "" // Evaluated per bundle at planning and again under executeMu.
	}
	hasPendingNonPriceAction := false
	for _, action := range actions {
		if action.ActionType != "notify_only" && action.ActionType != "set_group_ratio" && action.Status != "applied" {
			hasPendingNonPriceAction = true
			break
		}
	}
	if !hasPendingNonPriceAction {
		return ""
	}
	if policy.CooldownMinutes <= 0 {
		return ""
	}
	last, err := s.repo.LastSuccessfulExecution()
	if err != nil || last.FinishedAt == nil {
		return ""
	}
	until := last.FinishedAt.Add(time.Duration(policy.CooldownMinutes) * time.Minute)
	if now.Before(until) {
		return fmt.Sprintf("自动执行冷却至 %s", until.Format("2006-01-02 15:04:05"))
	}
	return ""
}

func (s *Service) EvaluateScheduled(ctx context.Context) error {
	_, err := s.Evaluate(ctx, "scheduler")
	return err
}

func (s *Service) IsUpstreamChannelBound(upstreamChannelID uint) (bool, error) {
	if s.downstreams == nil {
		return false, nil
	}
	return s.downstreams.HasKeyBindingForUpstreamChannel(upstreamChannelID)
}

func allAutoEligible(actions []storage.RecommendationAction) bool {
	count := 0
	for _, action := range actions {
		if action.ActionType == "notify_only" || action.BlockedReason != "" {
			return false
		}
		count++
		if !action.AutoEligible {
			return false
		}
	}
	return count > 0
}

func intrinsicPlanBlockedReason(actions []storage.RecommendationAction) string {
	blocked := 0
	for _, action := range normalizeRecommendationActions(actions) {
		if action.Status == "applied" || action.ConfirmedAt != nil {
			continue
		}
		if action.ActionType == "notify_only" || action.BlockedReason != "" {
			blocked++
		}
	}
	if blocked == 0 {
		return ""
	}
	return fmt.Sprintf("%d 个动作被门禁阻止", blocked)
}

func mergePlanBlockedReasons(reasons ...string) string {
	merged := []string{}
	for _, reason := range reasons {
		reason = strings.TrimSpace(reason)
		if reason != "" && !containsString(merged, reason) {
			merged = append(merged, reason)
		}
	}
	return strings.Join(merged, "；")
}

func decodeMap(raw string) map[string]any {
	value := map[string]any{}
	_ = json.Unmarshal([]byte(raw), &value)
	return value
}

func jsonString(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", fmt.Errorf("策略数据 JSON 序列化失败: %w", err)
	}
	return string(data), nil
}

func digest(value any) string {
	data, _ := json.Marshal(value)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("%x", sum[:])
}

func floatValue(value *float64) any {
	if value == nil {
		return nil
	}
	return *value
}

func almostEqual(left, right float64) bool { return math.Abs(left-right) < 0.00005 }

func contains(values []string, target string) bool {
	for _, value := range values {
		if strings.TrimSpace(value) == target {
			return true
		}
	}
	return false
}

func parseModels(raw string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, value := range strings.Split(raw, ",") {
		value = strings.TrimSpace(value)
		if value != "" {
			out[value] = struct{}{}
		}
	}
	return out
}

func supportsModels(channel downstream.RemoteChannel, required map[string]struct{}) bool {
	models := parseModels(channel.Models)
	if len(required) == 0 {
		return true
	}
	for model := range required {
		if _, ok := models[model]; !ok {
			return false
		}
	}
	return true
}

// qualityConfidence 评估一段利润证据的可信度。
//
// 保持原有的“结算状态 + 覆盖率 + 质量枚举”语义不变：这个函数同时被成本
// 置信度门禁、健康切换与计划置信度使用，收紧它会连带改变大量与定价无关
// 的判定。真正需要“样本是否充分”的地方（自动降价）改用下面的
// lowerEvidenceSufficient 单独把关。
func qualityConfidence(aggregate storage.MarginAggregate) string {
	if aggregate.SettlementStatus == "settled" && aggregate.CoverageRate >= 0.9 && (aggregate.Quality == storage.MarginQualityExact || aggregate.Quality == storage.MarginQualityEstimated) {
		return "high"
	}
	if aggregate.CoverageRate >= 0.5 && aggregate.GrossMarginRate != nil {
		return "medium"
	}
	return "low"
}

// lowerEvidenceSufficient 判断“降价证据”是否真的足够强。
//
// 这是修复 0.17 → 0.11 那次事故的关键补充。原判定只要求
// qualityConfidence(...) == "high"，而该条件衡量的是覆盖率与质量枚举——
// 2 行 exact 记录的覆盖率就是 1.0，于是 2 行、同属 1 个小时、偏差系数
// 与同日其余分桶相差 250 倍的样本，也能满足“high”并放行自动降价。
//
// 自动降价是永久且全体用户可见的，因此这里额外要求样本量、时间跨度与
// 分桶稳定性，与成本基准修正门禁使用同一组阈值。
func lowerEvidenceSufficient(aggregate storage.MarginAggregate) bool {
	if qualityConfidence(aggregate) != "high" {
		return false
	}
	if aggregate.Samples < amendLowerMinSamples || aggregate.Buckets < amendLowerMinHours {
		return false
	}
	if math.IsInf(aggregate.Dispersion, 0) || aggregate.Dispersion > amendLowerMaxDispersion {
		return false
	}
	return true
}

func uniqueInt(values []int) (int, bool) {
	if len(values) == 0 {
		return 0, false
	}
	first := values[0]
	for _, value := range values[1:] {
		if value != first {
			return 0, false
		}
	}
	return first, true
}

func mapKeysSorted(values map[string][]storage.MarginFact) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
