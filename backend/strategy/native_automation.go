package strategy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

type nativeAutomationControl interface {
	nativeStrategyControl
	NativeAutomationStatus(context.Context) (*nativedata.AutomationStatus, error)
	ConfigureNativeAutomation(context.Context, []byte) (*nativedata.AutomationStatus, error)
}
type nativePricingAutomationControl interface {
	nativeStrategyPricingControl
	NativePricingAutomationStatus(context.Context) (*nativedata.AutomationStatus, error)
	ConfigureNativePricingAutomation(context.Context, []byte) (*nativedata.AutomationStatus, error)
}
type NativeAutomationView struct {
	nativedata.AutomationStatus
	Available            bool   `json:"available"`
	CanAuthorize         bool   `json:"can_authorize"`
	CurrentPolicyVersion int    `json:"current_policy_version"`
	CanEnable            bool   `json:"can_enable"`
	EnableBody           string `json:"enable_body"`
	PermanentEnableBody  string `json:"permanent_enable_body,omitempty"`
	DisableBody          string `json:"disable_body"`
}

func nativeAutomationPolicy(policy *storage.StrategyPolicy) (nativedata.AutomationPolicy, error) {
	// JSON encodes map keys deterministically. Bind all policy inputs, rather
	// than trusting only a version counter or inheriting a migrated execute flag.
	body, err := json.Marshal(policy)
	if err != nil {
		return nativedata.AutomationPolicy{}, errors.New("策略内容无法生成授权摘要")
	}
	hash := sha256.Sum256(body)
	return nativedata.AutomationPolicy{Enabled: true, PolicyID: policy.ID, PolicyVersion: policy.Version, PolicyHash: hex.EncodeToString(hash[:])}, nil
}
func nativeAutomaticActor(actor string) bool {
	value, ok := strings.CutPrefix(actor, "newapi-auto:")
	id, err := strconv.ParseUint(value, 10, 63)
	return ok && err == nil && id > 0 && strconv.FormatUint(id, 10) == value
}

func (s *Service) NativeAutomation(ctx context.Context) (*NativeAutomationView, error) {
	control, ok := s.control.(nativeAutomationControl)
	if !ok || !control.NativeDataEnabled() || !control.ChannelControlsReady() {
		return &NativeAutomationView{}, nil
	}
	status, err := control.NativeAutomationStatus(ctx)
	if err != nil {
		return &NativeAutomationView{}, nil
	} // older host: manual execution stays available
	policy, err := s.repo.Policy()
	if err != nil {
		return nil, err
	}
	binding, err := nativeAutomationPolicy(policy)
	if err != nil {
		return nil, err
	}
	canEnable := policy.Enabled && policy.Mode == "execute" && (policy.AutoWeight || policy.AutoPriority || policy.AutoHealthFailover)
	active := status.Enabled && canEnable && status.PolicyID == binding.PolicyID && status.PolicyVersion == binding.PolicyVersion && status.PolicyHash == binding.PolicyHash
	value := &NativeAutomationView{AutomationStatus: *status, Available: true, CanEnable: canEnable, CurrentPolicyVersion: policy.Version}
	value.Enabled = active
	body, err := json.Marshal(binding)
	if err != nil {
		return nil, err
	}
	value.EnableBody = string(body)
	if status.SupportsNeverExpires {
		binding.NeverExpires = true
		body, err = json.Marshal(binding)
		if err != nil {
			return nil, err
		}
		value.PermanentEnableBody = string(body)
		binding.NeverExpires = false
	}
	binding.Enabled = false
	body, err = json.Marshal(binding)
	value.DisableBody = string(body)
	return value, err
}

func (s *Service) ConfigureNativeAutomation(ctx context.Context, body []byte) (*NativeAutomationView, error) {
	s.executeMu.Lock()
	defer s.executeMu.Unlock()
	control, ok := s.control.(nativeAutomationControl)
	if !ok || !control.NativeDataEnabled() || !control.ChannelControlsReady() {
		return nil, downstream.ErrNativeWriteNotReady
	}
	view, err := s.NativeAutomation(ctx)
	if err != nil {
		return nil, err
	}
	enabling := string(body) == view.EnableBody || (view.PermanentEnableBody != "" && string(body) == view.PermanentEnableBody)
	if !view.Available || (string(body) != view.DisableBody && (!view.CanEnable || !enabling)) {
		return nil, errors.New("策略已修改或未开启自动执行，请重新读取后授权")
	}
	if _, err := control.ConfigureNativeAutomation(ctx, body); err != nil {
		return nil, err
	}
	return s.NativeAutomation(ctx)
}

func nativeAutomaticRoutingActions(actions []storage.RecommendationAction, actionID uint) (executionSelection, error) {
	selection, err := selectExecutionActions(actions, actionID, false, true)
	if err != nil {
		return selection, err
	}
	selected := []storage.RecommendationAction{}
	for _, bundle := range recommendationActionBundles(selection.actions) {
		routing := true
		for _, action := range bundle {
			if action.BlockedReason != "" || (action.ActionType != "set_priority" && action.ActionType != "set_weight" && action.ActionType != "set_group_routing") {
				routing = false
			}
		}
		if routing {
			selected = append(selected, bundle...)
		}
	}
	if len(selected) == 0 {
		return executionSelection{}, errors.New("没有可自动执行的完整路由策略组")
	}
	return executionSelection{actions: selected}, nil
}

func (s *Service) executeNativeAutomatically(ctx context.Context, policy storage.StrategyPolicy, planID uint) error {
	binding, err := nativeAutomationPolicy(&policy)
	if err != nil {
		return err
	}
	pricing, err := s.NativePricingAutomation(ctx)
	if err != nil {
		return err
	}
	if pricing.Enabled && nativeAutomaticPricingActor(pricing.Actor) {
		priceCtx := nativedata.WithPricingAutomation(ctx, binding, pricing.Actor, false)
		s.executeMu.Lock()
		_, _, _, command, _, proposalErr := s.nativeExecutionProposal(priceCtx, s.control.(nativeStrategyControl), planID, 0, "strategy-"+uuid.NewString(), nativeExecutionOptions{Automatic: true})
		s.executeMu.Unlock()
		if proposalErr == nil {
			body, err := json.Marshal(command)
			if err != nil {
				return err
			}
			_, err = s.executeNative(priceCtx, planID, 0, pricing.Actor, body, false, true)
			return err
		}
		if !errors.Is(proposalErr, errNoAutomaticPricingActions) {
			return proposalErr
		}
	}
	view, err := s.NativeAutomation(ctx)
	if err != nil {
		return err
	}
	if !view.Enabled || !nativeAutomaticActor(view.Actor) {
		return errors.New("自动执行未授权，或授权已撤销、过期、策略已修改")
	}
	ctx = nativedata.WithAutomation(ctx, binding, view.Actor, false)
	s.executeMu.Lock()
	_, _, _, command, _, err := s.nativeExecutionProposal(ctx, s.control.(nativeStrategyControl), planID, 0, "strategy-"+uuid.NewString(), nativeExecutionOptions{Automatic: true})
	s.executeMu.Unlock()
	if err != nil {
		return err
	}
	body, err := json.Marshal(command)
	if err != nil {
		return err
	}
	_, err = s.executeNative(ctx, planID, 0, view.Actor, body, false, true)
	return err
}

// Before generating another plan, finish old automatic receipts using their
// original actor and bytes. Recovery never writes an absent host command.
func (s *Service) recoverNativeAutomation(ctx context.Context) error {
	control, ok := s.control.(nativeAutomationControl)
	if !ok || !control.NativeDataEnabled() || !control.ChannelControlsReady() {
		return nil
	}
	records, err := s.repo.PendingNativeAutomation(ctx, "")
	if err != nil {
		return err
	}
	for _, record := range records {
		if !nativeAutomaticActor(record.Journal.Actor) && !nativeAutomaticPricingActor(record.Journal.Actor) {
			return errors.New("自动路由回执主体无效")
		}
		status, err := control.NativeAutomationStatus(ctx)
		if nativeAutomaticPricingActor(record.Journal.Actor) {
			priced, ok := s.control.(nativePricingAutomationControl)
			if !ok {
				return downstream.ErrNativeWriteNotReady
			}
			status, err = priced.NativePricingAutomationStatus(ctx)
		}
		if err != nil {
			return err
		}
		ctx := nativedata.WithAutomation(ctx, status.AutomationPolicy, record.Journal.Actor, true)
		if nativeAutomaticPricingActor(record.Journal.Actor) {
			ctx = nativedata.WithPricingAutomation(ctx, status.AutomationPolicy, record.Journal.Actor, true)
		}
		if _, err := s.executeNative(ctx, record.Journal.PlanID, record.Journal.ActionID, record.Journal.Actor, []byte(record.Journal.Body), true, true); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) validateNativeAutomaticPolicy(plan *storage.RecommendationPlan, actions []storage.RecommendationAction) error {
	policy, err := s.repo.Policy()
	if err != nil {
		return err
	}
	version, valid := decodeMap(plan.SummaryJSON)["policy_version"].(float64)
	if !policy.Enabled || policy.Mode != "execute" || policy.ID != plan.PolicyID || !valid || version != float64(policy.Version) {
		return errors.New("自动策略已变化，请重新评估并授权")
	}
	hasRouting := false
	for _, action := range actions {
		hasRouting = hasRouting || action.ActionType != "set_group_ratio"
	}
	if !hasRouting || hasV2Groups(*policy) {
		return nil
	} // pure prices retain their original per-direction cooldowns
	// A DB outage must not turn a cooldown check into permission to write.
	last, err := s.repo.LastSuccessfulExecution()
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	// All selected actions are pending routing actions. Use this one successful
	// read, so a second failed query cannot accidentally bypass the cooldown.
	if err == nil && last.FinishedAt != nil && policy.CooldownMinutes > 0 {
		until := last.FinishedAt.Add(time.Duration(policy.CooldownMinutes) * time.Minute)
		if time.Now().Before(until) {
			return fmt.Errorf("自动执行冷却至 %s", until.Format("2006-01-02 15:04:05"))
		}
	}
	return nil
}

func nativeAutomaticPricingActor(actor string) bool {
	parts := strings.Split(actor, ":")
	if len(parts) != 3 || parts[0] != "newapi-auto-pricing" {
		return false
	}
	id, e := strconv.ParseUint(parts[1], 10, 63)
	version, ve := strconv.ParseUint(parts[2], 10, 63)
	return e == nil && ve == nil && id > 0 && version > 0 && parts[1] == strconv.FormatUint(id, 10) && parts[2] == strconv.FormatUint(version, 10)
}
func (s *Service) NativePricingAutomation(ctx context.Context) (*NativeAutomationView, error) {
	control, ok := s.control.(nativePricingAutomationControl)
	if !ok || !control.StrategyPricingControlsReady() {
		return &NativeAutomationView{}, nil
	}
	status, err := control.NativePricingAutomationStatus(ctx)
	if err != nil {
		return &NativeAutomationView{}, nil
	}
	policy, err := s.repo.Policy()
	if err != nil {
		return nil, err
	}
	binding, err := nativeAutomationPolicy(policy)
	if err != nil {
		return nil, err
	}
	state, err := control.ReadNativeGroupRatioControls(ctx)
	if err != nil {
		return nil, err
	}
	binding.Limits = map[string]nativedata.PricingLimit{}
	for group, base := range state.GroupRatios {
		if base <= 0 || math.IsNaN(base) || math.IsInf(base, 0) {
			continue
		}
		priceControl := storage.EffectiveStrategyPriceControlForGroup(*policy, group)
		limit := nativedata.PricingLimit{}
		if priceControl.AutoRaisePrice {
			limit.MaxRaisePct = raiseLimit(*policy, priceControl, true)
		}
		if priceControl.AutoLowerPrice {
			limit.MaxLowerPct = policy.MaxLowerPct
		}
		if limit.MaxRaisePct > 0 || limit.MaxLowerPct > 0 {
			binding.Limits[group] = limit
		}
	}
	canEnable := policy.Enabled && policy.Mode == "execute" && len(binding.Limits) > 0 && len(binding.Limits) <= 100
	for _, limit := range binding.Limits {
		if limit.MaxRaisePct < 0 || limit.MaxRaisePct > 1 || limit.MaxLowerPct < 0 || limit.MaxLowerPct > 1 || math.IsNaN(limit.MaxRaisePct) || math.IsNaN(limit.MaxLowerPct) {
			canEnable = false
		}
	}
	approved, _ := json.Marshal(status.Limits)
	current, _ := json.Marshal(binding.Limits)
	view := &NativeAutomationView{AutomationStatus: *status, Available: true, CanEnable: canEnable, CurrentPolicyVersion: policy.Version}
	view.Enabled = status.Enabled && canEnable && status.PolicyID == binding.PolicyID && status.PolicyVersion == binding.PolicyVersion && status.PolicyHash == binding.PolicyHash && string(approved) == string(current)
	priceBody := map[string]any{"enabled": true, "policy_id": binding.PolicyID, "policy_version": binding.PolicyVersion, "policy_hash": binding.PolicyHash, "limits": binding.Limits}
	body, err := json.Marshal(priceBody)
	if err != nil {
		return nil, err
	}
	view.EnableBody = string(body)
	if status.SupportsNeverExpires {
		priceBody["never_expires"] = true
		body, err = json.Marshal(priceBody)
		if err != nil {
			return nil, err
		}
		view.PermanentEnableBody = string(body)
		delete(priceBody, "never_expires")
	}
	priceBody["enabled"] = false
	body, err = json.Marshal(priceBody)
	view.DisableBody = string(body)
	return view, err
}
func (s *Service) ConfigureNativePricingAutomation(ctx context.Context, body []byte) (*NativeAutomationView, error) {
	s.executeMu.Lock()
	defer s.executeMu.Unlock()
	view, err := s.NativePricingAutomation(ctx)
	if err != nil {
		return nil, err
	}
	enabling := string(body) == view.EnableBody || (view.PermanentEnableBody != "" && string(body) == view.PermanentEnableBody)
	if !view.Available || (string(body) != view.DisableBody && (!view.CanEnable || !enabling)) {
		return nil, errors.New("策略或分组已修改，请重新读取后授权自动调价")
	}
	if _, err := s.control.(nativePricingAutomationControl).ConfigureNativePricingAutomation(ctx, body); err != nil {
		return nil, err
	}
	return s.NativePricingAutomation(ctx)
}

var errNoAutomaticPricingActions = errors.New("没有可自动执行的完整调价策略组")

func (s *Service) nativeAutomaticPricingActions(ctx context.Context, actions []storage.RecommendationAction, actionID uint) (executionSelection, error) {
	selection, err := selectExecutionActions(actions, actionID, false, true)
	if err != nil {
		return selection, err
	}
	routing, _ := s.NativeAutomation(ctx)
	allowRouting := routing != nil && routing.Enabled
	selected := []storage.RecommendationAction{}
	hasPrice := false
	for _, bundle := range recommendationActionBundles(selection.actions) {
		supported, price := true, false
		for _, action := range bundle {
			if action.ActionType == "set_group_ratio" {
				price = true
			}
			if action.BlockedReason != "" || (action.ActionType != "set_group_ratio" && action.ActionType != "set_priority" && action.ActionType != "set_weight" && action.ActionType != "set_group_routing") {
				supported = false
			}
		}
		if !allowRouting {
			for _, a := range bundle {
				if a.ActionType != "set_group_ratio" && decodeMap(a.ImpactJSON)["decision_v2"] == true {
					supported = false
				}
			}
		}
		if supported && (price || allowRouting) {
			selected = append(selected, bundle...)
			hasPrice = hasPrice || price
		}
	}
	if !hasPrice {
		return executionSelection{}, errNoAutomaticPricingActions
	}
	policy, err := s.repo.Policy()
	if err != nil {
		return executionSelection{}, err
	}
	if err := s.validateAutomaticRatioActions(selected, *policy, time.Now()); err != nil {
		return executionSelection{}, err
	}
	for _, action := range selected {
		if action.ActionType != "set_group_ratio" {
			continue
		}
		before, beforeOK := numberFloat(decodeMap(action.BeforeJSON)["ratio"])
		after, afterOK := numberFloat(decodeMap(action.AfterJSON)["ratio"])
		control := storage.EffectiveStrategyPriceControlForGroup(*policy, action.ScopeID)
		if !beforeOK || !afterOK || before <= 0 || after <= 0 || after == before || (after > before && !control.AutoRaisePrice) || (after < before && !control.AutoLowerPrice) {
			return executionSelection{}, errors.New("策略自动调价方向已变化")
		}
	}
	return executionSelection{actions: selected}, nil
}
