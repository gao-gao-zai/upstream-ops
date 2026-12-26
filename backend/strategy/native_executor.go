package strategy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

type nativeStrategyControl interface {
	NativeDataEnabled() bool
	ChannelControlsReady() bool
	ReadNativeChannelControls(context.Context) ([]nativedata.ControlChannel, error)
	ApplyNativeChannelControls(context.Context, []byte) (*nativedata.ControlResult, error)
}

type nativeStrategyPricingControl interface {
	StrategyPricingControlsReady() bool
	ReadNativeGroupRatioControls(context.Context) (*nativedata.GroupRatioState, error)
	ApplyNativeStrategyPricingControls(context.Context, []byte) (*nativedata.ControlResult, error)
}

type NativeStrategyCommand struct {
	Body     string `json:"body"`
	Recovery bool   `json:"recovery"`
	ActionID uint   `json:"action_id"`
	RunID    uint   `json:"run_id,omitempty"`
	Pricing  bool   `json:"pricing"`
	Override bool   `json:"override"`
}

type nativeExecutionOptions struct {
	Automatic bool
	Override  bool
}

func nativeStrategyActor(actor string) bool {
	value, ok := strings.CutPrefix(actor, "newapi:")
	id, err := strconv.ParseUint(value, 10, 63)
	return ok && err == nil && id > 0 && strconv.FormatUint(id, 10) == value
}

// Preparing a command is read-only. Unfinished commands survive page reloads
// and worker restarts and always retain their original actor and exact bytes.
func (s *Service) PrepareNativeExecution(ctx context.Context, planID, actionID uint, actor string) (*NativeStrategyCommand, error) {
	return s.prepareNativeExecution(ctx, planID, actionID, actor, false)
}

func (s *Service) PrepareNativeOverride(ctx context.Context, planID, actionID uint, actor string) (*NativeStrategyCommand, error) {
	if actionID == 0 {
		return nil, errors.New("人工覆盖必须选择一个策略组")
	}
	return s.prepareNativeExecution(ctx, planID, actionID, actor, true)
}

func (s *Service) prepareNativeExecution(ctx context.Context, planID, actionID uint, actor string, override bool) (*NativeStrategyCommand, error) {
	s.executeMu.Lock()
	defer s.executeMu.Unlock()
	control, ok := s.control.(nativeStrategyControl)
	if !ok || !control.NativeDataEnabled() || !control.ChannelControlsReady() || !nativeStrategyActor(actor) {
		return nil, downstream.ErrNativeWriteNotReady
	}
	pending, err := s.repo.PendingNativeStrategy(ctx, planID, actor)
	if err != nil {
		return nil, err
	}
	if pending != nil {
		return nativePreparedCommand(pending.Journal.Body, true, pending.Journal.ActionID, pending.Journal.RunID), nil
	}
	plan, planErr := s.repo.Plan(planID)
	if planErr != nil {
		return nil, planErr
	}
	completed := plan.Status == "applied"
	if actionID != 0 {
		action, actionErr := s.repo.Action(planID, actionID)
		if actionErr != nil {
			return nil, actionErr
		}
		completed = action.Status == "applied"
	}
	if completed {
		record, err := s.repo.CompletedNativeStrategy(ctx, planID, actionID, actor)
		if err != nil {
			return nil, err
		}
		if record != nil {
			return nativePreparedCommand(record.Journal.Body, true, record.Journal.ActionID, record.Journal.RunID), nil
		}
	}
	_, _, _, command, _, err := s.nativeExecutionProposal(ctx, control, planID, actionID, "strategy-"+uuid.NewString(), nativeExecutionOptions{Override: override})
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(command)
	value := nativePreparedCommand(string(body), false, actionID, 0)
	value.Override = override
	return value, err
}

func nativePreparedCommand(body string, recovery bool, actionID, runID uint) *NativeStrategyCommand {
	var envelope nativedata.StrategyOverrideCommand
	_ = json.Unmarshal([]byte(body), &envelope)
	hostBody := []byte(body)
	if envelope.Command != nil {
		hostBody = envelope.Command
	}
	var command nativedata.ControlCommand
	_ = json.Unmarshal(hostBody, &command)
	return &NativeStrategyCommand{Body: body, Recovery: recovery, ActionID: actionID, RunID: runID, Pricing: command.GroupRatios != nil, Override: envelope.Command != nil}
}

func (s *Service) nativeExecutionProposal(ctx context.Context, control nativeStrategyControl, planID, actionID uint, commandID string, options ...nativeExecutionOptions) (*storage.RecommendationPlan, []storage.RecommendationAction, []storage.RecommendationAction, nativedata.ControlCommand, string, error) {
	var command nativedata.ControlCommand
	plan, err := s.repo.Plan(planID)
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	if !canExecutePlan(plan.Status) || !plan.ValidUntil.After(time.Now()) {
		return nil, nil, nil, command, "", errors.New("计划不能执行或已过期，请重新评估")
	}
	actions, err := s.repo.Actions(planID)
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	mode := nativeExecutionOptions{}
	if len(options) > 0 {
		mode = options[0]
	}
	if mode.Override && (actionID == 0 || mode.Automatic) {
		return nil, nil, nil, command, "", errors.New("人工覆盖必须选择一个策略组，且不能用于自动执行")
	}
	selection, err := selectExecutionActions(actions, actionID, mode.Override, false)
	if mode.Automatic {
		if nativedata.IsPricingAutomation(ctx) {
			selection, err = s.nativeAutomaticPricingActions(ctx, actions, actionID)
		} else {
			selection, err = nativeAutomaticRoutingActions(actions, actionID)
		}
		if err == nil {
			err = s.validateNativeAutomaticPolicy(plan, selection.actions)
		}
	}
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	if err = s.validateExecutionScenarios(planID, selection.actions); err != nil {
		return nil, nil, nil, command, "", err
	}
	state, err := s.control.ReadControlState(ctx)
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	expected := plan.BaseStateHash
	previous, err := s.repo.LastAppliedRunForPlan(planID)
	if err == nil {
		expected = previous.FinalStateHash
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil, nil, command, "", err
	}
	if state.Hash != expected {
		return nil, nil, nil, command, "", errors.New("下游配置已变化，请重新生成建议")
	}
	if err := s.recheckV2(plan, selection.actions, state, mode.Automatic); err != nil {
		return nil, nil, nil, command, "", err
	}
	controls, err := control.ReadNativeChannelControls(ctx)
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	// Snapshot and control versions are separate reads. Do not adopt a newer
	// credential/configuration baseline for an already evaluated recommendation.
	if len(controls) != len(state.Channels) {
		return nil, nil, nil, command, "", errors.New("下游配置已变化，请重新生成建议")
	}
	byID := make(map[int64]nativedata.ControlChannel, len(controls))
	for _, item := range controls {
		byID[item.ID] = item
	}
	for _, channel := range state.Channels {
		item, ok := byID[channel.ID]
		if !ok || len(channel.NativeConfigurationVersion) != 64 || item.ConfigurationVersion != channel.NativeConfigurationVersion || item.Status != channel.Status || (item.Priority == nil && channel.Priority != 0) || (item.Priority != nil && *item.Priority != int64(channel.Priority)) || (item.Weight == nil && channel.Weight != 0) || (item.Weight != nil && *item.Weight != uint64(channel.Weight)) {
			return nil, nil, nil, command, "", errors.New("下游配置已变化，请重新生成建议")
		}
	}
	routing := []storage.RecommendationAction{}
	ratios := map[string]float64{}
	for _, action := range selection.actions {
		if action.ActionType != "set_group_ratio" {
			routing = append(routing, action)
			continue
		}
		var target struct {
			Ratio float64 `json:"ratio"`
		}
		if json.Unmarshal([]byte(action.AfterJSON), &target) != nil || target.Ratio <= 0 || target.Ratio > 1000000 || math.IsNaN(target.Ratio) || math.IsInf(target.Ratio, 0) {
			return nil, nil, nil, command, "", errors.New("分组倍率动作参数无效")
		}
		if old, exists := ratios[action.ScopeID]; exists && old != target.Ratio {
			return nil, nil, nil, command, "", errors.New("联动策略的倍率目标冲突")
		}
		ratios[action.ScopeID] = target.Ratio
	}
	if len(routing) > 0 {
		command, err = nativeRoutingCommand(routing, controls, commandID)
	} else {
		command = nativedata.ControlCommand{CommandID: commandID, Channels: []nativedata.ControlPatch{}}
	}
	if err != nil {
		return nil, nil, nil, command, "", err
	}
	if len(ratios) > 0 {
		pricing, ok := s.control.(nativeStrategyPricingControl)
		if !ok || !pricing.StrategyPricingControlsReady() {
			return nil, nil, nil, command, "", downstream.ErrNativeWriteNotReady
		}
		current, readErr := pricing.ReadNativeGroupRatioControls(ctx)
		if readErr != nil {
			return nil, nil, nil, command, "", readErr
		}
		if current == nil || !nativeRatioMapsEqual(state.GroupRatios, current.GroupRatios) || len(current.Version) != 64 {
			return nil, nil, nil, command, "", errors.New("分组倍率已变化，请重新生成建议")
		}
		for group := range ratios {
			ratio, exists := current.GroupRatios[group]
			if !exists {
				return nil, nil, nil, command, "", fmt.Errorf("策略分组 %q 未配置收费倍率，请核对分组名称（区分大小写）并重新评估", group)
			}
			if ratio <= 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
				return nil, nil, nil, command, "", fmt.Errorf("策略分组 %q 为零倍率或无效倍率，不能通过旧计划改价，请重新评估", group)
			}
		}
		command.GroupRatios = &nativedata.GroupRatioPatch{ExpectedVersion: current.Version, Values: ratios}
	}
	if len(command.Channels) == 0 && command.GroupRatios == nil {
		return nil, nil, nil, command, "", errors.New("没有可执行的策略动作")
	}
	return plan, actions, selection.actions, command, state.Hash, err
}

func nativeRatioMapsEqual(left, right map[string]float64) bool {
	if len(left) != len(right) {
		return false
	}
	for group, ratio := range left {
		if other, exists := right[group]; !exists || other != ratio {
			return false
		}
	}
	return true
}

// Decode integer targets directly rather than using the legacy float-to-int
// conversion. Merge identical targets; conflicting overlapping actions fail.
func nativeRoutingCommand(actions []storage.RecommendationAction, controls []nativedata.ControlChannel, commandID string) (nativedata.ControlCommand, error) {
	command := nativedata.ControlCommand{CommandID: commandID}
	current := make(map[int64]nativedata.ControlChannel, len(controls))
	for _, item := range controls {
		current[item.ID] = item
	}
	patches := map[int64]nativedata.ControlPatch{}
	for _, action := range actions {
		var changes []nativedata.ControlPatch
		switch action.ActionType {
		case "set_group_routing":
			var value struct {
				Channels []nativedata.ControlPatch `json:"channels"`
			}
			if json.Unmarshal([]byte(action.AfterJSON), &value) != nil || len(value.Channels) == 0 {
				return command, errors.New("路由动作参数无效")
			}
			changes = value.Channels
		case "set_priority", "set_weight":
			var change nativedata.ControlPatch
			id, err := strconv.ParseInt(action.ScopeID, 10, 64)
			if err != nil || json.Unmarshal([]byte(action.AfterJSON), &change) != nil {
				return command, errors.New("渠道动作参数无效")
			}
			change.ID = id
			if (action.ActionType == "set_priority" && (change.Priority == nil || change.Weight != nil)) || (action.ActionType == "set_weight" && (change.Weight == nil || change.Priority != nil)) {
				return command, errors.New("渠道动作字段无效")
			}
			changes = []nativedata.ControlPatch{change}
		default:
			return command, errors.New("该策略组包含暂未接通的动作；目前支持 Priority、Weight 和分组路由，请选择完整路由策略组")
		}
		for _, change := range changes {
			channel, ok := current[change.ID]
			if !ok || change.ID <= 0 || channel.Status != 1 || len(channel.Version) != 64 || (change.Priority == nil && change.Weight == nil) || (change.Priority != nil && (*change.Priority < -1000000 || *change.Priority > 1000000)) || (change.Weight != nil && *change.Weight > 1000000) {
				return command, errors.New("策略渠道已停用、参数无效或控制状态不可用")
			}
			patch := patches[change.ID]
			patch.ID, patch.ExpectedVersion = change.ID, channel.Version
			if change.Priority != nil {
				if patch.Priority != nil && *patch.Priority != *change.Priority {
					return command, errors.New("联动策略的 Priority 目标冲突")
				}
				patch.Priority = change.Priority
			}
			if change.Weight != nil {
				if patch.Weight != nil && *patch.Weight != *change.Weight {
					return command, errors.New("联动策略的 Weight 目标冲突")
				}
				patch.Weight = change.Weight
			}
			patches[change.ID] = patch
		}
	}
	if len(patches) == 0 || len(patches) > 100 {
		return command, errors.New("一次策略命令最多调整 100 个渠道")
	}
	ids := make([]int64, 0, len(patches))
	for id := range patches {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		command.Channels = append(command.Channels, patches[id])
	}
	return command, nil
}

func (s *Service) ExecuteNative(ctx context.Context, planID, actionID uint, actor string, body []byte, recovery bool) (*ExecutionDetail, error) {
	if !nativeStrategyActor(actor) {
		return nil, downstream.ErrNativeWriteNotReady
	}
	return s.executeNative(ctx, planID, actionID, actor, body, recovery, false)
}

func (s *Service) ExecuteNativeOverride(ctx context.Context, planID, actionID uint, actor string, body []byte, recovery bool) (*ExecutionDetail, error) {
	if !nativeStrategyActor(actor) || actionID == 0 {
		return nil, downstream.ErrNativeWriteNotReady
	}
	return s.executeNative(ctx, planID, actionID, actor, body, recovery, false, true)
}

func (s *Service) executeNative(ctx context.Context, planID, actionID uint, actor string, body []byte, recovery, automatic bool, overrideMode ...bool) (*ExecutionDetail, error) {
	s.executeMu.Lock()
	defer s.executeMu.Unlock()
	control, ok := s.control.(nativeStrategyControl)
	if !ok || !control.NativeDataEnabled() || !control.ChannelControlsReady() || (!nativeStrategyActor(actor) && !(automatic && (nativeAutomaticActor(actor) || nativeAutomaticPricingActor(actor)))) {
		return nil, downstream.ErrNativeWriteNotReady
	}
	if automatic && nativeAutomaticPricingActor(actor) && !nativedata.IsPricingAutomation(ctx) {
		return nil, downstream.ErrNativeWriteNotReady
	}
	override := len(overrideMode) == 1 && overrideMode[0]
	hostBody := body
	confirmationReason := ""
	if override {
		var fields map[string]json.RawMessage
		var envelope nativedata.StrategyOverrideCommand
		if automatic || actionID == 0 || json.Unmarshal(body, &fields) != nil || len(fields) != 2 || fields["command"] == nil || fields["reason"] == nil || json.Unmarshal(body, &envelope) != nil || envelope.Reason == "" || len(envelope.Reason) > 2000 || strings.TrimSpace(envelope.Reason) != envelope.Reason {
			return nil, errors.New("请填写不超过 2000 字节的人工确认理由")
		}
		hostBody, confirmationReason = envelope.Command, envelope.Reason
	}
	var command nativedata.ControlCommand
	if len(body) == 0 || len(body) > 65536 || json.Unmarshal(hostBody, &command) != nil || !strings.HasPrefix(command.CommandID, "strategy-") {
		return nil, errors.New("策略命令无效")
	}
	if automatic && ((command.GroupRatios != nil && !nativeAutomaticPricingActor(actor)) || (command.GroupRatios == nil && nativeAutomaticPricingActor(actor))) {
		return nil, errors.New("自动路由授权不包含调价")
	}
	id, err := uuid.Parse(strings.TrimPrefix(command.CommandID, "strategy-"))
	if err != nil || command.CommandID != "strategy-"+id.String() {
		return nil, errors.New("策略命令 ID 无效")
	}
	record, err := s.repo.NativeStrategyCommand(ctx, planID, actor, command.CommandID)
	if err != nil {
		return nil, err
	}
	if record != nil {
		if record.Journal.Body != string(body) || record.Journal.ActionID != actionID {
			return nil, errors.New("原命令内容或策略组不能改变")
		}
		if record.Status != 202 {
			return s.nativeExecutionDetail(ctx, record.Journal.RunID)
		}
		if !recovery {
			return nil, errors.New("已有待确认命令，请恢复执行记录")
		}
		if !record.ExpiresAt.After(time.Now()) {
			return nil, errors.New("命令已超出回执保留期，需要人工核对执行记录")
		}
	} else {
		if recovery {
			return nil, errors.New("找不到待恢复的策略命令")
		}
		if automatic && nativeAutomaticPricingActor(actor) {
			view, err := s.NativePricingAutomation(ctx)
			if err != nil {
				return nil, err
			}
			if !view.Enabled || view.Actor != actor {
				return nil, errors.New("自动调价授权已失效")
			}
		}
		plan, original, selected, expected, initialHash, err := s.nativeExecutionProposal(ctx, control, planID, actionID, command.CommandID, nativeExecutionOptions{Automatic: automatic, Override: override})
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(expected)
		if err != nil || string(encoded) != string(hostBody) {
			return nil, errors.New("命令与当前计划不一致，请重新读取后确认")
		}
		state, err := s.control.ReadControlState(ctx)
		if err != nil || state.Hash != initialHash {
			return nil, errors.New("下游配置已变化，请重新读取后确认")
		}
		expectedFinalHash := downstream.NativeRoutingStateHash(state, command.Channels, command.GroupRatios)
		record, err = s.repo.ReserveNativeStrategy(ctx, *plan, original, selected, actor, command.CommandID, string(body), initialHash, expectedFinalHash, actionID, confirmationReason)
		if err != nil {
			return nil, err
		}
		for _, action := range selected {
			if confirmationReason != "" && action.BlockedReason != "" && action.ConfirmedAt == nil {
				s.publish(ctx, eventbus.Event{Type: "strategy.action.confirmed", Source: "strategy", AggregateType: "strategy_action", AggregateID: fmt.Sprint(action.ID), CorrelationID: fmt.Sprintf("strategy-plan-%d", planID), Severity: eventbus.SeverityWarning, Summary: "策略动作已人工确认", Data: map[string]any{"plan_id": planID, "action_id": action.ID, "actor": actor, "reason": confirmationReason, "blocked_reason": action.BlockedReason}})
			}
		}
		s.publish(ctx, eventbus.Event{Type: "strategy.execution.started", Source: "strategy", AggregateType: "strategy_execution", AggregateID: fmt.Sprint(record.Journal.RunID), Summary: "本地策略执行已开始", Data: map[string]any{"run_id": record.Journal.RunID, "plan_id": planID, "command_id": command.CommandID, "actor": actor}})
	}
	var result *nativedata.ControlResult
	if command.GroupRatios != nil {
		pricing, ok := s.control.(nativeStrategyPricingControl)
		if !ok || !pricing.StrategyPricingControlsReady() {
			return nil, downstream.ErrNativeWriteNotReady
		}
		result, err = pricing.ApplyNativeStrategyPricingControls(ctx, hostBody)
	} else {
		result, err = control.ApplyNativeChannelControls(ctx, hostBody)
	}
	if err != nil || result == nil || result.CommandID != command.CommandID {
		return nil, errors.New("执行结果尚未确认，请恢复执行记录；不会重复提交变更")
	}
	status, planStatus, message, finalHash := "applied", "partially_applied", "", ""
	if !result.Committed {
		status, planStatus, message = "cancelled", "conflicted", "原命令未提交，已取消；请重新评估"
	} else if !result.CacheSynced {
		return nil, errors.New("NewAPI 已提交，缓存尚未确认；请恢复执行记录")
	} else if !result.Verified {
		status, planStatus, message = "verification_failed", "conflicted", "NewAPI 已提交，但当前配置已变化；保留人工修改，请重新评估"
	} else {
		state, readErr := s.control.ReadControlState(ctx)
		if readErr != nil {
			return nil, errors.New("NewAPI 已提交，执行记录读回失败；请恢复执行记录")
		}
		actions, readErr := s.repo.Actions(planID)
		if readErr != nil {
			return nil, readErr
		}
		// A second read guards changes between the host receipt and Ops audit.
		for _, action := range actions {
			if slices.Contains(record.Journal.ActionIDs, action.ID) {
				if verifyAction(action, state) != nil {
					status, planStatus, message = "verification_failed", "conflicted", "读回期间渠道发生变化；保留人工修改，请重新评估"
				}
			}
		}
		for _, patch := range command.Channels {
			if !slices.ContainsFunc(state.Channels, func(channel downstream.RemoteChannel) bool { return channel.ID == patch.ID && channel.Status == 1 }) {
				status, planStatus, message = "verification_failed", "conflicted", "读回期间渠道已停用；保留人工修改，请重新评估"
			}
		}
		if state.Hash != record.Journal.ExpectedFinalHash {
			status, planStatus, message = "verification_failed", "conflicted", "执行期间下游配置发生其他变化；保留人工修改，请重新评估"
		}
		if status == "applied" {
			finalHash = state.Hash
			total, applied, blocked := 0, 0, 0
			for _, action := range normalizeRecommendationActions(actions) {
				if action.ActionType == "notify_only" {
					continue
				}
				total++
				if action.Status == "applied" || slices.Contains(record.Journal.ActionIDs, action.ID) {
					applied++
				} else if action.BlockedReason != "" && action.ConfirmedAt == nil {
					blocked++
				}
			}
			if total == applied {
				planStatus = "applied"
			} else if applied+blocked == total {
				planStatus = "applied_with_blocks"
			}
		}
	}
	if err := s.repo.FinishNativeStrategy(ctx, record, status, finalHash, planStatus, message); err != nil {
		return nil, errors.New("NewAPI 回执已确认，执行记录未保存；请恢复执行记录")
	}
	s.publish(ctx, eventbus.Event{Type: "strategy.execution.completed", Source: "strategy", AggregateType: "strategy_execution", AggregateID: fmt.Sprint(record.Journal.RunID), Summary: "本地策略回执已确认", Data: map[string]any{"run_id": record.Journal.RunID, "plan_id": planID, "command_id": command.CommandID, "status": status, "actor": actor}})
	return s.nativeExecutionDetail(ctx, record.Journal.RunID)
}

func (s *Service) nativeExecutionDetail(ctx context.Context, runID uint) (*ExecutionDetail, error) {
	run, err := s.repo.NativeStrategyRun(ctx, runID)
	if err != nil {
		return nil, err
	}
	steps, err := s.repo.Steps(runID)
	return &ExecutionDetail{StrategyExecutionRun: *run, Steps: steps}, err
}
