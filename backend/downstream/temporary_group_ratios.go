package downstream

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

const (
	TemporaryGroupRatioStatusActive            = "active"
	TemporaryGroupRatioStatusCanceled          = "canceled"
	TemporaryGroupRatioStatusExpired           = "expired"
	TemporaryGroupRatioStatusMarginTriggered   = "margin_triggered"
	TemporaryGroupRatioStatusExternallyChanged = "externally_changed"
)

type TemporaryGroupRatioInput struct {
	Ratio           float64
	MarginThreshold *float64
	ExpiresAt       *time.Time
}

func (s *Service) ListTemporaryGroupRatios() ([]storage.TemporaryGroupRatio, error) {
	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	values, err := s.items.ListTemporaryGroupRatios(item.ID, true)
	if err != nil {
		return nil, err
	}
	if s.native != nil {
		return s.listNativeTemporaryRatios(context.Background(), item.ID, values)
	}
	return values, nil
}

func (s *Service) ApplyTemporaryGroupRatio(ctx context.Context, group string, input TemporaryGroupRatioInput) (*storage.TemporaryGroupRatio, error) {
	if s.native != nil {
		return nil, ErrNativeWriteNotReady
	}
	s.temporaryRatioMu.Lock()
	defer s.temporaryRatioMu.Unlock()

	group = strings.TrimSpace(group)
	if group == "" {
		return nil, errors.New("分组不能为空")
	}
	if !validFinite(input.Ratio) || input.Ratio <= 0 {
		return nil, errors.New("临时倍率必须大于 0")
	}
	if input.MarginThreshold != nil && !validFinite(*input.MarginThreshold) {
		return nil, errors.New("利润率阈值无效")
	}
	if input.ExpiresAt != nil && !input.ExpiresAt.After(time.Now()) {
		return nil, errors.New("取消时间必须晚于当前时间")
	}

	downstreamItem, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	if !downstreamItem.Enabled {
		return nil, errors.New("下游实例已停用")
	}
	state, err := s.ReadControlState(ctx)
	if err != nil {
		return nil, err
	}
	if !controlStateHasGroup(state, group) {
		return nil, errors.New("下游分组不存在")
	}
	currentRatio := controlStateGroupRatio(state, group)

	var previous *storage.TemporaryGroupRatio
	previous, err = s.items.TemporaryGroupRatio(downstreamItem.ID, group)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	originalRatio := currentRatio
	existingActive := err == nil && previous.Status == TemporaryGroupRatioStatusActive && ratiosEqual(currentRatio, previous.TemporaryRatio)
	if err == nil && previous.Status == TemporaryGroupRatioStatusActive {
		if ratiosEqual(currentRatio, previous.TemporaryRatio) {
			originalRatio = previous.OriginalRatio
		} else {
			now := time.Now()
			previous.Status = TemporaryGroupRatioStatusExternallyChanged
			previous.EndReason = "external_change"
			previous.EndedAt = &now
			previous.LastCheckedAt = &now
			if saveErr := s.items.SaveTemporaryGroupRatio(previous); saveErr != nil {
				return nil, saveErr
			}
		}
	}
	if ratiosEqual(currentRatio, input.Ratio) && !existingActive {
		return nil, errors.New("临时倍率与当前倍率相同")
	}

	ratioChanged := !ratiosEqual(currentRatio, input.Ratio)
	if ratioChanged {
		if err := s.UpdateGroupRatio(ctx, group, input.Ratio, state.Hash); err != nil {
			return nil, err
		}
	}
	now := time.Now()
	appliedAt := now
	if existingActive {
		appliedAt = previous.AppliedAt
	}
	override := &storage.TemporaryGroupRatio{
		DownstreamID:    downstreamItem.ID,
		GroupName:       group,
		OriginalRatio:   originalRatio,
		TemporaryRatio:  input.Ratio,
		MarginThreshold: cloneFloat(input.MarginThreshold),
		ExpiresAt:       cloneTime(input.ExpiresAt),
		Status:          TemporaryGroupRatioStatusActive,
		AppliedAt:       appliedAt,
	}
	if err := s.items.SaveTemporaryGroupRatio(override); err != nil {
		if ratioChanged {
			_, _ = s.restoreGroupRatioIfCurrent(ctx, group, input.Ratio, originalRatio)
		}
		return nil, err
	}
	s.publish(ctx, eventbus.Event{
		Type: "downstream.temporary_group_ratio.applied", Source: "downstream", AggregateType: "downstream_group", AggregateID: group,
		Summary: "下游临时分组倍率已应用", Data: map[string]any{
			"group": group, "original_ratio": originalRatio, "temporary_ratio": input.Ratio,
			"margin_threshold": input.MarginThreshold, "expires_at": input.ExpiresAt,
		},
	})
	return override, nil
}

func (s *Service) CancelTemporaryGroupRatio(ctx context.Context, group string) (*storage.TemporaryGroupRatio, error) {
	if s.native != nil {
		return nil, ErrNativeWriteNotReady
	}
	s.temporaryRatioMu.Lock()
	defer s.temporaryRatioMu.Unlock()

	item, err := s.items.Get()
	if err != nil {
		return nil, err
	}
	override, err := s.items.TemporaryGroupRatio(item.ID, strings.TrimSpace(group))
	if err != nil {
		return nil, err
	}
	if override.Status != TemporaryGroupRatioStatusActive {
		return nil, errors.New("该分组没有生效中的临时倍率")
	}
	return s.endTemporaryGroupRatio(ctx, override, TemporaryGroupRatioStatusCanceled, "manual", true)
}

// EvaluateTemporaryGroupRatios detects external edits first, then evaluates the
// optional timer and actual gross margin observed after a complete hourly bucket.
func (s *Service) EvaluateTemporaryGroupRatios(ctx context.Context) error {
	if s.native != nil {
		return s.evaluateNativeTemporaryRatios(ctx)
	}
	s.temporaryRatioMu.Lock()
	defer s.temporaryRatioMu.Unlock()

	item, err := s.items.Get()
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	overrides, err := s.items.ListTemporaryGroupRatios(item.ID, true)
	if err != nil || len(overrides) == 0 {
		return err
	}

	var evaluationErrors []error
	for i := range overrides {
		override := &overrides[i]
		state, readErr := s.readControlState(ctx, false)
		if readErr != nil {
			evaluationErrors = append(evaluationErrors, fmt.Errorf("检查分组 %s: %w", override.GroupName, readErr))
			continue
		}
		now := time.Now()
		currentRatio := controlStateGroupRatio(state, override.GroupName)
		if !ratiosEqual(currentRatio, override.TemporaryRatio) {
			override.LastCheckedAt = &now
			override.Status = TemporaryGroupRatioStatusExternallyChanged
			override.EndReason = "external_change"
			override.EndedAt = &now
			if saveErr := s.items.SaveTemporaryGroupRatio(override); saveErr != nil {
				evaluationErrors = append(evaluationErrors, saveErr)
				continue
			}
			s.publish(ctx, temporaryGroupRatioEndedEvent(override, currentRatio))
			continue
		}

		status, reason := "", ""
		if override.ExpiresAt != nil && !now.Before(*override.ExpiresAt) {
			status, reason = TemporaryGroupRatioStatusExpired, "timer"
		}
		if override.MarginThreshold != nil {
			marginRate, marginErr := s.temporaryGroupMarginRate(item.ID, override.GroupName, override.AppliedAt, now)
			if marginErr != nil {
				evaluationErrors = append(evaluationErrors, fmt.Errorf("计算分组 %s 利润率: %w", override.GroupName, marginErr))
			} else if marginRate != nil {
				override.LastMarginRate = marginRate
				if *marginRate < *override.MarginThreshold {
					status, reason = TemporaryGroupRatioStatusMarginTriggered, "margin_below_threshold"
				}
			}
		}
		override.LastCheckedAt = &now
		if status == "" {
			if saveErr := s.items.SaveTemporaryGroupRatio(override); saveErr != nil {
				evaluationErrors = append(evaluationErrors, saveErr)
			}
			continue
		}
		ended, endErr := s.endTemporaryGroupRatioWithState(ctx, override, state, status, reason, true)
		if endErr != nil {
			evaluationErrors = append(evaluationErrors, fmt.Errorf("取消分组 %s 临时倍率: %w", override.GroupName, endErr))
			continue
		}
		_ = ended
	}
	return errors.Join(evaluationErrors...)
}

func (s *Service) endTemporaryGroupRatio(ctx context.Context, override *storage.TemporaryGroupRatio, status, reason string, restore bool) (*storage.TemporaryGroupRatio, error) {
	state, err := s.readControlState(ctx, false)
	if err != nil {
		return nil, err
	}
	return s.endTemporaryGroupRatioWithState(ctx, override, state, status, reason, restore)
}

func (s *Service) endTemporaryGroupRatioWithState(ctx context.Context, override *storage.TemporaryGroupRatio, state *ControlState, status, reason string, restore bool) (*storage.TemporaryGroupRatio, error) {
	now := time.Now()
	currentRatio := controlStateGroupRatio(state, override.GroupName)
	if !ratiosEqual(currentRatio, override.TemporaryRatio) {
		status = TemporaryGroupRatioStatusExternallyChanged
		reason = "external_change"
		restore = false
	}
	if restore {
		if err := s.updateGroupRatio(ctx, override.GroupName, override.OriginalRatio, state.Hash, false); err != nil {
			return nil, err
		}
		currentRatio = override.OriginalRatio
	}
	override.Status = status
	override.EndReason = reason
	override.EndedAt = &now
	override.LastCheckedAt = &now
	if err := s.items.SaveTemporaryGroupRatio(override); err != nil {
		return nil, err
	}
	s.publish(ctx, temporaryGroupRatioEndedEvent(override, currentRatio))
	return override, nil
}

func (s *Service) restoreGroupRatioIfCurrent(ctx context.Context, group string, current, restore float64) (bool, error) {
	state, err := s.readControlState(ctx, false)
	if err != nil {
		return false, err
	}
	if !ratiosEqual(controlStateGroupRatio(state, group), current) {
		return false, nil
	}
	if err := s.updateGroupRatio(ctx, group, restore, state.Hash, false); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Service) temporaryGroupMarginRate(downstreamID uint, group string, appliedAt, now time.Time) (*float64, error) {
	if s.margins == nil {
		return nil, nil
	}
	start := appliedAt.Truncate(time.Hour)
	if appliedAt.After(start) {
		start = start.Add(time.Hour)
	}
	if !start.Before(now) {
		return nil, nil
	}
	// Exclude the currently open hourly bucket so an incomplete sample cannot
	// trigger an early cancellation.
	end := now.Truncate(time.Hour)
	if !start.Before(end) {
		return nil, nil
	}
	facts, err := s.margins.ListFacts(downstreamID, start, end)
	if err != nil {
		return nil, err
	}
	groupFacts := make([]storage.MarginFact, 0)
	for _, fact := range facts {
		if strings.TrimSpace(fact.DownstreamGroup) == group {
			groupFacts = append(groupFacts, fact)
		}
	}
	return storage.AggregateMargins(groupFacts).GrossMarginRate, nil
}

func temporaryGroupRatioEndedEvent(override *storage.TemporaryGroupRatio, currentRatio float64) eventbus.Event {
	return eventbus.Event{
		Type: "downstream.temporary_group_ratio.ended", Source: "downstream", AggregateType: "downstream_group", AggregateID: override.GroupName,
		Summary: "下游临时分组倍率已结束", Data: map[string]any{
			"group": override.GroupName, "temporary_ratio": override.TemporaryRatio, "current_ratio": currentRatio,
			"status": override.Status, "reason": override.EndReason, "last_margin_rate": override.LastMarginRate,
		},
	}
}

func controlStateHasGroup(state *ControlState, group string) bool {
	_, exists := state.GroupRatios[group]
	return exists
}

func controlStateGroupRatio(state *ControlState, group string) float64 {
	return state.GroupRatios[group]
}

func ratiosEqual(left, right float64) bool {
	return math.Abs(left-right) <= 1e-9*math.Max(1, math.Max(math.Abs(left), math.Abs(right)))
}

func validFinite(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }

func cloneFloat(value *float64) *float64 {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

func cloneTime(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
