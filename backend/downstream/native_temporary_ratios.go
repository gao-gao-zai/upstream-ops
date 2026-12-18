package downstream

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) TemporaryRatioControlsReady() bool {
	_, ok := s.native.(nativedata.TemporaryRatioController)
	return s.nativeTemporaryPricing && ok
}
func (s *Service) ApplyNativeTemporaryRatio(ctx context.Context, body []byte) (*nativedata.TemporaryRatioResult, error) {
	if !s.TemporaryRatioControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.TemporaryRatioController).ApplyTemporaryRatio(ctx, body)
}
func (s *Service) listNativeTemporaryRatios(ctx context.Context, itemID uint, legacy []storage.TemporaryGroupRatio) ([]storage.TemporaryGroupRatio, error) {
	if !s.TemporaryRatioControlsReady() {
		return legacy, nil
	}
	leases, err := s.native.(nativedata.TemporaryRatioController).TemporaryRatios(ctx)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	items := make([]storage.TemporaryGroupRatio, 0, len(leases)+len(legacy))
	for _, lease := range leases {
		seen[lease.GroupName] = true
		if lease.Status != TemporaryGroupRatioStatusActive {
			continue
		}
		value := projectNativeTemporaryRatio(lease)
		value.DownstreamID, value.NativeLeaseID, value.NativeAuthorizedUntil = itemID, lease.LeaseID, &lease.AuthorizedUntil
		items = append(items, value)
	}
	for _, value := range legacy {
		if !seen[value.GroupName] {
			items = append(items, value)
		}
	}
	return items, nil
}
func (s *Service) evaluateNativeTemporaryRatios(ctx context.Context) error {
	if !s.TemporaryRatioControlsReady() {
		return nil
	}
	item, err := s.nativeItem(true)
	if err != nil {
		return err
	}
	control := s.native.(nativedata.TemporaryRatioController)
	leases, err := control.TemporaryRatios(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, lease := range leases {
		if lease.Status != TemporaryGroupRatioStatusActive {
			continue
		}
		var margin *float64
		if lease.MarginThreshold != nil {
			margin, err = s.temporaryGroupMarginRate(item.ID, lease.GroupName, lease.AppliedAt, time.Now())
			// A failed margin calculation must not delay a timer restoration.
			if err != nil {
				failures = append(failures, fmt.Errorf("分组 %s 毛利计算: %w", lease.GroupName, err))
				margin = nil
			}
		}
		result, err := control.EvaluateTemporaryRatio(ctx, lease.GroupName, lease.LeaseID, margin)
		if err != nil {
			failures = append(failures, fmt.Errorf("分组 %s 恢复: %w", lease.GroupName, err))
			continue
		}
		if result.Committed && result.Result.Lease != nil {
			ended := projectNativeTemporaryRatio(*result.Result.Lease)
			ended.DownstreamID = item.ID
			s.publish(ctx, eventbus.Event{Type: "downstream.temporary_group_ratio.ended", Source: "downstream", AggregateType: "downstream_group", AggregateID: ended.GroupName, Summary: "下游临时分组倍率已结束", Data: map[string]any{"group": ended.GroupName, "status": ended.Status, "reason": ended.EndReason, "cache_synced": result.CacheSynced}})
		}
	}
	return errors.Join(failures...)
}

func projectNativeTemporaryRatio(lease nativedata.TemporaryRatioLease) storage.TemporaryGroupRatio {
	return storage.TemporaryGroupRatio{GroupName: lease.GroupName, OriginalRatio: lease.OriginalRatio, TemporaryRatio: lease.TemporaryRatio, MarginThreshold: lease.MarginThreshold, ExpiresAt: lease.ExpiresAt, Status: lease.Status, EndReason: lease.EndReason, AppliedAt: lease.AppliedAt, LastCheckedAt: lease.LastCheckedAt, LastMarginRate: lease.LastMarginRate, EndedAt: lease.EndedAt}
}
