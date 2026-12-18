package downstream

import (
	"context"
	"encoding/hex"
	"slices"

	"github.com/bejix/upstream-ops/backend/nativedata"
)

func nativeConfigurationVersionValid(version string) bool {
	decoded, err := hex.DecodeString(version)
	return err == nil && len(decoded) == 32 && hex.EncodeToString(decoded) == version
}

// Compute the exact routing and optional pricing changes in one native command.
// Persist this expectation before applying; a subsequent global configuration
// change must not become the baseline for remaining actions in an older plan.
func NativeRoutingStateHash(state *ControlState, patches []nativedata.ControlPatch, pricing ...*nativedata.GroupRatioPatch) string {
	channels := slices.Clone(state.Channels)
	for i := range channels {
		for _, patch := range patches {
			if channels[i].ID != patch.ID {
				continue
			}
			if patch.Priority != nil {
				channels[i].Priority = int(*patch.Priority)
			}
			if patch.Weight != nil {
				channels[i].Weight = int(*patch.Weight)
			}
		}
	}
	ratios := make(map[string]float64, len(state.GroupRatios))
	for group, ratio := range state.GroupRatios {
		ratios[group] = ratio
	}
	if len(pricing) == 1 && pricing[0] != nil {
		for group, ratio := range pricing[0].Values {
			ratios[group] = ratio
		}
	}
	return controlStateHash(channels, ratios)
}

func (s *Service) NativeAutomationStatus(ctx context.Context) (*nativedata.AutomationStatus, error) {
	control, ok := s.native.(nativedata.AutomationController)
	if !s.ChannelControlsReady() || !s.nativeAutomation || !ok {
		return nil, ErrNativeWriteNotReady
	}
	return control.AutomationStatus(ctx)
}
func (s *Service) ConfigureNativeAutomation(ctx context.Context, body []byte) (*nativedata.AutomationStatus, error) {
	control, ok := s.native.(nativedata.AutomationController)
	if !s.ChannelControlsReady() || !s.nativeAutomation || !ok {
		return nil, ErrNativeWriteNotReady
	}
	return control.ConfigureAutomation(ctx, body)
}

func (s *Service) ChannelControlsReady() bool {
	_, ok := s.native.(nativedata.ChannelController)
	return s.nativeControls && ok
}

func (s *Service) GroupRatioControlsReady() bool {
	_, ok := s.native.(nativedata.GroupRatioController)
	return s.nativePricing && ok
}
func (s *Service) ReadNativeGroupRatioControls(ctx context.Context) (*nativedata.GroupRatioState, error) {
	if !s.GroupRatioControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.GroupRatioController).GroupRatioControls(ctx)
}
func (s *Service) ApplyNativeGroupRatioControls(ctx context.Context, body []byte) (*nativedata.GroupRatioResult, error) {
	if !s.GroupRatioControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.GroupRatioController).ApplyGroupRatioControls(ctx, body)
}
func (s *Service) ReadNativeChannelControls(ctx context.Context) ([]nativedata.ControlChannel, error) {
	if !s.ChannelControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.ChannelController).ChannelControls(ctx)
}
func (s *Service) ApplyNativeChannelControls(ctx context.Context, body []byte) (*nativedata.ControlResult, error) {
	if !s.ChannelControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.ChannelController).ApplyChannelControls(ctx, body)
}

func (s *Service) StrategyPricingControlsReady() bool {
	_, ok := s.native.(nativedata.StrategyPricingController)
	return s.ChannelControlsReady() && s.GroupRatioControlsReady() && s.nativeStrategyPricing && ok
}
func (s *Service) ApplyNativeStrategyPricingControls(ctx context.Context, body []byte) (*nativedata.ControlResult, error) {
	if !s.StrategyPricingControlsReady() {
		return nil, ErrNativeWriteNotReady
	}
	if _, err := s.nativeItem(true); err != nil {
		return nil, err
	}
	return s.native.(nativedata.StrategyPricingController).ApplyStrategyPricingControls(ctx, body)
}

func (s *Service) NativePricingAutomationStatus(ctx context.Context) (*nativedata.AutomationStatus, error) {
	control, ok := s.native.(nativedata.PricingAutomationController)
	if !s.StrategyPricingControlsReady() || !s.nativePricingAutomation || !ok {
		return nil, ErrNativeWriteNotReady
	}
	return control.PricingAutomationStatus(ctx)
}
func (s *Service) ConfigureNativePricingAutomation(ctx context.Context, body []byte) (*nativedata.AutomationStatus, error) {
	control, ok := s.native.(nativedata.PricingAutomationController)
	if !s.StrategyPricingControlsReady() || !s.nativePricingAutomation || !ok {
		return nil, ErrNativeWriteNotReady
	}
	return control.ConfigurePricingAutomation(ctx, body)
}
