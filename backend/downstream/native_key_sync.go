package downstream

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/nativedata"
)

// The job owns provider I/O. Ordinary page reads and reconciliation remain
// local, so viewing a channel never launches key reveals or upstream logins.
func (s *Service) StartNativeKeyInventory(ctx context.Context, upstream *channel.Service, log *slog.Logger) func() {
	_, supported := s.native.(nativedata.KeyMatcher)
	if !supported || s.nativeKeys == nil || upstream.NativeKeys == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			if ctx.Err() != nil {
				return
			}
			runCtx, stop := context.WithTimeout(ctx, 5*time.Minute)
			report, err := s.RefreshNativeKeyInventory(runCtx, upstream)
			stop()
			if err != nil || report.Failures > 0 {
				// Provider errors can contain credentials. Only log safe counts.
				log.Warn("native key inventory sync incomplete", "accounts", report.Accounts, "observed", report.Observed, "failures", report.Failures)
			} else {
				log.Info("native key inventory synced", "accounts", report.Accounts, "observed", report.Observed)
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
		}
	}
}

func (s *Service) RefreshNativeKeyInventory(ctx context.Context, upstream *channel.Service) (channel.NativeKeySyncReport, error) {
	var report channel.NativeKeySyncReport
	matcher, ok := s.native.(nativedata.KeyMatcher)
	if !ok || s.nativeKeys == nil || upstream.NativeKeys == nil {
		return report, nil
	}
	state, err := s.nativeState(ctx, true)
	if err != nil {
		return report, err
	}
	material := s.cipher.NativeFingerprintKey()
	targets := map[string]map[string]bool{}
	bindings := map[int64]RemoteChannel{}
	for _, c := range state.Channels {
		if c.Binding != nil && !c.NativeBinding && c.Binding.UpstreamChannelID > 0 && c.Binding.UpstreamKeyID > 0 {
			bindings[c.ID] = c
		}
	}
	var boundTargets []channel.NativeBoundKeyTarget
	for start := 0; start < len(state.Channels); start += 100 {
		batch := state.Channels[start:min(start+100, len(state.Channels))]
		ids := make([]int64, 0, len(batch))
		for _, c := range batch {
			ids = append(ids, c.ID)
		}
		if len(ids) == 0 {
			continue
		}
		page, err := matcher.MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: ids, Epoch: nativedata.FingerprintEpoch(material), Material: nativedata.MatchMaterial(material)})
		if err != nil {
			return report, err
		}
		if page == nil {
			return report, errors.New("native key discovery unavailable")
		}
		for _, c := range page.Channels {
			endpoint := nativedata.RelayEndpoint(c.Endpoint)
			if endpoint == "" || c.Reason != "" {
				continue
			}
			if targets[endpoint] == nil {
				targets[endpoint] = map[string]bool{}
			}
			for _, key := range c.Keys {
				if key.Active && len(key.Fingerprint) == 64 {
					targets[endpoint][key.Fingerprint] = true
					if bound, ok := bindings[c.ChannelID]; ok {
						boundTargets = append(boundTargets, channel.NativeBoundKeyTarget{AccountID: bound.Binding.UpstreamChannelID, KeyID: bound.Binding.UpstreamKeyID, Fingerprints: map[string]bool{key.Fingerprint: true}})
					}
				}
			}
		}
	}
	report, err = upstream.SyncNativeKeyInventory(ctx, targets, boundTargets...)
	if err != nil {
		return report, err
	}
	return report, s.reconcileNativeKeys(ctx, state.Channels)
}
