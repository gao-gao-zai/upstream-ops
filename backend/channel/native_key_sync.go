package channel

import (
	"context"
	"errors"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

type NativeKeySyncReport struct {
	Accounts int
	Observed int
	Failures int
}

// NativeBoundKeyTarget permits a separate relay origin only for an explicitly
// bound account/key. Fingerprints still have to match the gateway's actual key.
type NativeBoundKeyTarget struct {
	AccountID    uint
	KeyID        int64
	Fingerprints map[string]bool
}

// SyncNativeKeyInventory reads accounts at their management or declared relay
// endpoints, or through explicit account/key bindings. Provider calls use the stored
// account management origin. Credentials remain transient; only matching
// fingerprints and metadata are persisted. Gateway keys are never changed.
func (s *Service) SyncNativeKeyInventory(ctx context.Context, targets map[string]map[string]bool, bound ...NativeBoundKeyTarget) (NativeKeySyncReport, error) {
	var report NativeKeySyncReport
	if s.NativeKeys == nil || len(targets) == 0 && len(bound) == 0 {
		return report, nil
	}
	accounts, err := s.Channels.List()
	if err != nil {
		return report, errors.New("native upstream accounts unavailable")
	}
	material := s.Cipher.NativeFingerprintKey()
	for i := range accounts {
		account := &accounts[i]
		wanted := map[string]bool{}
		for _, endpoint := range storage.NativeRelayEndpoints(account) {
			maps.Copy(wanted, targets[endpoint])
		}
		boundKeys := map[int64]map[string]bool{}
		for _, target := range bound {
			if target.AccountID != account.ID || target.KeyID <= 0 {
				continue
			}
			if boundKeys[target.KeyID] == nil {
				boundKeys[target.KeyID] = map[string]bool{}
			}
			for fingerprint, active := range target.Fingerprints {
				if active {
					boundKeys[target.KeyID][fingerprint] = true
				}
			}
		}
		if len(wanted) == 0 && len(boundKeys) == 0 || !account.MonitorEnabled || (account.Type != storage.ChannelTypeNewAPI && account.Type != storage.ChannelTypeSub2API) {
			continue
		}
		if ctx.Err() != nil {
			return report, ctx.Err()
		}
		if report.Accounts >= 100 {
			return report, errors.New("native upstream account limit exceeded")
		}
		report.Accounts++
		accountCtx, cancel := context.WithTimeout(ctx, time.Minute)
		if err := s.syncNativeAccountKeys(accountCtx, account, wanted, boundKeys, material, &report); err != nil {
			report.Failures++
		}
		cancel()
	}
	return report, ctx.Err()
}

func (s *Service) syncNativeAccountKeys(ctx context.Context, account *storage.Channel, endpointKeys map[string]bool, boundKeys map[int64]map[string]bool, material [32]byte, report *NativeKeySyncReport) error {
	// Use the selected account snapshot throughout the network operation.
	// Re-fetching inside prepareConnectorCall could change the destination
	// between selection and login.
	c := account
	resolved, err := s.Resolve(ctx, c)
	if err != nil {
		return err
	}
	conn, err := connector.For(resolved.Type)
	if err != nil {
		return err
	}
	s.applyHTTPConfig(conn)
	applyProxy(conn, resolved)
	session, err := s.EnsureSession(ctx, c, resolved, conn)
	if err != nil {
		return err
	}
	seen := map[int64]bool{}
	demandKeys := s.demandKeyIDs(ctx, c)
	for page := 1; page <= 5; page++ {
		result, err := conn.ListAPIKeys(ctx, resolved, session, connector.APIKeyQuery{Page: page, PageSize: 100})
		if err != nil {
			return err
		}
		if result == nil || len(result.Items) > 100 {
			return errors.New("invalid upstream key page")
		}
		for i := range result.Items {
			metadata := &result.Items[i]
			if metadata.ID <= 0 || seen[metadata.ID] {
				continue
			}
			seen[metadata.ID] = true
			if demandKeys[metadata.ID] {
				s.cacheDemandMetadata(c, metadata.ID, *metadata)
			}
			wanted := endpointKeys
			if len(boundKeys[metadata.ID]) > 0 {
				wanted = make(map[string]bool, len(endpointKeys)+len(boundKeys[metadata.ID]))
				maps.Copy(wanted, endpointKeys)
				maps.Copy(wanted, boundKeys[metadata.ID])
			}
			if len(wanted) == 0 {
				continue
			}
			group := metadata.GroupName
			if group == "" {
				group = metadata.Group
			}
			if group == "" || metadata.GroupRatio <= 0 || math.IsNaN(metadata.GroupRatio) || math.IsInf(metadata.GroupRatio, 0) || (metadata.Status != "active" && metadata.Status != "enabled" && metadata.Status != "1") || (metadata.ExpiredTime > 0 && metadata.ExpiredTime <= time.Now().Unix()) || (metadata.ExpiresAt != nil && !metadata.ExpiresAt.After(time.Now())) {
				// Preserve diagnostic metadata while revoking eligibility. No key
				// reveal is needed for an unusable upstream credential.
				key := metadata.Key
				if c.Type == storage.ChannelTypeNewAPI && nativedata.FullRelayKey(key) && !wanted[nativedata.Fingerprint(material, key)] {
					alternate := "sk-" + key
					if stripped, ok := strings.CutPrefix(key, "sk-"); ok {
						alternate = stripped
					}
					if wanted[nativedata.Fingerprint(material, alternate)] {
						key = alternate
					}
				}
				observation := s.nativeMetadataObservation(c, metadata, key)
				if err := s.InvalidateAPIKey(c.ID, metadata.ID); err != nil {
					report.Failures++
				}
				if wanted[observation.Fingerprint] {
					s.storeNativeMetadata(apiKeyCacheID{ChannelID: c.ID, KeyID: metadata.ID}, observation)
				}
				continue
			}
			key := metadata.Key
			if !nativedata.FullRelayKey(key) {
				// NewAPI lists can mask keys; Sub2API normally returns complete
				// keys. Use the existing provider connector, never guess identity.
				key, err = conn.RevealAPIKey(ctx, resolved, session, metadata.ID)
				if err != nil {
					report.Failures++
					continue
				}
			}
			if !nativedata.FullRelayKey(key) {
				continue
			}
			// NewAPI's token-key endpoint may omit the optional sk- prefix.
			// Persist the exact representation actually used by the gateway;
			// Sub2API keys are compared verbatim.
			if c.Type == storage.ChannelTypeNewAPI && !wanted[nativedata.Fingerprint(material, key)] {
				alternate := "sk-" + key
				if stripped, ok := strings.CutPrefix(key, "sk-"); ok {
					alternate = stripped
				}
				if wanted[nativedata.Fingerprint(material, alternate)] {
					key = alternate
				}
			}
			if !wanted[nativedata.Fingerprint(material, key)] {
				continue
			}
			if s.observeNativeKey(ctx, c, metadata, key, "native_sync") {
				report.Observed++
			} else {
				report.Failures++
			}
		}
		pageSize := result.PageSize
		if pageSize <= 0 || pageSize > 100 {
			pageSize = 100
		}
		complete := len(result.Items) == 0
		if result.Total > 0 {
			complete = complete || int64(page*pageSize) >= result.Total
		} else if result.Pages > 0 {
			complete = complete || page >= result.Pages
		}
		if complete {
			for id := range demandKeys {
				if !seen[id] {
					s.cacheDemandMetadata(c, id, connector.APIKey{})
				}
			}
			// A completed list is also evidence of deletion. Partial/failed
			// lists must never revoke keys that may be on an unfetched page.
			inventory, err := s.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
			if err != nil {
				return err
			}
			for _, item := range inventory {
				if item.ChannelID == c.ID && !seen[item.KeyID] {
					if err := s.InvalidateAPIKey(c.ID, item.KeyID); err != nil {
						return err
					}
				}
			}
			for _, item := range s.NativeKeyDiagnostics() {
				if item.ChannelID == c.ID && !seen[item.KeyID] {
					if err := s.InvalidateAPIKey(c.ID, item.KeyID); err != nil {
						return err
					}
				}
			}
			return nil
		}
	}
	return errors.New("native upstream key page limit exceeded")
}
