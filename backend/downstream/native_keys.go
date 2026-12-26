package downstream

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

func (s *Service) SetNativeKeyRepository(keys *storage.NativeKeys) {
	s.nativeKeys = keys
}

type nativeKeyMetadataReader interface {
	NativeAPIKeyMetadata(*storage.Channel, int64) *connector.APIKey
	NativeKeyDiagnostics() []channel.NativeKeyDiagnostic
}

type NativeKeyDiagnostic struct {
	UpstreamChannelID   uint   `json:"upstream_channel_id"`
	UpstreamChannelName string `json:"upstream_channel_name"`
	UpstreamKeyName     string `json:"upstream_key_name"`
	UpstreamKeyStatus   string `json:"upstream_key_status"`
	GroupName           string `json:"group_name,omitempty"`
	GroupDescription    string `json:"group_description,omitempty"`
}

// SetNativeKeyMetadataReader connects local display observations only.
func (s *Service) SetNativeKeyMetadataReader(reader nativeKeyMetadataReader) {
	s.nativeKeyMetadata = reader
}

// Reconciliation is observational. It neither reveals provider credentials nor
// writes gateway keys or the legacy binding used by historical margin jobs.
func (s *Service) reconcileNativeKeys(ctx context.Context, channels []RemoteChannel) error {
	return s.resolveNativeKeys(ctx, channels, true)
}

func (s *Service) resolveNativeKeys(ctx context.Context, channels []RemoteChannel, persist bool) error {
	matcher, ok := s.native.(nativedata.KeyMatcher)
	if !ok || s.nativeKeys == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if !s.nativeMatchMu.TryLock() {
		return errors.New("native key comparison busy")
	}
	defer s.nativeMatchMu.Unlock()
	return s.resolveNativeKeysLocked(ctx, channels, matcher, persist)
}

func (s *Service) reconcileNativeKeysLocked(ctx context.Context, channels []RemoteChannel, matcher nativedata.KeyMatcher) error {
	return s.resolveNativeKeysLocked(ctx, channels, matcher, true)
}

func (s *Service) resolveNativeKeysLocked(ctx context.Context, channels []RemoteChannel, matcher nativedata.KeyMatcher, persist bool) error {
	material := s.cipher.NativeFingerprintKey()
	epoch := nativedata.FingerprintEpoch(material)
	candidates, byID, accounts, err := s.nativeKeyCandidates(ctx, epoch)
	if err != nil {
		return err
	}
	inventory := nativeKeyInventoryView{byID: byID, accounts: accounts}
	diagnostics := map[string][]channel.NativeKeyDiagnostic{}
	if s.nativeKeyMetadata != nil {
		for _, item := range s.nativeKeyMetadata.NativeKeyDiagnostics() {
			diagnostics[item.Fingerprint] = append(diagnostics[item.Fingerprint], item)
		}
	}
	for start := 0; start < len(channels); start += 100 {
		batch := channels[start:min(start+100, len(channels))]
		ids := make([]int64, 0, len(batch))
		for i := range batch {
			ids = append(ids, batch[i].ID)
		}
		page, err := matcher.MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: ids, Epoch: epoch, Material: nativedata.MatchMaterial(material), Candidates: candidates, CostEvidenceV1: true})
		if err != nil {
			return err
		}
		if page == nil {
			return errors.New("invalid native key response")
		}
		matches := map[int64]nativedata.ChannelKeyMatches{}
		for _, item := range page.Channels {
			if _, exists := matches[item.ChannelID]; exists {
				return errors.New("invalid native key response")
			}
			matches[item.ChannelID] = item
		}
		for i := range batch {
			channel := &batch[i]
			channel.NativeKeyDiagnostics = nil
			if channel.NativeBinding {
				channel.Binding, channel.NativeBinding = nil, false
			}
			match := matches[channel.ID]
			if err := inventory.validate(match); err != nil {
				return err
			}
			current, err := s.nativeKeys.Current(ctx, s.nativeID, channel.ID)
			if err != nil {
				return err
			}
			var decision nativeKeyDecision
			if channel.Type == 17 || channel.Type == 24 {
				decision = inventory.resolveCostOnly(match, epoch, channel, time.Now())
			} else if match.CostCandidateID != 0 || match.Reason == nativedata.CostOnly {
				return errors.New("native cost provider changed during matching")
			} else {
				decision = inventory.resolve(match, epoch, channel.Binding, current)
			}
			stored := decision.rows
			if persist {
				// Compare against the exact snapshot used to honor manual selections.
				stored, err = s.nativeKeys.Replace(ctx, s.nativeID, channel.ID, stored, current)
				if err != nil {
					return errors.New("native association storage unavailable")
				}
			}
			channel.NativeAssociationStatus = decision.status
			if channel.Type == 17 || channel.Type == 24 {
				channel.NativeAssociations, channel.NativeCostAssociations = nil, nil
				if decision.status == nativedata.CostOnly {
					channel.NativeCostAssociations = stored
				}
				continue
			}
			channel.NativeAssociations, channel.NativeCostAssociations = nativeAssociationViews(decision.status, stored)
			if channel.Binding != nil {
				continue
			}
			s.appendNativeKeyDiagnostics(ctx, channel, match, diagnostics, accounts)
			if decision.status == "matched" {
				channel.Binding = s.nativeRoutingBinding(channel, stored, accounts)
				channel.NativeBinding = channel.Binding != nil
			}
		}
	}
	return nil
}

func (s *Service) appendNativeKeyDiagnostics(ctx context.Context, channel *RemoteChannel, match nativedata.ChannelKeyMatches, diagnostics map[string][]channel.NativeKeyDiagnostic, accounts map[uint]*storage.Channel) {
	// Display unavailable keys without persisting a matched relation or
	// exposing them to routing, active probes, or historical billing.
	for _, key := range match.Keys {
		if key.Reason != "inventory_missing" {
			continue
		}
		var found *NativeKeyDiagnostic
		for _, item := range diagnostics[key.Fingerprint] {
			account := accounts[item.ChannelID]
			if account == nil {
				var err error
				account, err = s.nativeKeys.Account(ctx, item.ChannelID)
				if err != nil {
					continue
				}
				accounts[item.ChannelID] = account
			}
			if storage.NativeAccountVersion(account) != item.AccountVersion || !storage.NativeRelayEndpointAllowed(account, match.Endpoint) || (account.Type != storage.ChannelTypeNewAPI && account.Type != storage.ChannelTypeSub2API) {
				continue
			}
			metadata := s.nativeKeyMetadata.NativeAPIKeyMetadata(account, item.KeyID)
			if metadata == nil || (metadata.Status != "disabled" && metadata.Status != "expired" && metadata.Status != "quota_exhausted") {
				continue
			}
			if found != nil {
				found = nil
				break
			}
			group := metadata.GroupName
			if group == "" {
				group = metadata.Group
			}
			found = &NativeKeyDiagnostic{UpstreamChannelID: account.ID, UpstreamChannelName: account.Name, UpstreamKeyName: metadata.Name, UpstreamKeyStatus: metadata.Status, GroupName: group, GroupDescription: metadata.GroupDescription}
		}
		if found != nil {
			channel.NativeKeyDiagnostics = append(channel.NativeKeyDiagnostics, *found)
		}
	}
}

func (s *Service) nativeRoutingBinding(channel *RemoteChannel, rows []storage.NativeKeyAssociation, accounts map[uint]*storage.Channel) *storage.DownstreamKeyBinding {
	var binding *storage.DownstreamKeyBinding
	for _, row := range rows {
		if !row.Active {
			continue
		}
		var metadata *connector.APIKey
		if s.nativeKeyMetadata != nil && row.ValidUntil != nil && row.ValidUntil.After(time.Now()) {
			metadata = s.nativeKeyMetadata.NativeAPIKeyMetadata(accounts[row.UpstreamChannelID], row.UpstreamKeyID)
		}
		if binding == nil {
			binding = newNativeBinding(s.nativeID, channel, row, metadata)
		} else {
			mergeNativeBindingKey(binding, row, metadata)
		}
	}
	return binding
}

func (s *Service) nativeKeyCandidates(ctx context.Context, epoch string) ([]nativedata.KeyCandidate, map[uint]storage.NativeKeyInventory, map[uint]*storage.Channel, error) {
	inventory, err := s.nativeKeys.Candidates(ctx, epoch)
	if err != nil {
		return nil, nil, nil, err
	}
	if len(inventory) > 500 {
		return nil, nil, nil, errors.New("native key inventory limit exceeded")
	}
	candidates := make([]nativedata.KeyCandidate, 0, len(inventory))
	byID := map[uint]storage.NativeKeyInventory{}
	accounts := map[uint]*storage.Channel{}
	for _, item := range inventory {
		if item.KeyID <= 0 || math.IsNaN(item.Ratio) || math.IsInf(item.Ratio, 0) || item.Ratio < 0 {
			continue
		}
		account := accounts[item.ChannelID]
		if account == nil {
			account, err = s.nativeKeys.Account(ctx, item.ChannelID)
			if errors.Is(err, gorm.ErrRecordNotFound) {
				continue
			}
			if err != nil {
				return nil, nil, nil, err
			}
			accounts[item.ChannelID] = account
		}
		if storage.NativeAccountVersion(account) != item.AccountVersion {
			continue
		}
		if account.Type != storage.ChannelTypeNewAPI && account.Type != storage.ChannelTypeSub2API {
			continue
		}
		byID[item.ID] = item
		candidates = append(candidates, nativedata.KeyCandidate{ID: item.ID, Provider: string(account.Type), Endpoint: account.SiteURL, RelayEndpoints: account.RelayURLs, Fingerprint: item.Fingerprint})
	}
	return candidates, byID, accounts, nil
}

// Revoking a manual confirmation uses the same row construction as reconciliation.
func (s *Service) nativeAssociationRows(match nativedata.ChannelKeyMatches, epoch string, byID map[uint]storage.NativeKeyInventory, accounts map[uint]*storage.Channel, current []storage.NativeKeyAssociation) []storage.NativeKeyAssociation {
	return nativeKeyInventoryView{byID: byID, accounts: accounts}.associationRows(match, epoch, current)
}
