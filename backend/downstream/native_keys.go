package downstream

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"slices"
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
		page, err := matcher.MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: ids, Epoch: epoch, Material: nativedata.MatchMaterial(material), Candidates: candidates})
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
			match, ok := matches[channel.ID]
			if !ok || len(match.SourceVersion) != 64 {
				return errors.New("native channel changed during matching")
			}
			for _, key := range match.Keys {
				if key.Reason == "matched" {
					item, exists := byID[key.CandidateID]
					if !exists || item.Fingerprint != key.Fingerprint {
						return errors.New("invalid native key candidate")
					}
				}
			}
			current, err := s.nativeKeys.Current(ctx, s.nativeID, channel.ID)
			if err != nil {
				return err
			}
			if channel.Binding != nil && !channel.NativeBinding {
				// An explicit legacy relation may disambiguate duplicate
				// inventory identities, but only for the same actual fingerprint.
				match.Keys = slices.Clone(match.Keys)
				for k := range match.Keys {
					key := &match.Keys[k]
					// A provider can use different management and relay origins.
					// Only an explicit account/key binding can bridge them, and
					// only with a fresh inventory fingerprint equal to this key.
					if match.Reason == "" && nativedata.RelayEndpoint(match.Endpoint) != "" && key.Reason == "inventory_missing" {
						for id, candidate := range byID {
							if candidate.ChannelID == channel.Binding.UpstreamChannelID && candidate.KeyID == channel.Binding.UpstreamKeyID && candidate.Fingerprint == key.Fingerprint {
								key.CandidateID, key.Reason = id, "matched"
								key.CandidateIDs = []uint{id}
								break
							}
						}
					}
					if key.Reason != "candidate_conflict" {
						continue
					}
					var selected uint
					for _, id := range key.CandidateIDs {
						candidate, exists := byID[id]
						if exists && candidate.ChannelID == channel.Binding.UpstreamChannelID && candidate.KeyID == channel.Binding.UpstreamKeyID && candidate.Fingerprint == key.Fingerprint {
							if selected != 0 {
								selected = 0
								break
							}
							selected = id
						}
					}
					if selected != 0 {
						key.CandidateID, key.Reason = selected, "matched"
					}
				}
			}
			rows := s.nativeAssociationRows(match, epoch, byID, accounts, current)
			status := match.Reason
			if channel.Binding != nil {
				status = "manual_binding"
			} else {
				var owner uint
				var ratio float64
				var group string
				activeCount := 0
				for _, row := range rows {
					if !row.Active {
						continue
					}
					activeCount++
					if row.Reason != "matched" && row.Reason != "manual_matched" {
						if status == "" {
							status = "pending"
						}
						continue
					}
					if owner != 0 && (owner != row.UpstreamChannelID || ratio != row.Ratio || group != row.GroupName) {
						status = "mixed"
					}
					owner = row.UpstreamChannelID
					ratio = row.Ratio
					group = row.GroupName
				}
				if status == "" {
					status = "matched"
					if activeCount == 0 {
						status = "no_active_keys"
					}
				}
				if len(rows) == 0 {
					rows = append(rows, storage.NativeKeyAssociation{Epoch: epoch, SourceVersion: match.SourceVersion, Reason: status})
				}
			}
			stored := rows
			if persist {
				stored, err = s.nativeKeys.Replace(ctx, s.nativeID, channel.ID, rows, current)
				if err != nil {
					return errors.New("native association storage unavailable")
				}
			}
			for j := range stored {
				if stored[j].Reason == "manual_matched" {
					stored[j].Manual = true
					stored[j].Reason = "matched"
				}
			}
			channel.NativeAssociationStatus = status
			channel.NativeAssociations = stored
			channel.NativeCostAssociations = stored
			// Display unavailable keys without persisting a matched relation or
			// exposing them to routing, active probes, or historical billing.
			for _, key := range match.Keys {
				if channel.Binding != nil || key.Reason != "inventory_missing" {
					continue
				}
				var found *NativeKeyDiagnostic
				for _, item := range diagnostics[key.Fingerprint] {
					account := accounts[item.ChannelID]
					if account == nil {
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
			if status == "manual_binding" {
				// Preserve legacy presentation and routing. Private observations
				// can still establish evidence for future requests.
				channel.NativeAssociations = []storage.NativeKeyAssociation{}
			}
			if channel.Binding == nil && status == "matched" {
				for _, row := range stored {
					if !row.Active {
						continue
					}
					keyStatus := "unknown"
					var metadata *connector.APIKey
					if s.nativeKeyMetadata != nil && row.ValidUntil != nil && row.ValidUntil.After(time.Now()) {
						metadata = s.nativeKeyMetadata.NativeAPIKeyMetadata(accounts[row.UpstreamChannelID], row.UpstreamKeyID)
						if metadata != nil {
							keyStatus = metadata.Status
						}
					}
					if channel.Binding == nil {
						groups, _ := json.Marshal(channel.Groups)
						channel.Binding = &storage.DownstreamKeyBinding{DownstreamID: s.nativeID, DownstreamChannelID: channel.ID, DownstreamChannelName: channel.Name, DownstreamGroups: string(groups), DownstreamPriority: channel.Priority, DownstreamWeight: channel.Weight, UpstreamChannelID: row.UpstreamChannelID, UpstreamChannelName: row.UpstreamChannelName, UpstreamKeyID: row.UpstreamKeyID, UpstreamKeyName: row.UpstreamKeyName, UpstreamKeyStatus: keyStatus, UpstreamKeyGroup: row.GroupName, UpstreamRatio: row.Ratio}
						channel.NativeBinding = true
						if metadata != nil {
							channel.Binding.UpstreamGroupID = metadata.GroupID
							channel.Binding.UpstreamGroupDescription = metadata.GroupDescription
						}
					} else if channel.Binding.UpstreamKeyID != row.UpstreamKeyID {
						// A shared account/group can drive routing, but key usage
						// and active probes must never use an arbitrary first key.
						channel.Binding.UpstreamKeyID = 0
						channel.Binding.UpstreamKeyName = "多个 Key"
						if metadata == nil || metadata.GroupDescription != channel.Binding.UpstreamGroupDescription {
							channel.Binding.UpstreamGroupDescription = ""
						}
						if metadata == nil || metadata.GroupID == nil || channel.Binding.UpstreamGroupID == nil || *metadata.GroupID != *channel.Binding.UpstreamGroupID {
							channel.Binding.UpstreamGroupID = nil
						}
					}
					if channel.Binding.UpstreamKeyStatus != keyStatus {
						channel.Binding.UpstreamKeyStatus = "unknown"
					}
				}
			}
		}
	}
	return nil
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

func manualAssociationVersion(source string, item storage.NativeKeyInventory) string {
	// A fresh observation of identical metadata may extend its validity. An
	// identity, credential, group or ratio change requires a new confirmation.
	raw, _ := json.Marshal([]any{source, item.ID, item.ChannelID, item.KeyID, item.Epoch, item.Fingerprint, item.AccountVersion, item.KeyName, item.GroupName, item.Ratio})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *Service) nativeAssociationRows(match nativedata.ChannelKeyMatches, epoch string, byID map[uint]storage.NativeKeyInventory, accounts map[uint]*storage.Channel, current []storage.NativeKeyAssociation) []storage.NativeKeyAssociation {
	rows := []storage.NativeKeyAssociation{}
	manualRows := map[string]storage.NativeKeyAssociation{}
	for _, old := range current {
		if old.Reason == "manual_matched" && old.Epoch == epoch {
			manualRows[old.Fingerprint] = old
		}
	}
	for _, key := range match.Keys {
		row := storage.NativeKeyAssociation{Epoch: epoch, Fingerprint: key.Fingerprint, SourceVersion: match.SourceVersion, Active: key.Active, Reason: key.Reason}
		if nativeConfigurationVersionValid(match.CredentialVersion) {
			row.CredentialVersion = match.CredentialVersion
		}
		item, ok := byID[key.CandidateID]
		manual := false
		if old, exists := manualRows[key.Fingerprint]; exists && (key.Reason == "matched" || key.Reason == "candidate_conflict") {
			ids := append([]uint{}, key.CandidateIDs...)
			if key.CandidateID != 0 && !slices.Contains(ids, key.CandidateID) {
				ids = append(ids, key.CandidateID)
			}
			for _, id := range ids {
				candidate, exists := byID[id]
				if exists && candidate.ChannelID == old.UpstreamChannelID && candidate.KeyID == old.UpstreamKeyID && candidate.Fingerprint == key.Fingerprint && old.SourceVersion == manualAssociationVersion(match.SourceVersion, candidate) {
					item = candidate
					ok = true
					manual = true
					break
				}
			}
		}
		if ok && item.Fingerprint == key.Fingerprint && (manual || key.Reason == "matched") {
			row.UpstreamChannelID = item.ChannelID
			row.UpstreamKeyID = item.KeyID
			row.UpstreamChannelName = accounts[item.ChannelID].Name
			row.UpstreamKeyName = item.KeyName
			row.GroupName = item.GroupName
			row.Ratio = item.Ratio
			row.RechargeMultiplier = accounts[item.ChannelID].RechargeMultiplier
			row.RechargeMode = accounts[item.ChannelID].RechargeMultiplierMode
			until := item.ValidUntil
			row.ValidUntil = &until
			if manual {
				row.Reason = "manual_matched"
				row.SourceVersion = manualAssociationVersion(match.SourceVersion, item)
			} else {
				version := match.SourceVersion
				if row.CredentialVersion != "" {
					version = row.CredentialVersion
				}
				sum := sha256.Sum256([]byte(version + storage.NativeInventoryVersion(item)))
				row.SourceVersion = hex.EncodeToString(sum[:])
			}
		}
		rows = append(rows, row)
	}
	return rows
}
