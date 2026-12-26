package downstream

import (
	"context"
	"crypto/hmac"
	"encoding/json"
	"errors"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"gorm.io/gorm"
)

type NativeKeyImpactConfirmation struct {
	ExpectedVersion string    `json:"expected_version"`
	ExpiresAt       time.Time `json:"expires_at"`
}

type NativeKeyImpactChannel struct {
	ChannelID     int64  `json:"channel_id"`
	ChannelName   string `json:"channel_name"`
	Status        int    `json:"status"`
	KeySlots      int    `json:"key_slots"`
	ActiveSlots   int    `json:"active_slots"`
	LegacyBinding bool   `json:"legacy_binding"`
}

type NativeKeyImpact struct {
	Native          bool                        `json:"native"`
	ChannelID       uint                        `json:"channel_id"`
	KeyID           int64                       `json:"key_id"`
	IdentityFresh   bool                        `json:"identity_fresh"`
	UnknownChannels int                         `json:"unknown_channels"`
	Channels        []NativeKeyImpactChannel    `json:"channels"`
	Confirmation    NativeKeyImpactConfirmation `json:"confirmation"`
}

// This is a bounded, read-only observation. It never lists/reveals supplier
// keys, reconciles associations, or changes gateway/legacy binding records.
func (s *Service) NativeAPIKeyImpact(ctx context.Context, accountID uint, keyID int64) (*NativeKeyImpact, error) {
	return s.nativeAPIKeyImpact(ctx, accountID, keyID, time.Now().UTC().Add(5*time.Minute), "")
}

// LiveAPIKeyInUse compares a freshly fetched supplier key against every
// gateway slot, including disabled slots, aliases and both NewAPI spellings.
// A missing inventory candidate must never be interpreted as proof of non-use.
func (s *Service) LiveAPIKeyInUse(ctx context.Context, accountID uint, keyID int64, key string) (bool, error) {
	if !nativedata.FullRelayKey(key) {
		return false, errors.New("密钥身份无法验证")
	}
	view, err := s.nativeAPIKeyImpact(ctx, accountID, keyID, time.Now().UTC(), key)
	if err != nil {
		return false, err
	}
	if view.UnknownChannels != 0 {
		return false, errors.New("无法排除未知渠道的密钥引用")
	}
	return len(view.Channels) > 0, nil
}

func (s *Service) ValidateNativeAPIKeyImpact(ctx context.Context, accountID uint, keyID int64, confirmation NativeKeyImpactConfirmation) error {
	now := time.Now().UTC()
	if len(confirmation.ExpectedVersion) != 64 || !confirmation.ExpiresAt.After(now) || confirmation.ExpiresAt.After(now.Add(5*time.Minute)) {
		return errors.New("密钥影响确认已过期，请重新检查")
	}
	current, err := s.nativeAPIKeyImpact(ctx, accountID, keyID, confirmation.ExpiresAt, "")
	if err != nil {
		return err
	}
	if !hmac.Equal([]byte(current.Confirmation.ExpectedVersion), []byte(confirmation.ExpectedVersion)) {
		return errors.New("渠道或密钥记录已变化，请重新检查影响并确认")
	}
	return nil
}

func (s *Service) nativeAPIKeyImpact(ctx context.Context, accountID uint, keyID int64, expires time.Time, liveKey string) (*NativeKeyImpact, error) {
	if accountID == 0 || keyID <= 0 || s.nativeKeys == nil {
		return nil, errors.New("本地密钥影响检查不可用")
	}
	item, err := s.nativeItem(true)
	if err != nil {
		return nil, err
	}
	matcher, ok := s.native.(nativedata.KeyMatcher)
	if !ok {
		return nil, errors.New("本地密钥比对不可用")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	account, err := s.nativeKeys.Account(ctx, accountID)
	if err != nil {
		return nil, err
	}
	material := s.cipher.NativeFingerprintKey()
	live := map[string]bool{}
	if liveKey != "" {
		live[nativedata.Fingerprint(material, liveKey)] = true
		if account.Type == storage.ChannelTypeNewAPI {
			bare := strings.TrimPrefix(liveKey, "sk-")
			live[nativedata.Fingerprint(material, bare)] = true
			live[nativedata.Fingerprint(material, "sk-"+bare)] = true
		}
	}
	epoch := nativedata.FingerprintEpoch(material)
	inventory, err := s.nativeKeys.Find(ctx, accountID, keyID, epoch)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	view := &NativeKeyImpact{Native: true, ChannelID: accountID, KeyID: keyID, Channels: []NativeKeyImpactChannel{}}
	candidates := []nativedata.KeyCandidate{}
	identityVersion := ""
	if err == nil {
		identity, marshalErr := json.Marshal([]any{inventory, inventory.Fingerprint, inventory.AccountVersion})
		if marshalErr != nil {
			return nil, errors.New("密钥记录不可用")
		}
		identityVersion = string(identity)
		view.IdentityFresh = inventory.ValidUntil.After(time.Now().UTC()) && inventory.AccountVersion == storage.NativeAccountVersion(account)
		// An invalidated observation can still identify a potentially affected old
		// key. It must never be presented as current supplier identity evidence.
		if inventory.AccountVersion == storage.NativeAccountVersion(account) && (account.Type == storage.ChannelTypeNewAPI || account.Type == storage.ChannelTypeSub2API) {
			candidates = append(candidates, nativedata.KeyCandidate{ID: inventory.ID, Provider: string(account.Type), Endpoint: account.SiteURL, RelayEndpoints: account.RelayURLs, Fingerprint: inventory.Fingerprint})
		}
	}
	view.IdentityFresh = view.IdentityFresh && len(candidates) == 1
	byID := map[int64]NativeKeyImpactChannel{}
	versions := []nativedata.ChannelKeyMatches{}
	for after, count := int64(0), 0; ; {
		page, err := s.native.Snapshot(ctx, url.Values{"after_id": {strconv.FormatInt(after, 10)}, "limit": {"100"}})
		if err != nil {
			return nil, err
		}
		if page == nil || len(page.Channels) > 100 || count+len(page.Channels) > 10000 {
			return nil, errors.New("渠道影响检查超过限制")
		}
		ids := make([]int64, 0, len(page.Channels))
		for _, channel := range page.Channels {
			if channel.ID <= after || (len(ids) > 0 && channel.ID <= ids[len(ids)-1]) {
				return nil, errors.New("渠道影响快照无效")
			}
			ids = append(ids, channel.ID)
			byID[channel.ID] = NativeKeyImpactChannel{ChannelID: channel.ID, ChannelName: channel.Name, Status: channel.Status}
		}
		if len(ids) > 0 {
			matches, err := matcher.MatchKeys(ctx, nativedata.KeyMatchRequest{ChannelIDs: ids, Epoch: epoch, Material: nativedata.MatchMaterial(material), Candidates: candidates})
			if err != nil {
				return nil, err
			}
			if matches == nil || len(matches.Channels) != len(ids) {
				return nil, errors.New("渠道在影响检查中变化")
			}
			for i, match := range matches.Channels {
				if match.ChannelID != ids[i] || len(match.SourceVersion) != 64 {
					return nil, errors.New("渠道影响比对无效")
				}
				row := byID[match.ChannelID]
				unknown := match.Reason != "" && match.Reason != "duplicate_key"
				if liveKey != "" && len(match.Keys) == 0 {
					unknown = true
				}
				for _, key := range match.Keys {
					if key.Fingerprint == "" || (liveKey != "" && len(key.Fingerprint) != 64) {
						unknown = true
					}
					if live[key.Fingerprint] || (len(candidates) == 1 && key.Fingerprint == candidates[0].Fingerprint && key.CandidateID == candidates[0].ID) {
						row.KeySlots++
						if key.Active {
							row.ActiveSlots++
						}
					}
				}
				if unknown {
					view.UnknownChannels++
				}
				byID[match.ChannelID] = row
			}
			versions = append(versions, matches.Channels...)
		}
		count += len(ids)
		if page.NextAfterID == 0 {
			break
		}
		if len(ids) == 0 || page.NextAfterID != ids[len(ids)-1] {
			return nil, errors.New("渠道影响游标无效")
		}
		after = page.NextAfterID
	}
	bindings, err := s.items.NativeKeyImpactBindings(ctx, item.ID, accountID, keyID)
	if err != nil {
		return nil, err
	}
	relevantBindings := []storage.DownstreamKeyBinding{}
	for _, binding := range bindings {
		if binding.UpstreamChannelID != accountID || binding.UpstreamKeyID != keyID {
			continue
		}
		row := byID[binding.DownstreamChannelID]
		if row.ChannelID == 0 {
			row.ChannelID, row.ChannelName = binding.DownstreamChannelID, binding.DownstreamChannelName
		}
		row.LegacyBinding = true
		byID[row.ChannelID] = row
		relevantBindings = append(relevantBindings, binding)
	}
	for _, row := range byID {
		if row.KeySlots > 0 || row.LegacyBinding {
			view.Channels = append(view.Channels, row)
		}
	}
	sort.Slice(relevantBindings, func(i, j int) bool { return relevantBindings[i].ID < relevantBindings[j].ID })
	sort.Slice(view.Channels, func(i, j int) bool { return view.Channels[i].ChannelID < view.Channels[j].ChannelID })
	view.Confirmation.ExpiresAt = expires
	raw, err := json.Marshal([]any{item.ID, item.Enabled, accountID, keyID, storage.NativeAccountVersion(account), identityVersion, view, versions, relevantBindings})
	if err != nil {
		return nil, errors.New("渠道影响版本不可用")
	}
	view.Confirmation.ExpectedVersion = nativedata.Fingerprint(material, string(raw))
	return view, nil
}
