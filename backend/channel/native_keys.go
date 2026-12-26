package channel

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

// RefreshNativeKeyMetadata consumes a completed, already authorized list read.
// It updates only known identities; masked metadata cannot extend their lifetime
// or resurrect revoked keys. No provider requests or credential reveals occur.
func (s *Service) RefreshNativeKeyMetadata(ctx context.Context, account *storage.Channel, keys []connector.APIKey) error {
	if s.NativeKeys == nil || account == nil {
		return nil
	}
	byID := make(map[int64]connector.APIKey, len(keys))
	for _, key := range keys {
		if _, exists := byID[key.ID]; key.ID <= 0 || exists {
			return errors.New("invalid native key metadata list")
		}
		byID[key.ID] = key
	}
	s.refreshDemandMetadata(ctx, account, byID)
	material := s.Cipher.NativeFingerprintKey()
	inventory, err := s.NativeKeys.Candidates(ctx, nativedata.FingerprintEpoch(material))
	if err != nil {
		return err
	}
	if len(inventory) > 500 {
		return errors.New("native key inventory limit exceeded")
	}
	for _, item := range inventory {
		if item.ChannelID != account.ID || item.AccountVersion != storage.NativeAccountVersion(account) {
			continue
		}
		metadata, exists := byID[item.KeyID]
		metadata.GroupName = strings.TrimSpace(metadata.GroupName)
		if metadata.GroupName == "" {
			metadata.GroupName = strings.TrimSpace(metadata.Group)
		}
		key := metadata.Key
		// Match NewAPI's optional sk- representation just as inventory sync does.
		if account.Type == storage.ChannelTypeNewAPI && nativedata.FullRelayKey(key) && nativedata.Fingerprint(material, key) != item.Fingerprint {
			if stripped, ok := strings.CutPrefix(key, "sk-"); ok {
				key = stripped
			} else {
				key = "sk-" + key
			}
		}
		changed := nativedata.FullRelayKey(key) && nativedata.Fingerprint(material, key) != item.Fingerprint
		unusable := metadata.Status != "active" && metadata.Status != "enabled" && metadata.Status != "1"
		unusable = unusable || metadata.GroupName == "" || metadata.GroupRatio <= 0 || math.IsNaN(metadata.GroupRatio) || math.IsInf(metadata.GroupRatio, 0) || (metadata.ExpiredTime > 0 && metadata.ExpiredTime <= time.Now().Unix()) || (metadata.ExpiresAt != nil && !metadata.ExpiresAt.After(time.Now()))
		if !exists || changed || unusable {
			observation := s.nativeMetadataObservation(account, &metadata, key)
			if err := s.InvalidateAPIKey(account.ID, item.KeyID); err != nil {
				return err
			}
			if exists && !changed {
				s.storeNativeMetadata(apiKeyCacheID{ChannelID: account.ID, KeyID: item.KeyID}, observation)
			}
			continue
		}
		if !s.observeNativeKey(ctx, account, &metadata, "", "list") {
			return errors.New("native key metadata update unavailable")
		}
	}
	return nil
}

type nativeKeyMetadata struct {
	Metadata         connector.APIKey
	AccountVersion   string
	ExpiresAt        time.Time
	Fingerprint      string
	FingerprintUntil time.Time
}

// NativeKeyDiagnostic is display-only evidence, never a matching candidate.
type NativeKeyDiagnostic struct {
	ChannelID      uint
	KeyID          int64
	Fingerprint    string
	AccountVersion string
}

func (s *Service) NativeKeyDiagnostics() []NativeKeyDiagnostic {
	now := time.Now()
	var result []NativeKeyDiagnostic
	s.nativeKeyMetadata.Range(func(id, raw any) bool {
		entry := raw.(*nativeKeyMetadata)
		if entry.ExpiresAt.After(now) && entry.FingerprintUntil.After(now) && entry.Fingerprint != "" {
			key := id.(apiKeyCacheID)
			result = append(result, NativeKeyDiagnostic{ChannelID: key.ChannelID, KeyID: key.KeyID, Fingerprint: entry.Fingerprint, AccountVersion: entry.AccountVersion})
		}
		return true
	})
	return result
}

// NativeAPIKeyStatus returns only fresh, account-scoped metadata already read
// by an authorized operation. Page reads never contact the provider or reveal keys.
func (s *Service) NativeAPIKeyStatus(account *storage.Channel, keyID int64) string {
	metadata := s.NativeAPIKeyMetadata(account, keyID)
	if metadata == nil {
		return "unknown"
	}
	return metadata.Status
}

func (s *Service) NativeAPIKeyMetadata(account *storage.Channel, keyID int64) *connector.APIKey {
	if account == nil || keyID <= 0 {
		return nil
	}
	raw, ok := s.nativeKeyMetadata.Load(apiKeyCacheID{ChannelID: account.ID, KeyID: keyID})
	if !ok {
		return nil
	}
	entry := raw.(*nativeKeyMetadata)
	now := time.Now()
	if entry.AccountVersion != storage.NativeAccountVersion(account) || !entry.ExpiresAt.After(now) {
		return nil
	}
	metadata := entry.Metadata
	status := metadata.Status
	switch status {
	case "active", "enabled", "1":
		status = "active"
	case "disabled", "expired", "quota_exhausted":
	default:
		status = "unknown"
	}
	if status == "active" && ((metadata.ExpiredTime > 0 && metadata.ExpiredTime <= now.Unix()) || (metadata.ExpiresAt != nil && !metadata.ExpiresAt.After(now))) {
		status = "expired"
	}
	metadata.Status = status
	return &metadata
}

func (s *Service) nativeMetadataObservation(c *storage.Channel, metadata *connector.APIKey, key string) *nativeKeyMetadata {
	now := time.Now()
	entry := &nativeKeyMetadata{Metadata: *metadata, AccountVersion: storage.NativeAccountVersion(c), ExpiresAt: now.Add(30 * time.Minute)}
	entry.Metadata.Key = ""
	if nativedata.FullRelayKey(key) {
		entry.Fingerprint = nativedata.Fingerprint(s.Cipher.NativeFingerprintKey(), key)
		entry.FingerprintUntil = entry.ExpiresAt
	} else if raw, ok := s.nativeKeyMetadata.Load(apiKeyCacheID{ChannelID: c.ID, KeyID: metadata.ID}); ok {
		previous := raw.(*nativeKeyMetadata)
		if previous.AccountVersion == entry.AccountVersion && previous.FingerprintUntil.After(now) {
			entry.Fingerprint, entry.FingerprintUntil = previous.Fingerprint, previous.FingerprintUntil
		}
	}
	return entry
}

func (s *Service) storeNativeMetadata(id apiKeyCacheID, entry *nativeKeyMetadata) {
	s.nativeKeyMetadata.Store(id, entry)
	s.demandKeyMetadata.Delete(id)
	time.AfterFunc(time.Until(entry.ExpiresAt), func() { s.nativeKeyMetadata.CompareAndDelete(id, entry) })
}

// Inventory failure cannot turn a successful provider mutation into an error
// inviting users to repeat it. Matching requires a current stored observation.
func (s *Service) observeNativeKey(ctx context.Context, c *storage.Channel, metadata *connector.APIKey, key, source string) bool {
	if s.NativeKeys == nil || c == nil || metadata == nil || metadata.ID <= 0 {
		return false
	}
	s.nativeKeyMu.Lock()
	defer s.nativeKeyMu.Unlock()
	if source == "reveal" {
		entry, ok := s.loadAPIKeyCache(apiKeyCacheID{ChannelID: c.ID, KeyID: metadata.ID})
		if !ok || entry.Value != key {
			return false
		}
	}
	material := s.Cipher.NativeFingerprintKey()
	epoch := nativedata.FingerprintEpoch(material)
	now := time.Now().UTC()
	item := storage.NativeKeyInventory{ChannelID: c.ID, KeyID: metadata.ID, Epoch: epoch, AccountVersion: storage.NativeAccountVersion(c), Source: source, ObservedAt: now, ValidUntil: now.Add(30 * time.Minute)}
	cacheID := apiKeyCacheID{ChannelID: c.ID, KeyID: metadata.ID}
	metadataUntil := item.ValidUntil
	if source == "list" || source == "native_sync" || source == "create" {
		// A masked list still carries useful metadata. Keep it only in memory,
		// without the key, until an authorized full read supplies a fingerprint.
		s.storeNativeMetadata(cacheID, s.nativeMetadataObservation(c, metadata, key))
	}
	haveRevealMetadata := false
	if source == "reveal" {
		if raw, ok := s.nativeKeyMetadata.Load(cacheID); ok {
			entry := raw.(*nativeKeyMetadata)
			if entry.AccountVersion == item.AccountVersion && entry.ExpiresAt.After(now) {
				metadata = &entry.Metadata
				metadataUntil = entry.ExpiresAt
				haveRevealMetadata = true
			}
		}
	}
	previous, err := s.NativeKeys.Find(ctx, c.ID, metadata.ID, epoch)
	if !nativedata.FullRelayKey(key) {
		if err != nil || previous.AccountVersion != item.AccountVersion || !previous.ValidUntil.After(now) {
			return false
		}
		item.Fingerprint = previous.Fingerprint
		item.ValidUntil = previous.ValidUntil
	} else {
		item.Fingerprint = nativedata.Fingerprint(material, key)
		// Provider key reads may omit NewAPI's optional sk- prefix. Preserve
		// the gateway's already observed representation for the same key;
		// the sync job can explicitly select a changed gateway representation.
		if source != "native_sync" && c.Type == storage.ChannelTypeNewAPI && err == nil && previous.AccountVersion == item.AccountVersion && previous.ValidUntil.After(now) {
			alternate := "sk-" + key
			if stripped, ok := strings.CutPrefix(key, "sk-"); ok {
				alternate = stripped
			}
			if previous.Fingerprint == nativedata.Fingerprint(material, alternate) {
				item.Fingerprint = previous.Fingerprint
			}
		}
	}
	if source == "reveal" && !haveRevealMetadata && err == nil && previous.AccountVersion == item.AccountVersion && previous.ValidUntil.After(now) {
		item.KeyName = previous.KeyName
		item.GroupName = previous.GroupName
		item.Ratio = previous.Ratio
		item.MetadataReady = previous.MetadataReady
		item.ValidUntil = minTime(item.ValidUntil, previous.ValidUntil)
	} else {
		item.ValidUntil = minTime(item.ValidUntil, metadataUntil)
		item.KeyName = metadata.Name
		item.GroupName = metadata.GroupName
		if item.GroupName == "" {
			item.GroupName = metadata.Group
		}
		item.Ratio = metadata.GroupRatio
		item.MetadataReady = item.GroupName != "" && item.Ratio > 0 && !math.IsNaN(item.Ratio) && !math.IsInf(item.Ratio, 0) && (metadata.Status == "enabled" || metadata.Status == "1" || metadata.Status == "active")
		if metadata.ExpiredTime > 0 {
			item.ValidUntil = minTime(item.ValidUntil, time.Unix(metadata.ExpiredTime, 0).UTC())
		}
		if metadata.ExpiresAt != nil {
			item.ValidUntil = minTime(item.ValidUntil, metadata.ExpiresAt.UTC())
		}
	}
	if err == nil && previous.ValidUntil.After(now) && (previous.Fingerprint != item.Fingerprint ||
		previous.AccountVersion != item.AccountVersion || previous.GroupName != item.GroupName || previous.Ratio != item.Ratio ||
		!item.MetadataReady || item.ValidUntil.Before(previous.ValidUntil)) {
		if s.NativeKeys.Invalidate(c.ID, metadata.ID) != nil {
			return false
		}
	}
	return s.NativeKeys.Observe(ctx, &item) == nil
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}
