package channel

import (
	"context"
	"math"
	"strconv"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
)

func (s *Service) demandKeyIDs(ctx context.Context, account *storage.Channel) map[int64]bool {
	if s.Channels == nil {
		return nil
	}
	ids, err := s.Channels.ProbeKeyLifecycle().WithContext(ctx).DemandProbeKeyIDs(account)
	if err != nil {
		return nil // do not refresh evidence or disturb the regular inventory job
	}
	out := make(map[int64]bool, len(ids))
	for _, id := range ids {
		out[id] = true
	}
	return out
}

func (s *Service) refreshDemandMetadata(ctx context.Context, account *storage.Channel, byID map[int64]connector.APIKey) {
	for id := range s.demandKeyIDs(ctx, account) {
		s.cacheDemandMetadata(account, id, byID[id])
	}
}

// Consume metadata from existing authorized lists only. Never put credentials
// or fingerprints into this cache or promote its contents to native ownership.
// A completed list that omits a key overrides an earlier positive observation.
func (s *Service) cacheDemandMetadata(account *storage.Channel, id int64, k connector.APIKey) {
	cacheID := apiKeyCacheID{ChannelID: account.ID, KeyID: id}
	entry := &nativeKeyMetadata{
		AccountVersion: storage.NativeAccountVersion(account), ExpiresAt: time.Now().Add(30 * time.Minute),
		Metadata: connector.APIKey{
			ID: k.ID, Status: k.Status, Group: k.Group, GroupName: k.GroupName, GroupID: k.GroupID,
			Quota: k.Quota, QuotaUsed: k.QuotaUsed, UnlimitedQuota: k.UnlimitedQuota,
			ExpiredTime: k.ExpiredTime, ExpiresAt: k.ExpiresAt, CrossGroupRetry: k.CrossGroupRetry,
		},
	}
	s.demandKeyMetadata.Store(cacheID, entry)
	time.AfterFunc(time.Until(entry.ExpiresAt), func() { s.demandKeyMetadata.CompareAndDelete(cacheID, entry) })
}

func (s *Service) demandCredentialMatches(account *storage.Channel, k *storage.HealthProbeKey) bool {
	if !account.MonitorEnabled || k == nil || k.UpstreamChannelID != account.ID || k.AccountVersion != storage.ProbeAccountVersion(account) {
		return false
	}
	now := time.Now()
	m := s.NativeAPIKeyMetadata(account, k.UpstreamKeyID)
	if raw, ok := s.demandKeyMetadata.Load(apiKeyCacheID{ChannelID: account.ID, KeyID: k.UpstreamKeyID}); ok {
		entry := raw.(*nativeKeyMetadata)
		if entry.AccountVersion != storage.NativeAccountVersion(account) || !entry.ExpiresAt.After(now) {
			return false
		}
		m = &entry.Metadata
	}
	if m == nil || m.ID != k.UpstreamKeyID || (m.Status != "active" && m.Status != "enabled" && m.Status != "1") ||
		m.CrossGroupRetry || m.UnlimitedQuota || !(m.Quota > 0) || !(m.QuotaUsed >= 0) ||
		(m.ExpiredTime > 0 && m.ExpiredTime <= now.Unix()) || (m.ExpiresAt != nil && !m.ExpiresAt.After(now)) {
		return false
	}
	if k.GroupName == "" || (m.GroupName == "" && m.Group == "") ||
		(m.GroupName != "" && m.GroupName != k.GroupName) || (m.Group != "" && m.Group != k.GroupName) {
		return false
	}
	switch account.Type {
	case storage.ChannelTypeNewAPI:
		maxQuota := math.Floor(k.Budget * k.QuotaPerUnit)
		return (k.GroupKey == "code:"+k.GroupName || k.GroupKey == "name:"+k.GroupName) &&
			maxQuota <= math.MaxInt32 && m.Quota+m.QuotaUsed <= maxQuota
	case storage.ChannelTypeSub2API:
		return m.GroupID != nil && *m.GroupID > 0 && k.GroupKey == "id:"+strconv.FormatInt(*m.GroupID, 10) &&
			m.Quota <= k.Budget && m.QuotaUsed < m.Quota
	}
	return false
}
