package api

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

func validExternalKeyCommand(cmd externalKeyCommand, provider storage.ChannelType) bool {
	if cmd.KeyID < 0 || (cmd.Action == "create") != (cmd.KeyID == 0) {
		return false
	}
	switch cmd.Action {
	case "create", "rotate":
		in := cmd.Create
		if in == nil || cmd.Update != nil || in.CustomKey != "" || in.Name == "" || in.Name != strings.TrimSpace(in.Name) || len(in.Name) > 128 {
			return false
		}
		if provider == storage.ChannelTypeNewAPI {
			return in.GroupID == nil && in.Quota == nil && in.ExpiresInDays == nil && in.IPWhitelist == nil && in.IPBlacklist == nil && in.RateLimit5h == nil && in.RateLimit1d == nil && in.RateLimit7d == nil &&
				(in.ExpiredTime == nil || *in.ExpiredTime == -1 || *in.ExpiredTime > time.Now().Unix()) &&
				(in.RemainQuota == nil || *in.RemainQuota >= 0) &&
				((in.UnlimitedQuota != nil && *in.UnlimitedQuota) || (in.RemainQuota != nil && *in.RemainQuota > 0)) &&
				(in.ModelLimitsEnabled == nil || !*in.ModelLimitsEnabled || strings.TrimSpace(in.ModelLimits) != "")
		}
		return in.Group == "" && in.RemainQuota == nil && in.UnlimitedQuota == nil && in.ExpiredTime == nil && in.ModelLimitsEnabled == nil && in.ModelLimits == "" && in.AllowIPs == "" && in.CrossGroupRetry == nil &&
			(in.GroupID == nil || *in.GroupID > 0) && in.Quota != nil && *in.Quota >= 0 && (in.ExpiresInDays == nil || *in.ExpiresInDays > 0) &&
			nonnegativeLimits(in.RateLimit5h, in.RateLimit1d, in.RateLimit7d)
	case "delete", "reveal":
		return cmd.Create == nil && cmd.Update == nil
	case "update":
		in := cmd.Update
		if cmd.Create != nil || in == nil || (in.Name != nil && (*in.Name == "" || *in.Name != strings.TrimSpace(*in.Name))) || (in.Status != nil && *in.Status != "disabled" && *in.Status != "active") {
			return false
		}
		if provider == storage.ChannelTypeNewAPI {
			return in.GroupID == nil && in.Quota == nil && in.ExpiresAt == nil && in.IPWhitelist == nil && in.IPBlacklist == nil && in.RateLimit5h == nil && in.RateLimit1d == nil && in.RateLimit7d == nil && in.ResetQuota == nil && in.ResetRateLimitUsage == nil &&
				validNewAPIEdit(in)
		}
		// The Sub2API connector always sends both lists, even for a partial PUT.
		// Require both explicitly so an omitted field cannot silently clear ACLs.
		if in.ExpiresAt != nil && *in.ExpiresAt != "" {
			if _, err := time.Parse(time.RFC3339, *in.ExpiresAt); err != nil {
				return false
			}
		}
		return in.Group == nil && in.RemainQuota == nil && in.UnlimitedQuota == nil && in.ExpiredTime == nil && in.ModelLimitsEnabled == nil && in.ModelLimits == nil && in.AllowIPs == nil && in.CrossGroupRetry == nil &&
			in.IPWhitelist != nil && in.IPBlacklist != nil && (in.GroupID == nil || *in.GroupID > 0) && (in.Quota == nil || *in.Quota >= 0) && nonnegativeLimits(in.RateLimit5h, in.RateLimit1d, in.RateLimit7d)
	}
	return false
}

// NewAPI's ordinary PUT replaces every field. Never silently fill a stale
// remaining balance, remove an ACL, or mix a status change with a replacement.
func validNewAPIEdit(in *connector.APIKeyUpdateRequest) bool {
	if in.Status != nil {
		return in.Name == nil && in.Group == nil && in.RemainQuota == nil && in.UnlimitedQuota == nil &&
			in.ExpiredTime == nil && in.ModelLimitsEnabled == nil && in.ModelLimits == nil && in.AllowIPs == nil && in.CrossGroupRetry == nil
	}
	return in.Name != nil && len(*in.Name) <= 50 && in.Group != nil && strings.TrimSpace(*in.Group) == *in.Group &&
		in.RemainQuota != nil && *in.RemainQuota >= 0 && in.UnlimitedQuota != nil &&
		in.ExpiredTime != nil && (*in.ExpiredTime == -1 || *in.ExpiredTime > 0) &&
		in.ModelLimitsEnabled != nil && in.ModelLimits != nil && (!*in.ModelLimitsEnabled || strings.TrimSpace(*in.ModelLimits) != "") &&
		in.AllowIPs != nil && in.CrossGroupRetry != nil && (!*in.CrossGroupRetry || *in.Group == "auto")
}

func matchesKeyEdit(req *connector.APIKeyUpdateRequest, before, got *connector.APIKey) bool {
	if before == nil || got == nil || got.ID != before.ID || (req.Name != nil && got.Name != *req.Name) ||
		(req.Status != nil && got.Status != *req.Status) {
		return false
	}
	// The two ACLs are mandatory for Sub2API and forbidden for NewAPI.
	if req.IPWhitelist == nil {
		if req.Status != nil {
			return got.Name == before.Name && got.Group == before.Group && got.Quota == before.Quota &&
				got.UnlimitedQuota == before.UnlimitedQuota && got.ExpiredTime == before.ExpiredTime &&
				got.ModelLimitsEnabled == before.ModelLimitsEnabled && got.ModelLimits == before.ModelLimits &&
				got.AllowIPs == before.AllowIPs && got.CrossGroupRetry == before.CrossGroupRetry
		}
		return validNewAPIEdit(req) && got.Group == *req.Group && got.Quota == float64(*req.RemainQuota) &&
			got.UnlimitedQuota == *req.UnlimitedQuota && got.ExpiredTime == *req.ExpiredTime &&
			got.ModelLimitsEnabled == *req.ModelLimitsEnabled && got.ModelLimits == *req.ModelLimits &&
			got.AllowIPs == *req.AllowIPs && got.CrossGroupRetry == *req.CrossGroupRetry
	}
	if req.ExpiresAt != nil {
		if *req.ExpiresAt == "" {
			if got.ExpiresAt != nil {
				return false
			}
		} else if at, err := time.Parse(time.RFC3339, *req.ExpiresAt); err != nil || got.ExpiresAt == nil || !at.Equal(*got.ExpiresAt) {
			return false
		}
	}
	return slices.Equal(req.IPWhitelist, got.IPWhitelist) && slices.Equal(req.IPBlacklist, got.IPBlacklist) &&
		(req.GroupID == nil || (got.GroupID != nil && *got.GroupID == *req.GroupID)) &&
		(req.Quota == nil || got.Quota == *req.Quota) &&
		(req.RateLimit5h == nil || got.RateLimit5h == *req.RateLimit5h) &&
		(req.RateLimit1d == nil || got.RateLimit1d == *req.RateLimit1d) &&
		(req.RateLimit7d == nil || got.RateLimit7d == *req.RateLimit7d) &&
		(req.ResetQuota == nil || !*req.ResetQuota || got.QuotaUsed == 0) &&
		(req.ResetRateLimitUsage == nil || !*req.ResetRateLimitUsage || (got.Usage5h == 0 && got.Usage1d == 0 && got.Usage7d == 0))
}

func nonnegativeLimits(values ...*float64) bool {
	for _, value := range values {
		if value != nil && *value < 0 {
			return false
		}
	}
	return true
}

type externalKeySnapshot struct {
	ids    map[int64]bool
	target *connector.APIKey
	digest string
}

// No search filter: several providers return fuzzy, capped or incomplete
// matches. A changing total, duplicate ID or truncated page is inconclusive.
func externalKeyList(ctx context.Context, d *Deps, accountID uint) (map[int64]*connector.APIKey, bool) {
	out := map[int64]*connector.APIKey{}
	var total int64
	for page := 1; page <= 100; page++ {
		list, err := d.ChannelSvc.ListAPIKeys(ctx, accountID, connector.APIKeyQuery{Page: page, PageSize: 100})
		if err != nil || list == nil || list.Page != page || list.PageSize <= 0 || list.PageSize > 100 || len(list.Items) > list.PageSize || list.Total < 0 || list.Total > 10000 || list.Pages < page || list.Pages > 100 {
			return nil, false
		}
		if page == 1 {
			total = list.Total
		}
		if list.Total != total {
			return nil, false
		}
		for i := range list.Items {
			item := &list.Items[i]
			if item.ID <= 0 || out[item.ID] != nil {
				return nil, false
			}
			out[item.ID] = item
		}
		if list.Pages == page {
			return out, int64(len(out)) == total
		}
		if len(list.Items) != list.PageSize {
			return nil, false
		}
	}
	return nil, false
}

func inspectExternalKey(ctx context.Context, d *Deps, id uint, cmd externalKeyCommand) (*externalKeySnapshot, string) {
	list, ok := externalKeyList(ctx, d, id)
	if !ok {
		return nil, "key_inventory_incomplete"
	}
	snapshot := &externalKeySnapshot{ids: map[int64]bool{}}
	for keyID, key := range list {
		snapshot.ids[keyID] = true
		if cmd.Create != nil && strings.TrimSpace(key.Name) == cmd.Create.Name {
			return nil, "key_name_conflict"
		}
	}
	if cmd.Action == "create" {
		snapshot.digest = agentDigest(cmd.Action)
		return snapshot, ""
	}
	key := list[cmd.KeyID]
	if key == nil {
		return nil, "key_missing"
	}
	snapshot.target = key
	identity := key.Key
	if cmd.Action == "delete" || cmd.Action == "update" {
		if code := checkExternalKeyReferences(ctx, d, id, key.ID); code != "" {
			return nil, code
		}
		// Masked list values cannot rule out key reuse or a changed gateway
		// alias. The live value stays in this process, including on failures.
		if !nativedata.FullRelayKey(identity) {
			var err error
			identity, err = d.ChannelSvc.RevealAPIKey(ctx, id, key.ID)
			if err != nil || !nativedata.FullRelayKey(identity) {
				return nil, "key_identity_unknown"
			}
		}
		if nativeDownstreamEnabled(d.DownstreamSvc) {
			checker, ok := d.DownstreamSvc.(interface {
				LiveAPIKeyInUse(context.Context, uint, int64, string) (bool, error)
			})
			if !ok {
				return nil, "key_impact_unknown"
			}
			used, err := checker.LiveAPIKeyInUse(ctx, id, key.ID, identity)
			if err != nil {
				return nil, "key_impact_unknown"
			}
			if used {
				return nil, "key_in_use"
			}
		}
	}
	// Bind quotas and limits even if an active NewAPI key's remaining quota
	// changes between requests. A busy target then requires a fresh approval.
	snapshot.digest = agentDigest([]any{key.ID, key.Name, key.CreatedAt, key.Status, key.Group, key.GroupID, key.ExpiredTime, key.ExpiresAt,
		key.ModelLimitsEnabled, key.ModelLimits, key.AllowIPs, key.IPWhitelist, key.IPBlacklist, key.CrossGroupRetry, key.UnlimitedQuota, key.Quota,
		key.RateLimit5h, key.RateLimit1d, key.RateLimit7d, nativedata.Fingerprint(d.Cipher.NativeFingerprintKey(), identity)})
	return snapshot, ""
}

func checkExternalKeyReferences(ctx context.Context, d *Deps, id uint, keyID int64) string {
	db := d.DB.WithContext(ctx)
	for _, model := range []any{&storage.DownstreamKeyBinding{}, &storage.HealthProbePlan{}, &storage.HealthProbeKey{}, &storage.NativeKeyAssociation{}} {
		var count int64
		query := db.Model(model).Where("upstream_channel_id = ? AND upstream_key_id = ?", id, keyID)
		if _, native := model.(*storage.NativeKeyAssociation); native {
			query = query.Where("retired_at IS NULL")
		}
		if query.Count(&count).Error != nil {
			return "key_impact_unknown"
		}
		if count != 0 {
			return "key_in_use"
		}
	}
	if nativeDownstreamEnabled(d.DownstreamSvc) {
		native, ok := d.DownstreamSvc.(interface{ NativeDownstreamID() uint })
		if !ok || native.NativeDownstreamID() == 0 {
			return "key_impact_unknown"
		}
		eligible, err := storage.NewNativeKeys(db).RelayKeyEligible(ctx, native.NativeDownstreamID(), 0, id, keyID)
		if err != nil {
			return "key_impact_unknown"
		}
		if !eligible {
			return "key_in_use"
		}
	} else {
		// A remote downstream may use unbound keys. Only the native host can
		// supply a complete slot comparison; never assume registry completeness.
		var count int64
		if db.Model(&storage.Downstream{}).Count(&count).Error != nil || count != 0 {
			return "key_impact_unknown"
		}
	}
	return ""
}
