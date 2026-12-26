package downstream

import (
	"math"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

// A legacy binding may veto a match but must never supply missing evidence
// or disambiguate two candidates. No slot is returned to routing or controls.
func (v nativeKeyInventoryView) resolveCostOnly(match nativedata.ChannelKeyMatches, epoch string, ch *RemoteChannel, now time.Time) nativeKeyDecision {
	reject := func(reason string) nativeKeyDecision {
		return nativeKeyDecision{status: reason, rows: []storage.NativeKeyAssociation{{Epoch: epoch, SourceVersion: match.SourceVersion, Reason: reason}}}
	}
	switch match.Reason {
	case "unsupported_provider", "cost_inventory_missing", "cost_candidate_conflict", "cost_endpoint_unverified",
		"cost_custom_headers", "cost_channel_inactive", "cost_credential_unverified":
		return reject(match.Reason)
	case nativedata.CostOnly:
	default:
		return reject("cost_credential_unverified")
	}
	if ch.Status != 1 || match.ChannelID != ch.ID || match.CostChannelType != ch.Type || match.CostCandidateID == 0 || len(match.Keys) != 0 ||
		match.SingleKey || len(match.CompatibleCandidateIDs) != 0 || !nativeConfigurationVersionValid(match.CredentialVersion) {
		return reject("cost_credential_unverified")
	}
	item, ok := v.byID[match.CostCandidateID]
	account := v.accounts[item.ChannelID]
	if !ok || account == nil || item.ID != match.CostCandidateID || item.ChannelID == 0 || item.KeyID <= 0 ||
		account.ID != item.ChannelID || (account.Type != storage.ChannelTypeNewAPI && account.Type != storage.ChannelTypeSub2API) ||
		item.Epoch != epoch || !item.MetadataReady || !item.ValidUntil.After(now) || item.ObservedAt.IsZero() || item.ObservedAt.After(now) ||
		!nativeConfigurationVersionValid(item.Fingerprint) || item.AccountVersion != storage.NativeAccountVersion(account) ||
		strings.TrimSpace(item.GroupName) == "" || !(item.Ratio > 0) || math.IsInf(item.Ratio, 0) {
		return reject("cost_inventory_missing")
	}
	if !strings.HasPrefix(match.Endpoint, "https://") || !storage.NativeRelayEndpointAllowed(account, match.Endpoint) {
		return reject("cost_endpoint_unverified")
	}
	for id, other := range v.byID {
		if id != item.ID && other.Fingerprint == item.Fingerprint {
			return reject("cost_candidate_conflict")
		}
	}
	if b := ch.Binding; b != nil && (b.DownstreamChannelID != ch.ID || b.UpstreamChannelID != item.ChannelID ||
		b.UpstreamKeyID != item.KeyID || b.UpstreamKeyGroup != item.GroupName || b.UpstreamRatio != item.Ratio ||
		b.UpstreamRatioOverride != nil || b.UpstreamRatioOverrideBase != nil || b.UpstreamRatioOverrideMode != "") {
		return reject("cost_binding_conflict")
	}
	// Keep the exact supplier account version for the later bill read.
	// CredentialVersion independently identifies the gateway deployment.
	row := storage.NativeKeyAssociation{
		Epoch: epoch, Fingerprint: item.Fingerprint, SourceVersion: item.AccountVersion, CredentialVersion: match.CredentialVersion,
		Active: true, Reason: nativedata.CostOnly, ValidUntil: &item.ValidUntil,
		UpstreamChannelID: item.ChannelID, UpstreamKeyID: item.KeyID, UpstreamChannelName: account.Name, UpstreamKeyName: item.KeyName,
		GroupName: item.GroupName, Ratio: item.Ratio, RechargeMultiplier: account.RechargeMultiplier, RechargeMode: account.RechargeMultiplierMode,
	}
	return nativeKeyDecision{status: nativedata.CostOnly, rows: []storage.NativeKeyAssociation{row}}
}
