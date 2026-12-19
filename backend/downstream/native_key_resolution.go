package downstream

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
)

// Only fresh inventory for the current epoch and account configuration enters
// this view. Resolution never reads the repository or updates matcher results.
type nativeKeyInventoryView struct {
	byID     map[uint]storage.NativeKeyInventory
	accounts map[uint]*storage.Channel
}

type nativeKeyDecision struct {
	status string
	rows   []storage.NativeKeyAssociation
}

func (v nativeKeyInventoryView) validate(match nativedata.ChannelKeyMatches) error {
	// A missing channel also has an empty source version.
	if len(match.SourceVersion) != 64 {
		return errors.New("native channel changed during matching")
	}
	for _, key := range match.Keys {
		if key.Reason == "matched" {
			item, exists := v.byID[key.CandidateID]
			if !exists || item.Fingerprint != key.Fingerprint {
				return errors.New("invalid native key candidate")
			}
		}
	}
	return nil
}

func (v nativeKeyInventoryView) resolve(match nativedata.ChannelKeyMatches, epoch string, binding *storage.DownstreamKeyBinding, current []storage.NativeKeyAssociation) nativeKeyDecision {
	if binding != nil {
		match.Keys = slices.Clone(match.Keys)
		for i, key := range match.Keys {
			match.Keys[i] = v.disambiguate(key, binding, match)
		}
	}
	rows := v.associationRows(match, epoch, current)
	if binding != nil {
		return nativeKeyDecision{status: "manual_binding", rows: rows}
	}
	status := nativeOwnerStatus(match.Reason, rows)
	if len(rows) == 0 {
		rows = append(rows, storage.NativeKeyAssociation{Epoch: epoch, SourceVersion: match.SourceVersion, Reason: status})
	}
	return nativeKeyDecision{status: status, rows: rows}
}

// A legacy binding may identify an exact account/key across different relay
// and management origins. It cannot substitute an old key after rotation.
func (v nativeKeyInventoryView) disambiguate(key nativedata.KeyMatch, binding *storage.DownstreamKeyBinding, match nativedata.ChannelKeyMatches) nativedata.KeyMatch {
	bound := func(candidate storage.NativeKeyInventory) bool {
		return candidate.ChannelID == binding.UpstreamChannelID && candidate.KeyID == binding.UpstreamKeyID && candidate.Fingerprint == key.Fingerprint
	}
	switch key.Reason {
	case "inventory_missing":
		if match.Reason == "" && nativedata.RelayEndpoint(match.Endpoint) != "" {
			for id, candidate := range v.byID {
				if bound(candidate) {
					key.CandidateID, key.Reason = id, "matched"
					key.CandidateIDs = []uint{id}
					break
				}
			}
		}
	case "candidate_conflict":
		var selected uint
		for _, id := range key.CandidateIDs {
			if candidate, exists := v.byID[id]; exists && bound(candidate) {
				if selected != 0 {
					return key
				}
				selected = id
			}
		}
		if selected != 0 {
			key.CandidateID, key.Reason = selected, "matched"
		}
	}
	return key
}

// Routing can share an owner only when every active key agrees on account,
// ratio and group. Conflicting owners take precedence over missing evidence.
func nativeOwnerStatus(status string, rows []storage.NativeKeyAssociation) string {
	var owner uint
	var ratio float64
	var group string
	active := false
	for _, row := range rows {
		if !row.Active {
			continue
		}
		active = true
		if row.Reason != "matched" && row.Reason != "manual_matched" {
			if status == "" {
				status = "pending"
			}
			continue
		}
		if owner != 0 && (owner != row.UpstreamChannelID || ratio != row.Ratio || group != row.GroupName) {
			return "mixed"
		}
		owner, ratio, group = row.UpstreamChannelID, row.Ratio, row.GroupName
	}
	if status != "" {
		return status
	}
	if !active {
		return "no_active_keys"
	}
	return "matched"
}

func manualAssociationVersion(source string, item storage.NativeKeyInventory) string {
	// A fresh observation of identical metadata may extend its validity. An
	// identity, credential, group or ratio change requires a new confirmation.
	raw, _ := json.Marshal([]any{source, item.ID, item.ChannelID, item.KeyID, item.Epoch, item.Fingerprint, item.AccountVersion, item.KeyName, item.GroupName, item.Ratio})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (v nativeKeyInventoryView) associationRows(match nativedata.ChannelKeyMatches, epoch string, current []storage.NativeKeyAssociation) []storage.NativeKeyAssociation {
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
		item, ok := v.byID[key.CandidateID]
		manual := false
		if old, exists := manualRows[key.Fingerprint]; exists && (key.Reason == "matched" || key.Reason == "candidate_conflict") {
			ids := append([]uint{}, key.CandidateIDs...)
			if key.CandidateID != 0 && !slices.Contains(ids, key.CandidateID) {
				ids = append(ids, key.CandidateID)
			}
			for _, id := range ids {
				candidate, exists := v.byID[id]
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
			row.UpstreamChannelName = v.accounts[item.ChannelID].Name
			row.UpstreamKeyName = item.KeyName
			row.GroupName = item.GroupName
			row.Ratio = item.Ratio
			row.RechargeMultiplier = v.accounts[item.ChannelID].RechargeMultiplier
			row.RechargeMode = v.accounts[item.ChannelID].RechargeMultiplierMode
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

// Preserve both the stored manual evidence and the legacy public presentation.
func nativeAssociationViews(status string, stored []storage.NativeKeyAssociation) (visible, cost []storage.NativeKeyAssociation) {
	cost = stored
	if slices.ContainsFunc(stored, func(row storage.NativeKeyAssociation) bool { return row.Reason == "manual_matched" }) {
		cost = slices.Clone(stored)
		for i := range cost {
			if cost[i].Reason == "manual_matched" {
				cost[i].Manual = true
				cost[i].Reason = "matched"
			}
		}
	}
	if status == "manual_binding" {
		return []storage.NativeKeyAssociation{}, cost
	}
	return cost, cost
}

func nativeMetadataStatus(metadata *connector.APIKey) string {
	if metadata == nil {
		return "unknown"
	}
	return metadata.Status
}

func newNativeBinding(downstreamID uint, channel *RemoteChannel, row storage.NativeKeyAssociation, metadata *connector.APIKey) *storage.DownstreamKeyBinding {
	groups, _ := json.Marshal(channel.Groups)
	binding := &storage.DownstreamKeyBinding{
		DownstreamID: downstreamID, DownstreamChannelID: channel.ID, DownstreamChannelName: channel.Name,
		DownstreamGroups: string(groups), DownstreamPriority: channel.Priority, DownstreamWeight: channel.Weight,
		UpstreamChannelID: row.UpstreamChannelID, UpstreamChannelName: row.UpstreamChannelName,
		UpstreamKeyID: row.UpstreamKeyID, UpstreamKeyName: row.UpstreamKeyName, UpstreamKeyStatus: nativeMetadataStatus(metadata),
		UpstreamKeyGroup: row.GroupName, UpstreamRatio: row.Ratio,
	}
	if metadata != nil {
		binding.UpstreamGroupID = metadata.GroupID
		binding.UpstreamGroupDescription = metadata.GroupDescription
	}
	return binding
}

// Never expose an arbitrary first key to probes or usage tracking. Retain only
// metadata common to the keys of the shared account/group.
func mergeNativeBindingKey(binding *storage.DownstreamKeyBinding, row storage.NativeKeyAssociation, metadata *connector.APIKey) {
	if binding.UpstreamKeyID != row.UpstreamKeyID {
		binding.UpstreamKeyID = 0
		binding.UpstreamKeyName = "多个 Key"
		if metadata == nil || metadata.GroupDescription != binding.UpstreamGroupDescription {
			binding.UpstreamGroupDescription = ""
		}
		if metadata == nil || metadata.GroupID == nil || binding.UpstreamGroupID == nil || *metadata.GroupID != *binding.UpstreamGroupID {
			binding.UpstreamGroupID = nil
		}
	}
	if binding.UpstreamKeyStatus != nativeMetadataStatus(metadata) {
		binding.UpstreamKeyStatus = "unknown"
	}
}
