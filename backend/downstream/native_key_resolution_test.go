package downstream

import (
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func TestNativeKeyDecisionLegacyBinding(t *testing.T) {
	view := nativeKeyInventoryView{
		byID: map[uint]storage.NativeKeyInventory{
			1: {ID: 1, ChannelID: 7, KeyID: 10, Fingerprint: "same"},
			2: {ID: 2, ChannelID: 8, KeyID: 10, Fingerprint: "same"},
			3: {ID: 3, ChannelID: 7, KeyID: 11, Fingerprint: "new"},
		},
		accounts: map[uint]*storage.Channel{7: {Name: "alpha"}, 8: {Name: "beta"}},
	}
	legacy := storage.DownstreamKeyBinding{UpstreamChannelID: 7, UpstreamKeyID: 10, UpstreamRatio: 9}
	const relay = "https://relay.example"
	for _, tc := range []struct {
		name, endpoint, reason string
		key                    nativedata.KeyMatch
		wantReason             string
		wantKey                int64
	}{
		{"different relay origin", relay, "", nativedata.KeyMatch{Reason: "inventory_missing", Fingerprint: "same"}, "matched", 10},
		{"invalid relay", "", "", nativedata.KeyMatch{Reason: "inventory_missing", Fingerprint: "same"}, "inventory_missing", 0},
		{"channel rejected", relay, "unsupported", nativedata.KeyMatch{Reason: "inventory_missing", Fingerprint: "same"}, "inventory_missing", 0},
		{"rotated key cannot be inferred", relay, "", nativedata.KeyMatch{Reason: "inventory_missing", Fingerprint: "new"}, "inventory_missing", 0},
		{"rotated key has direct evidence", relay, "", nativedata.KeyMatch{Reason: "matched", CandidateID: 3, Fingerprint: "new"}, "matched", 11},
		{"unique exact conflict", relay, "", nativedata.KeyMatch{Reason: "candidate_conflict", CandidateIDs: []uint{2, 1}, Fingerprint: "same"}, "matched", 10},
		{"wrong account or key", relay, "", nativedata.KeyMatch{Reason: "candidate_conflict", CandidateIDs: []uint{2, 3}, Fingerprint: "same"}, "candidate_conflict", 0},
		{"wrong fingerprint", relay, "", nativedata.KeyMatch{Reason: "candidate_conflict", CandidateIDs: []uint{1, 2}, Fingerprint: "new"}, "candidate_conflict", 0},
		{"duplicate identity", relay, "", nativedata.KeyMatch{Reason: "candidate_conflict", CandidateIDs: []uint{1, 1}, Fingerprint: "same"}, "candidate_conflict", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding := legacy
			match := nativedata.ChannelKeyMatches{SourceVersion: strings.Repeat("a", 64), Endpoint: tc.endpoint, Reason: tc.reason, Keys: []nativedata.KeyMatch{tc.key}}
			require.NoError(t, view.validate(match))
			decision := view.resolve(match, "epoch", &binding, nil)
			require.Equal(t, tc.key, match.Keys[0])
			require.Equal(t, legacy, binding)
			require.Equal(t, "manual_binding", decision.status)
			visible, cost := nativeAssociationViews(decision.status, decision.rows)
			require.NotNil(t, visible)
			require.Empty(t, visible)
			require.Len(t, cost, 1)
			require.Equal(t, tc.wantReason, cost[0].Reason)
			require.Equal(t, tc.wantKey, cost[0].UpstreamKeyID)
			if tc.wantKey != 0 {
				require.EqualValues(t, 7, cost[0].UpstreamChannelID)
			}
		})
	}
}

func TestNativeKeyDecisionManualConfirmation(t *testing.T) {
	item := storage.NativeKeyInventory{ID: 1, ChannelID: 7, KeyID: 10, Fingerprint: "current", Epoch: "epoch", Ratio: 1, GroupName: "g", ValidUntil: time.Unix(100, 0)}
	source := strings.Repeat("a", 64)
	old := storage.NativeKeyAssociation{Reason: "manual_matched", Epoch: item.Epoch, Fingerprint: item.Fingerprint, UpstreamChannelID: 7, UpstreamKeyID: 10, SourceVersion: manualAssociationVersion(source, item)}
	for _, tc := range []struct {
		name   string
		change func(*storage.NativeKeyInventory, *nativedata.ChannelKeyMatches)
		keep   bool
	}{
		{"renewed identical inventory", func(i *storage.NativeKeyInventory, _ *nativedata.ChannelKeyMatches) {
			i.ValidUntil = i.ValidUntil.Add(time.Hour)
		}, true},
		{"rotated key", func(i *storage.NativeKeyInventory, m *nativedata.ChannelKeyMatches) {
			i.Fingerprint = "rotated"
			m.Keys[0].Fingerprint = i.Fingerprint
		}, false},
		{"different epoch", func(i *storage.NativeKeyInventory, _ *nativedata.ChannelKeyMatches) { i.Epoch = "changed" }, false},
		{"changed ratio", func(i *storage.NativeKeyInventory, _ *nativedata.ChannelKeyMatches) { i.Ratio = 2 }, false},
		{"changed group", func(i *storage.NativeKeyInventory, _ *nativedata.ChannelKeyMatches) { i.GroupName = "other" }, false},
		{"changed account", func(i *storage.NativeKeyInventory, _ *nativedata.ChannelKeyMatches) { i.AccountVersion = "changed" }, false},
		{"changed source", func(_ *storage.NativeKeyInventory, m *nativedata.ChannelKeyMatches) {
			m.SourceVersion = strings.Repeat("b", 64)
		}, false},
		{"no longer a candidate", func(_ *storage.NativeKeyInventory, m *nativedata.ChannelKeyMatches) {
			m.Keys[0].CandidateIDs = []uint{2, 3}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := item
			match := nativedata.ChannelKeyMatches{SourceVersion: source, Keys: []nativedata.KeyMatch{{Reason: "candidate_conflict", Active: true, Fingerprint: item.Fingerprint, CandidateIDs: []uint{2, 1}}}}
			tc.change(&candidate, &match)
			view := nativeKeyInventoryView{byID: map[uint]storage.NativeKeyInventory{1: candidate}, accounts: map[uint]*storage.Channel{7: {Name: "alpha"}}}
			current := []storage.NativeKeyAssociation{old}
			decision := view.resolve(match, candidate.Epoch, nil, current)
			require.Equal(t, old, current[0])
			require.Len(t, decision.rows, 1)
			row := decision.rows[0]
			if !tc.keep {
				require.Equal(t, "pending", decision.status)
				require.Equal(t, "candidate_conflict", row.Reason)
				require.Zero(t, row.UpstreamKeyID)
				return
			}
			require.Equal(t, "matched", decision.status)
			require.Equal(t, old.SourceVersion, row.SourceVersion)
			require.Equal(t, &candidate.ValidUntil, row.ValidUntil)
			visible, cost := nativeAssociationViews(decision.status, decision.rows)
			require.True(t, visible[0].Manual)
			require.Equal(t, "matched", cost[0].Reason)
			require.Equal(t, "manual_matched", decision.rows[0].Reason)
		})
	}
}

func TestNativeOwnerStatus(t *testing.T) {
	type row = storage.NativeKeyAssociation
	first := row{Active: true, Reason: "matched", UpstreamChannelID: 7, UpstreamKeyID: 11, GroupName: "a", Ratio: 1}
	second := row{Active: true, Reason: "manual_matched", UpstreamChannelID: 7, UpstreamKeyID: 12, GroupName: "a", Ratio: 1}
	account, group, ratio := second, second, second
	account.UpstreamChannelID, group.GroupName, ratio.Ratio = 8, "b", 2
	missing := row{Active: true, Reason: "inventory_missing"}
	for _, tc := range []struct {
		name, reason string
		rows         []row
		want         string
	}{
		{"shared owner", "", []row{first, second}, "matched"},
		{"inactive ignored", "", []row{first, {Reason: "candidate_conflict"}}, "matched"},
		{"all inactive", "", []row{{Reason: "matched"}}, "no_active_keys"},
		{"pending", "", []row{missing, first}, "pending"},
		{"channel reason", "unsupported", []row{missing}, "unsupported"},
		{"different account overrides pending", "", []row{missing, first, account}, "mixed"},
		{"different group", "", []row{first, group}, "mixed"},
		{"different ratio", "", []row{first, ratio, missing}, "mixed"},
	} {
		t.Run(tc.name, func(t *testing.T) { require.Equal(t, tc.want, nativeOwnerStatus(tc.reason, tc.rows)) })
	}
}

func TestNativeSharedBindingMetadata(t *testing.T) {
	group, other := int64(10), int64(20)
	first := &connector.APIKey{Status: "active", GroupID: &group, GroupDescription: "shared"}
	for _, tc := range []struct {
		name                        string
		second                      *connector.APIKey
		wantID                      *int64
		wantDescription, wantStatus string
	}{
		{"shared metadata", first, &group, "shared", "active"},
		{"different group ID", &connector.APIKey{Status: "active", GroupID: &other, GroupDescription: "shared"}, nil, "shared", "active"},
		{"different description and status", &connector.APIKey{Status: "disabled", GroupID: &group}, &group, "", "unknown"},
		{"missing metadata", nil, nil, "", "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding := newNativeBinding(1, &RemoteChannel{ID: 2}, storage.NativeKeyAssociation{UpstreamChannelID: 7, UpstreamKeyID: 11}, first)
			mergeNativeBindingKey(binding, storage.NativeKeyAssociation{UpstreamChannelID: 7, UpstreamKeyID: 12}, tc.second)
			require.Zero(t, binding.UpstreamKeyID)
			require.Equal(t, "多个 Key", binding.UpstreamKeyName)
			require.Equal(t, tc.wantID, binding.UpstreamGroupID)
			require.Equal(t, tc.wantDescription, binding.UpstreamGroupDescription)
			require.Equal(t, tc.wantStatus, binding.UpstreamKeyStatus)
		})
	}
}

func TestNativeKeyDecisionValidation(t *testing.T) {
	view := nativeKeyInventoryView{byID: map[uint]storage.NativeKeyInventory{1: {Fingerprint: "current"}}}
	source := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, version     string
		id                uint
		fingerprint, want string
	}{
		{"missing channel", "", 1, "current", "native channel changed during matching"},
		{"unknown candidate", source, 2, "current", "invalid native key candidate"},
		{"fingerprint mismatch", source, 1, "old", "invalid native key candidate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			match := nativedata.ChannelKeyMatches{SourceVersion: tc.version, Keys: []nativedata.KeyMatch{{Reason: "matched", CandidateID: tc.id, Fingerprint: tc.fingerprint}}}
			require.EqualError(t, view.validate(match), tc.want)
		})
	}
}

func TestNativeAutomaticKeyVersion(t *testing.T) {
	view := nativeKeyInventoryView{
		byID:     map[uint]storage.NativeKeyInventory{1: {ChannelID: 7, KeyID: 11, Fingerprint: "current"}},
		accounts: map[uint]*storage.Channel{7: {Name: "alpha"}},
	}
	match := nativedata.ChannelKeyMatches{SourceVersion: strings.Repeat("a", 64), CredentialVersion: strings.Repeat("c", 64), Keys: []nativedata.KeyMatch{{Reason: "matched", CandidateID: 1, Fingerprint: "current", Active: true}}}
	before := view.resolve(match, "epoch", nil, nil)
	match.SourceVersion = strings.Repeat("b", 64)
	after := view.resolve(match, "epoch", nil, before.rows)
	require.Equal(t, before.rows, after.rows)
	match.CredentialVersion = strings.Repeat("d", 64)
	rotated := view.resolve(match, "epoch", nil, before.rows)
	require.NotEqual(t, before.rows[0].SourceVersion, rotated.rows[0].SourceVersion)
	match.CredentialVersion = "malformed"
	fallback := view.resolve(match, "epoch", nil, nil)
	require.Empty(t, fallback.rows[0].CredentialVersion)
	match.SourceVersion = strings.Repeat("f", 64)
	require.NotEqual(t, fallback.rows[0].SourceVersion, view.resolve(match, "epoch", nil, nil).rows[0].SourceVersion)
	match.Keys = nil
	empty := view.resolve(match, "epoch", nil, nil)
	require.Equal(t, []storage.NativeKeyAssociation{{Epoch: "epoch", SourceVersion: match.SourceVersion, Reason: "no_active_keys"}}, empty.rows)
	require.Empty(t, view.resolve(match, "epoch", &storage.DownstreamKeyBinding{}, nil).rows)
}
