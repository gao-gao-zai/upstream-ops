package storage

import (
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/stretchr/testify/require"
)

func TestNativeHourIsolation(t *testing.T) {
	db := openTestDB(t)
	a := requestTestAssociation()
	b := a
	b.ChannelID, b.UpstreamChannelID, b.Fingerprint, b.Reason = 11, 8, strings.Repeat("d", 64), "manual_matched"
	foreign := a
	foreign.DownstreamID, foreign.UpstreamChannelID = 2, 8
	require.NoError(t, db.Create(&[]NativeKeyAssociation{a, b, foreign}).Error)
	repo := NewNativeKeys(db)
	at := a.ValidFrom.Add(time.Second).In(time.FixedZone("UTC+8", 8*3600))
	check := func(logs []nativedata.Log, want map[int64]bool) {
		t.Helper()
		owners, err := repo.RequestAssociations(t.Context(), 1, logs)
		require.NoError(t, err)
		got, err := repo.IsolatedRequestCosts(t.Context(), 1, logs, owners)
		require.NoError(t, err)
		require.Equal(t, len(want), len(got))
		for id := range want {
			require.True(t, got[id])
		}
	}
	unknown := a
	unknown.ChannelID = 42 // no historical association for this channel
	logs := []nativedata.Log{requestTestLog(1, a, at), requestTestLog(2, b, at), requestTestLog(3, unknown, at)}
	check(logs, map[int64]bool{2: true})
	// Even an exact inventory match cannot promote exclusion evidence.
	scoped := requestTestLog(21, a, at)
	scoped.RelayKeyIdentity.Scope = "exclude_only"
	scoped.ExclusionIdentity, scoped.RelayKeyIdentity = scoped.RelayKeyIdentity, nil
	owners, err := repo.RequestAssociations(t.Context(), 1, []nativedata.Log{scoped})
	require.NoError(t, err)
	require.Empty(t, owners)
	check([]nativedata.Log{logs[0], logs[1], scoped}, map[int64]bool{2: true})
	scoped.ExclusionIdentity.Fingerprint = strings.Repeat("f", 64)
	check([]nativedata.Log{logs[0], logs[1], scoped}, map[int64]bool{2: true})
	scoped.ExclusionIdentity.AliasFingerprint = ""
	check([]nativedata.Log{logs[0], logs[1], scoped}, nil)
	scoped.ExclusionIdentity.AliasFingerprint = a.Fingerprint
	scoped.ExclusionIdentity.Scope = "future"
	check([]nativedata.Log{logs[0], logs[1], scoped}, nil)
	check([]nativedata.Log{logs[2], logs[0], logs[1]}, map[int64]bool{2: true})
	other := unknown
	other.Fingerprint = b.Fingerprint
	check(append(logs, requestTestLog(4, other, at)), nil)
	bad := requestTestLog(5, other, at)
	bad.RelayKeyIdentity = nil
	check(append(logs, bad), nil)
	bad = requestTestLog(6, unknown, at)
	bad.RelayKeyIdentity.Epoch = strings.Repeat("f", 64)
	check(append(logs, bad), nil)
	bad = requestTestLog(7, unknown, at)
	bad.RelayKeyIdentity.ChannelID++
	check(append(logs, bad), nil)
	bad = requestTestLog(8, unknown, at)
	bad.CreatedAt--
	check(append(logs, bad), nil)
	// Another channel using B's key with a different credential is not in
	// the request list. The proof must still see this conflicting interval.
	alias := b
	alias.ChannelID, alias.Fingerprint = 12, strings.Repeat("e", 64)
	require.NoError(t, db.Create(&alias).Error)
	check(logs, nil)
}

func TestIsolationFollowsSelectionTimeAcrossRotation(t *testing.T) {
	db := openTestDB(t)
	a := requestTestAssociation()
	cut := a.ValidFrom.Add(time.Hour)
	until := cut.Add(time.Hour)
	a.RetiredAt = &cut
	next := a
	next.ValidFrom, next.RetiredAt, next.ValidUntil = cut, nil, &until
	next.Fingerprint = strings.Repeat("f", 64)
	require.NoError(t, db.Create(&[]NativeKeyAssociation{a, next}).Error)
	unknown := a
	unknown.ChannelID++
	repo := NewNativeKeys(db)
	for _, tc := range []struct {
		at   time.Time
		want bool
	}{
		{a.ValidFrom.Add(-time.Second), false},
		{cut.Add(-time.Millisecond), false},
		{cut, true},
		{cut.Add(time.Second), true},
	} {
		logs := []nativedata.Log{requestTestLog(1, next, cut), requestTestLog(2, unknown, tc.at)}
		logs[1].CreatedAt = cut.Unix() + 2
		owners, err := repo.RequestAssociations(t.Context(), 1, logs)
		require.NoError(t, err)
		got, err := repo.IsolatedRequestCosts(t.Context(), 1, logs, owners)
		require.NoError(t, err)
		require.Equal(t, tc.want, got[1])
		require.False(t, got[2])
	}
}

func TestIsolationRequiresUninterruptedProof(t *testing.T) {
	row := requestTestAssociation()
	confirmed := requestTestLog(1, row, row.ValidFrom).RelayKeyIdentity
	cut := row.ValidFrom.Add(time.Minute)
	u := unknownSelections{epoch: row.Epoch, fingerprints: map[string]bool{strings.Repeat("e", 64): true},
		first: cut.Add(-time.Second), last: cut.Add(time.Second)}
	next := row
	row.RetiredAt, next.ValidFrom = &cut, cut
	require.True(t, u.excludes([]NativeKeyAssociation{row, next}, confirmed))
	next.ValidFrom = cut.Add(time.Nanosecond)
	require.False(t, u.excludes([]NativeKeyAssociation{row, next}, confirmed))
	next.ValidFrom = cut
	next.Fingerprint = strings.Repeat("d", 64)
	require.False(t, u.excludes([]NativeKeyAssociation{row, next}, confirmed))
	next.Fingerprint = "invalid"
	next.ValidFrom = u.first
	require.False(t, u.excludes([]NativeKeyAssociation{next}, confirmed))
}
