package storage

import (
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func requestTestAssociation() NativeKeyAssociation {
	start := time.Date(2026, 4, 5, 6, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	return NativeKeyAssociation{
		DownstreamID: 1, ChannelID: 10, UpstreamChannelID: 7, UpstreamKeyID: 1,
		Epoch: strings.Repeat("a", 64), Fingerprint: strings.Repeat("b", 64),
		CredentialVersion: strings.Repeat("c", 64), Active: true, Reason: "matched",
		ValidFrom: start, ValidUntil: &end,
	}
}

func requestTestLog(id int64, row NativeKeyAssociation, at time.Time) nativedata.Log {
	return nativedata.Log{
		ID: id, ChannelID: row.ChannelID, CreatedAt: at.Unix(),
		RelayKeyIdentity: &nativedata.RelayKeyIdentity{
			ChannelID: row.ChannelID, SelectedAt: at, Epoch: row.Epoch,
			Fingerprint: row.Fingerprint, AliasFingerprint: row.Fingerprint, CredentialVersion: row.CredentialVersion,
		},
	}
}

func TestRequestAssociationsRotationAndScope(t *testing.T) {
	db := openTestDB(t)
	old := requestTestAssociation()
	change := old.ValidFrom.Add(time.Minute)
	next := old
	old.RetiredAt = &change
	next.ValidFrom, next.UpstreamChannelID, next.Reason = change, 8, "manual_matched"
	next.Fingerprint, next.CredentialVersion = strings.Repeat("d", 64), strings.Repeat("e", 64)

	// A shared fingerprint and a provider-local key ID do not imply the same account.
	shared, foreign := next, next
	shared.ChannelID, shared.UpstreamChannelID = 11, 9
	foreign.DownstreamID, foreign.UpstreamChannelID = 2, 10
	rows := []NativeKeyAssociation{old, next, shared, foreign}
	require.NoError(t, db.Create(&rows).Error)

	before := change.Add(-time.Millisecond)
	inFlight := requestTestLog(1, old, before)
	inFlight.CreatedAt = change.Add(time.Minute).Unix()
	staleVersion, wrongKey, wrongEpoch := next, next, next
	staleVersion.CredentialVersion = old.CredentialVersion
	wrongKey.Fingerprint = old.Fingerprint
	wrongEpoch.Epoch = strings.Repeat("f", 64)
	logs := []nativedata.Log{
		requestTestLog(2, next, change), inFlight,
		requestTestLog(3, shared, change),
		requestTestLog(4, old, old.ValidFrom),
		requestTestLog(5, old, change),
		requestTestLog(6, next, before),
		requestTestLog(7, next, *next.ValidUntil),
		requestTestLog(8, staleVersion, change),
		requestTestLog(9, wrongKey, change),
		requestTestLog(10, wrongEpoch, change),
	}

	got, err := NewNativeKeys(db).RequestAssociations(t.Context(), 1, logs)
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.Equal(t, rows[0].ID, got[1].ID)
	require.Equal(t, rows[1].ID, got[2].ID)
	require.Equal(t, rows[2].ID, got[3].ID)
	require.Equal(t, rows[0].ID, got[4].ID)
}

func TestRequestAssociationsRequireOneEligibleObservation(t *testing.T) {
	db := openTestDB(t)
	owner := requestTestAssociation()
	other := owner
	other.UpstreamChannelID = 8
	other.ValidFrom = owner.ValidFrom.Add(time.Minute)
	inactive, unknown, noAccount, noKey, noExpiry := owner, owner, owner, owner, owner
	inactive.Active = false
	unknown.Reason = "ambiguous"
	noAccount.UpstreamChannelID = 0
	noKey.UpstreamKeyID = 0
	noExpiry.ValidUntil = nil
	rows := []NativeKeyAssociation{owner, other, inactive, unknown, noAccount, noKey, noExpiry}
	require.NoError(t, db.Create(&rows).Error)
	logs := []nativedata.Log{
		requestTestLog(1, owner, owner.ValidFrom),
		requestTestLog(2, owner, other.ValidFrom),
	}
	got, err := NewNativeKeys(db).RequestAssociations(t.Context(), 1, logs)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, rows[0].ID, got[1].ID)
}

func TestRequestAssociationsIgnoreInvalidEvidenceBeforeQuery(t *testing.T) {
	repo := NewNativeKeys(openTestDB(t))
	queries := 0
	require.NoError(t, repo.db.Callback().Query().Before("gorm:query").Register("test:request-reads", func(*gorm.DB) { queries++ }))
	row := requestTestAssociation()
	var logs []nativedata.Log
	for i := range 7 {
		logs = append(logs, requestTestLog(int64(i), row, row.ValidFrom))
	}
	// The first entry has a zero log ID.
	logs[1].RelayKeyIdentity = nil
	logs[2].ChannelID++
	logs[3].CreatedAt--
	logs[4].RelayKeyIdentity.Fingerprint = strings.Repeat("A", 64)
	logs[5].RelayKeyIdentity.Epoch = "aa"
	logs[6].RelayKeyIdentity.CredentialVersion = strings.Repeat("z", 64)
	got, err := repo.RequestAssociations(t.Context(), 1, logs)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
	require.Zero(t, queries)
}

func TestRequestAssociationsIntervalLimitAcrossBatches(t *testing.T) {
	db := openTestDB(t)
	row := requestTestAssociation()
	logs := make([]nativedata.Log, 101)
	for i := range logs {
		row.ChannelID = int64(i + 1)
		logs[i] = requestTestLog(row.ChannelID, row, row.ValidFrom)
	}
	// The only matching row is in the second batch. Unmatched intervals in
	// the first batch still count against the window's read limit.
	filler := row
	filler.ChannelID, filler.Fingerprint = 1, strings.Repeat("f", 64)
	rows := make([]NativeKeyAssociation, 9999)
	for i := range rows {
		rows[i] = filler
	}
	require.NoError(t, db.CreateInBatches(rows, 100).Error)
	require.NoError(t, db.Create(&row).Error)
	repo := NewNativeKeys(db)
	queries := 0
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:request-batches", func(*gorm.DB) { queries++ }))
	got, err := repo.RequestAssociations(t.Context(), 1, logs)
	require.Equal(t, 2, queries)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, row.ID, got[101].ID)

	require.NoError(t, db.Create(&filler).Error)
	got, err = repo.RequestAssociations(t.Context(), 1, logs)
	require.EqualError(t, err, "原生归属区间过多，请缩短结算窗口")
	require.Nil(t, got)
}
