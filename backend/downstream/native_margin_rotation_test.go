package downstream

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Both requests finish after the rotation. Settlement must use selection time
// and the observed credential, even when the current binding looks plausible.
func exerciseMarginAcrossKeyRotation(t *testing.T, db *gorm.DB) {
	t.Helper()
	cut := time.Unix(1700000000, 0).UTC()
	until := cut.Add(time.Hour)
	old := storage.NativeKeyAssociation{
		DownstreamID: 1, ChannelID: 42, Active: true, Reason: "matched",
		Epoch: strings.Repeat("a", 64), Fingerprint: strings.Repeat("b", 64),
		CredentialVersion: strings.Repeat("c", 64), SourceVersion: strings.Repeat("d", 64),
		UpstreamChannelID: 7, UpstreamKeyID: 8, Ratio: 2, GroupName: "g",
		ValidFrom: cut.Add(-time.Hour), RetiredAt: &cut, ValidUntil: &until,
	}
	current := old
	current.ValidFrom, current.RetiredAt = cut, nil
	current.Fingerprint, current.CredentialVersion = strings.Repeat("e", 64), strings.Repeat("f", 64)
	current.UpstreamChannelID, current.UpstreamKeyID, current.Ratio = 9, 10, 3
	require.NoError(t, db.Create(&[]storage.NativeKeyAssociation{old, current}).Error)

	request := func(id int64, owner storage.NativeKeyAssociation, selected time.Time) nativedata.Log {
		return nativedata.Log{
			ID: id, Type: 2, UserID: 2, ChannelID: owner.ChannelID, CreatedAt: cut.Unix() + 2, Quota: 100,
			RelayKeyIdentity: &nativedata.RelayKeyIdentity{
				ChannelID: owner.ChannelID, SelectedAt: selected, Epoch: owner.Epoch,
				Fingerprint: owner.Fingerprint, AliasFingerprint: owner.Fingerprint, CredentialVersion: owner.CredentialVersion,
			},
		}
	}
	missing := request(4, current, cut)
	missing.RelayKeyIdentity = nil
	service := NewService(storage.NewDownstreams(db), nil)
	service.nativeID = 1
	service.SetNativeKeyRepository(storage.NewNativeKeys(db))
	service.native = &nativeReaderFixture{logRows: []nativedata.Log{
		request(1, old, cut.Add(-time.Millisecond)), request(2, current, cut),
		request(3, old, cut), missing,
	}}
	logs, err := service.MarginLogs(context.Background(), cut.Add(-time.Second), cut.Add(3*time.Second))
	require.NoError(t, err)
	require.Len(t, logs, 4)
	byID := make(map[int64]*storage.DownstreamKeyBinding)
	for _, log := range logs {
		byID[log.ID] = log.NativeBinding
		if log.ID <= 2 {
			require.NotEmpty(t, log.NativeAuditBasis)
		}
	}
	require.Contains(t, byID, int64(3))
	require.Contains(t, byID, int64(4))
	for id, owner := range map[int64]storage.NativeKeyAssociation{1: old, 2: current} {
		require.NotNil(t, byID[id])
		require.Equal(t, owner.UpstreamChannelID, byID[id].UpstreamChannelID)
		require.Equal(t, owner.UpstreamKeyID, byID[id].UpstreamKeyID)
		require.Equal(t, owner.Ratio, byID[id].UpstreamRatio)
	}
	require.Nil(t, byID[3], "retired credential at the exclusive boundary")
	require.Nil(t, byID[4], "missing request evidence")
	for _, log := range logs {
		require.False(t, log.NativeCostIsolated, "one missing identity must prevent a negative proof")
	}
	// The known request uses the new key. The unknown one selected a
	// different credential at the exact retirement boundary.
	missing.CreatedAt = cut.Unix() + 3 // end is exclusive, even when returned by the host
	service.native = &nativeReaderFixture{logRows: []nativedata.Log{
		request(2, current, cut), request(3, old, cut), missing,
	}}
	logs, err = service.MarginLogs(context.Background(), cut.Add(-time.Second), cut.Add(3*time.Second))
	require.NoError(t, err)
	require.Len(t, logs, 2)
	require.True(t, logs[0].NativeCostIsolated)
	require.False(t, logs[1].NativeCostIsolated)
	require.Nil(t, logs[1].NativeBinding)
	cross := request(5, current, cut)
	cross.CreatedAt = cut.Add(time.Hour).Unix()
	service.native = &nativeReaderFixture{logRows: []nativedata.Log{request(2, current, cut), cross, request(1, old, cut.Add(-time.Millisecond))}}
	logs, err = service.MarginLogs(context.Background(), cut.Add(-time.Second), cut.Add(2*time.Hour))
	require.NoError(t, err)
	require.Len(t, logs, 3)
	for _, log := range logs {
		if log.ID == 1 {
			require.NotEmpty(t, log.NativeAuditBasis)
		} else {
			require.Empty(t, log.NativeAuditBasis)
		}
		require.NotNil(t, log.NativeBinding)
	}
	missing.ID, missing.CreatedAt = 2, cut.Unix()+2
	service.native = &nativeReaderFixture{logRows: []nativedata.Log{request(2, current, cut), missing}}
	logs, err = service.MarginLogs(context.Background(), cut.Add(-time.Second), cut.Add(3*time.Second))
	require.ErrorContains(t, err, "ID 无效或重复")
	require.Nil(t, logs)
}
