package storage

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestFinishRelayKeySQLiteConcurrentWrite(t *testing.T) {
	tests := []struct {
		name        string
		withBinding bool
		editBinding bool
		otherFinish bool
		failAudit   bool
	}{
		{name: "receipt without existing binding"},
		{name: "receipt and binding", withBinding: true},
		{name: "concurrent finish retains first receipt", withBinding: true, otherFinish: true},
		{name: "concurrent binding changes are retained", withBinding: true, editBinding: true},
		{name: "audit failure rolls back the finish", withBinding: true, failAudit: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const actor = "newapi:1"
			const channelID = 17
			path := filepath.Join(t.TempDir(), "relay-key.db")
			db := openRelayKeySQLiteTestDB(t, path)
			require.NoError(t, AutoMigrate(db))
			writer := openRelayKeySQLiteTestDB(t, path)
			parent := Downstream{Name: "test downstream", Enabled: true}
			require.NoError(t, db.Create(&parent).Error)
			account := Channel{
				Name: "test upstream", Type: ChannelTypeNewAPI, SiteURL: "https://relay.example.test",
				CredentialMode: CredentialModePassword,
			}
			require.NoError(t, db.Create(&account).Error)
			expires := time.Now().UTC().Add(time.Hour)
			candidate := NativeKeyInventory{
				ChannelID: account.ID, KeyID: 42, Epoch: "test-epoch", Fingerprint: "test-fingerprint",
				AccountVersion: NativeAccountVersion(&account), MetadataReady: true, ValidUntil: expires,
				KeyName: "new key", GroupName: "test group", Ratio: 0.5,
			}
			require.NoError(t, db.Create(&candidate).Error)
			command := nativedata.RelayKeyCommand{
				CommandID: "finish-command", ChannelID: channelID, CandidateID: candidate.ID,
				UpstreamChannelID: account.ID, UpstreamKeyID: candidate.KeyID,
				InventoryVersion: NativeRelayInventoryVersion(candidate), Epoch: candidate.Epoch,
				Endpoint: account.SiteURL, ExpiresAt: expires,
			}
			binding := DownstreamKeyBinding{
				DownstreamID: parent.ID, DownstreamChannelID: channelID, DownstreamChannelName: "test channel",
				DownstreamGroups: "test-downstream-group", DownstreamPriority: 1, DownstreamWeight: 2,
				UpstreamChannelID: account.ID, UpstreamChannelName: account.Name,
				UpstreamKeyID: 41, UpstreamKeyName: "old key", UpstreamKeyStatus: "unknown",
			}
			if tt.withBinding {
				require.NoError(t, db.Create(&binding).Error)
				command.BindingVersion = NativeRelayBindingVersion(binding)
			}
			raw, err := json.Marshal(command)
			require.NoError(t, err)
			body := string(raw)
			repo := NewNativeKeys(db)
			require.NoError(t, repo.ReserveRelayKey(t.Context(), parent.ID, actor, body, command))
			if tt.failAudit {
				// FAIL leaves earlier statement changes for the transaction rollback.
				require.NoError(t, db.Exec(`
					CREATE TRIGGER reject_relay_finish_audit AFTER INSERT ON auth_audit_logs
					WHEN NEW.action = 'native.relay_key.replace'
					BEGIN SELECT RAISE(FAIL, 'relay finish audit rejected by test'); END
				`).Error)
			}

			result := nativedata.RelayKeyResult{CommandID: command.CommandID, Committed: true, Verified: true, Revision: 3}
			firstResult := result
			firstResult.Revision = 2
			parentReads := 0
			require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:relay-finish-concurrent-write", func(tx *gorm.DB) {
				if tx.Statement.Table != parent.TableName() || tx.Error != nil {
					return
				}
				parentReads++
				if parentReads != 1 {
					return
				}
				// Commit on a separate connection after Finish reads its first WAL snapshot.
				switch {
				case tt.otherFinish:
					require.NoError(t, NewNativeKeys(writer).FinishRelayKey(t.Context(), parent.ID, actor, body, command, &firstResult))
				case tt.editBinding:
					require.NoError(t, writer.Model(&binding).Update("downstream_priority", 9).Error)
				default:
					require.NoError(t, writer.Create(&Downstream{Name: "unrelated downstream"}).Error)
				}
			}))

			err = repo.FinishRelayKey(t.Context(), parent.ID, actor, body, command, &result)
			require.Equal(t, 2, parentReads, "finish must recheck the parent in a fresh transaction")
			var records []ExternalAPIIdempotencyRecord
			require.NoError(t, db.Find(&records).Error)
			require.Len(t, records, 1)
			saved, receiptErr := repo.RelayKeyReceipt(t.Context(), parent.ID, actor, body, command)
			require.NoError(t, receiptErr)
			require.NotNil(t, saved)
			var bindings []DownstreamKeyBinding
			require.NoError(t, db.Find(&bindings).Error)
			var audits []AuthAuditLog
			require.NoError(t, db.Find(&audits).Error)

			if tt.failAudit {
				require.ErrorContains(t, err, "relay finish audit rejected by test")
				require.Equal(t, 202, records[0].Status)
				require.Nil(t, saved.Result)
				require.Empty(t, audits)
				require.Len(t, bindings, 1)
				require.Equal(t, command.BindingVersion, NativeRelayBindingVersion(bindings[0]))
				return
			}
			if tt.editBinding {
				require.EqualError(t, err, "旧绑定已被其他操作修改，原命令尚未完成")
				require.Equal(t, 202, records[0].Status)
				require.Nil(t, saved.Result)
				require.Empty(t, audits)
				require.Len(t, bindings, 1)
				require.Equal(t, binding.UpstreamKeyID, bindings[0].UpstreamKeyID)
				require.Equal(t, 9, bindings[0].DownstreamPriority)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 200, records[0].Status)
			if tt.otherFinish {
				require.Equal(t, &firstResult, saved.Result)
			} else {
				require.Equal(t, &result, saved.Result)
			}
			require.Len(t, audits, 1)
			require.Equal(t, actor, audits[0].ActorUsername)
			require.Equal(t, "native.relay_key.replace", audits[0].Action)
			require.Equal(t, "committed", audits[0].Result)
			require.Contains(t, audits[0].DetailJSON, command.CommandID)
			if tt.withBinding {
				require.Len(t, bindings, 1)
				require.Equal(t, binding.ID, bindings[0].ID)
				require.Equal(t, candidate.KeyID, bindings[0].UpstreamKeyID)
				require.Equal(t, candidate.KeyName, bindings[0].UpstreamKeyName)
				require.Equal(t, candidate.GroupName, bindings[0].UpstreamKeyGroup)
				require.Equal(t, candidate.Ratio, bindings[0].UpstreamRatio)
				require.Equal(t, binding.DownstreamGroups, bindings[0].DownstreamGroups)
				require.Equal(t, binding.DownstreamPriority, bindings[0].DownstreamPriority)
			} else {
				require.Empty(t, bindings)
			}
		})
	}
}
