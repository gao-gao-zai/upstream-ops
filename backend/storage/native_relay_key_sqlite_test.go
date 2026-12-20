package storage

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/nativedata"
	gosqlite "github.com/glebarez/go-sqlite"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	sqlite3 "modernc.org/sqlite/lib"
)

func TestReserveRelayKeySQLiteConcurrentWrite(t *testing.T) {
	const actor = "newapi:1"
	const otherActor = "newapi:2"
	tests := []struct {
		name               string
		write              func(*gorm.DB, nativedata.RelayKeyCommand) error
		competingActor     string
		competingCommandID string
		want               string
		pending            bool
	}{
		{
			name:    "unrelated write",
			pending: true,
			write:   writeUnrelatedRelayKeySQLiteRow,
		},
		{
			name:           "same command reserved concurrently",
			competingActor: actor,
			want:           "原命令必须恢复，不能重复执行",
			pending:        true,
		},
		{
			name:               "different command on the same channel",
			competingActor:     actor,
			competingCommandID: "competing-command",
			want:               "该渠道存在待恢复命令",
			pending:            true,
		},
		{
			name:           "different actor on the same channel",
			competingActor: otherActor,
			want:           "该渠道存在待恢复命令",
			pending:        true,
		},
		{
			name: "candidate invalidated",
			write: func(db *gorm.DB, cmd nativedata.RelayKeyCommand) error {
				return NewNativeKeys(db).Invalidate(cmd.UpstreamChannelID, cmd.UpstreamKeyID)
			},
			want: "上游记录已变化",
		},
		{
			name: "key reserved for probes",
			write: func(db *gorm.DB, cmd nativedata.RelayKeyCommand) error {
				return db.Create(&HealthProbeKey{
					UpstreamChannelID: cmd.UpstreamChannelID,
					UpstreamKeyID:     cmd.UpstreamKeyID,
					Name:              "test probe key",
					Source:            "test",
					State:             "in_use",
				}).Error
			},
			want: "探测专用或已绑定其他渠道的 Key 不可使用",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, writer, downstreamID, command := setupRelayKeySQLiteTest(t)
			ctx := t.Context()
			body := relayKeySQLiteTestBody(t, command)

			winnerActor, winnerCommand, winnerBody := actor, command, body
			if tt.competingActor != "" {
				winnerActor = tt.competingActor
				if tt.competingCommandID != "" {
					winnerCommand.CommandID = tt.competingCommandID
				}
				if winnerActor != actor || winnerCommand.CommandID != command.CommandID {
					winnerBody = "\n" + relayKeySQLiteTestBody(t, winnerCommand)
				}
			}
			var inserts []int
			watchRelayKeySQLiteInserts(t, db, func() {
				if len(inserts) != 0 {
					return
				}
				// Commit after all checks have read the first WAL snapshot and before its INSERT.
				if tt.competingActor != "" {
					require.NoError(t, NewNativeKeys(writer).ReserveRelayKey(ctx, downstreamID, winnerActor, winnerBody, winnerCommand))
				} else {
					require.NoError(t, tt.write(writer, command))
				}
			}, func(code int) {
				inserts = append(inserts, code)
			})

			repo := NewNativeKeys(db)
			err := repo.ReserveRelayKey(ctx, downstreamID, actor, body, command)
			if tt.want == "" {
				require.NoError(t, err)
				require.Equal(t, []int{sqlite3.SQLITE_BUSY_SNAPSHOT, sqlite3.SQLITE_OK}, inserts)
			} else {
				require.EqualError(t, err, tt.want)
				require.Equal(t, []int{sqlite3.SQLITE_BUSY_SNAPSHOT}, inserts)
			}

			pendingBody, pending, err := repo.PendingRelayKey(ctx, downstreamID, command.ChannelID, winnerActor)
			require.NoError(t, err)
			require.Equal(t, tt.pending, pending)
			if !tt.pending {
				require.Empty(t, pendingBody)
				requireRelayKeySQLiteJournalCount(t, db, 0)
				return
			}
			requireRelayKeySQLiteJournalCount(t, db, 1)
			require.Equal(t, winnerBody, pendingBody)
			receipt, err := repo.RelayKeyReceipt(ctx, downstreamID, winnerActor, winnerBody, winnerCommand)
			require.NoError(t, err)
			require.NotNil(t, receipt)
			require.Equal(t, winnerBody, receipt.CommandBody)
			_, err = repo.RelayKeyReceipt(ctx, downstreamID, winnerActor, strings.TrimSpace(winnerBody), winnerCommand)
			require.EqualError(t, err, "原命令、身份或目标不能改变")

			if winnerActor != actor || winnerCommand.CommandID != command.CommandID {
				receipt, err := repo.RelayKeyReceipt(ctx, downstreamID, actor, body, command)
				require.NoError(t, err)
				require.Nil(t, receipt)
			}
			if winnerActor != actor {
				pendingBody, pending, err := repo.PendingRelayKey(ctx, downstreamID, command.ChannelID, actor)
				require.NoError(t, err)
				require.True(t, pending)
				require.Empty(t, pendingBody)
			}
		})
	}
}

func TestReserveRelayKeySQLiteRetryStops(t *testing.T) {
	tests := []struct {
		name          string
		insertCode    int
		attempts      int
		cancelOnError bool
	}{
		{name: "persistent snapshot conflict", insertCode: sqlite3.SQLITE_BUSY_SNAPSHOT, attempts: 4},
		{name: "context canceled after conflicting insert", insertCode: sqlite3.SQLITE_BUSY_SNAPSHOT, attempts: 1, cancelOnError: true},
		{name: "non-busy insert error", insertCode: sqlite3.SQLITE_CONSTRAINT_TRIGGER, attempts: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, writer, downstreamID, command := setupRelayKeySQLiteTest(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.insertCode == sqlite3.SQLITE_CONSTRAINT_TRIGGER {
				require.NoError(t, db.Exec(`
					CREATE TRIGGER reject_relay_reservation BEFORE INSERT ON external_api_idempotency_records
					WHEN NEW.status = 202 BEGIN SELECT RAISE(ABORT, 'reservation rejected by test'); END
				`).Error)
			}
			attempts := 0
			watchRelayKeySQLiteInserts(t, db, func() {
				attempts++
				require.LessOrEqual(t, attempts, tt.attempts)
				if tt.insertCode == sqlite3.SQLITE_BUSY_SNAPSHOT {
					require.NoError(t, writeUnrelatedRelayKeySQLiteRow(writer, command))
				}
			}, func(code int) {
				require.Equal(t, tt.insertCode, code)
				if tt.cancelOnError {
					cancel()
				}
			})

			err := NewNativeKeys(db).ReserveRelayKey(ctx, downstreamID, "newapi:1", relayKeySQLiteTestBody(t, command), command)
			require.Equal(t, tt.attempts, attempts)
			if tt.cancelOnError {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				var sqliteErr *gosqlite.Error
				require.ErrorAs(t, err, &sqliteErr)
				require.Equal(t, tt.insertCode, sqliteErr.Code())
			}
			requireRelayKeySQLiteJournalCount(t, db, 0)
		})
	}
}

func watchRelayKeySQLiteInserts(t *testing.T, db *gorm.DB, before func(), after func(int)) {
	t.Helper()
	isReservation := func(tx *gorm.DB) bool {
		record, ok := tx.Statement.Dest.(*ExternalAPIIdempotencyRecord)
		return ok && record.Status == 202
	}
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:before-relay-key-insert", func(tx *gorm.DB) {
		if isReservation(tx) && tx.Error == nil {
			before()
		}
	}))
	require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:after-relay-key-insert", func(tx *gorm.DB) {
		if !isReservation(tx) {
			return
		}
		if tx.Error == nil {
			after(sqlite3.SQLITE_OK)
			return
		}
		var sqliteErr *gosqlite.Error
		require.ErrorAs(t, tx.Error, &sqliteErr)
		after(sqliteErr.Code())
	}))
}

func setupRelayKeySQLiteTest(t *testing.T) (db, writer *gorm.DB, downstreamID uint, command nativedata.RelayKeyCommand) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "relay-key.db")
	db = openRelayKeySQLiteTestDB(t, path)
	require.NoError(t, AutoMigrate(db))
	writer = openRelayKeySQLiteTestDB(t, path)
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
	}
	require.NoError(t, db.Create(&candidate).Error)
	command = nativedata.RelayKeyCommand{
		CommandID: "test-command", ChannelID: 17, CandidateID: candidate.ID,
		UpstreamChannelID: account.ID, UpstreamKeyID: candidate.KeyID,
		InventoryVersion: NativeRelayInventoryVersion(candidate), Epoch: candidate.Epoch,
		Endpoint: account.SiteURL, ExpiresAt: expires,
	}
	return db, writer, parent.ID, command
}

func relayKeySQLiteTestBody(t *testing.T, command nativedata.RelayKeyCommand) string {
	t.Helper()
	body, err := json.MarshalIndent(command, "", "  ")
	require.NoError(t, err)
	return string(body) + "\n"
}

func writeUnrelatedRelayKeySQLiteRow(db *gorm.DB, _ nativedata.RelayKeyCommand) error {
	return db.Create(&Downstream{Name: "unrelated downstream"}).Error
}

func requireRelayKeySQLiteJournalCount(t *testing.T, db *gorm.DB, want int64) {
	t.Helper()
	var count int64
	require.NoError(t, db.Model(&ExternalAPIIdempotencyRecord{}).Count(&count).Error)
	require.Equal(t, want, count)
}

func openRelayKeySQLiteTestDB(t *testing.T, path string) *gorm.DB {
	t.Helper()
	db, err := Open(DBConfig{Driver: DBDriverSQLite, Path: path})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	return db
}
