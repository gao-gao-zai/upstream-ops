package notify

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

func routingRepository(t *testing.T) *storage.Notifications {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(t.TempDir(), "routing.db")})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, db.AutoMigrate(&storage.NotificationChannel{}, &storage.NotificationLog{}, &storage.NotificationCooldown{}))
	return storage.NewNotifications(db)
}

func TestLocalCooldownSurvivesDispatcherRestartAndIsScopedByEvent(t *testing.T) {
	repo := routingRepository(t)
	policy := Policy{BalanceLowCooldown: time.Hour, SubscriptionAlertCooldown: time.Hour, DelegatedEvents: []storage.NotificationEvent{storage.EventBalanceLow}}
	first := NewDispatcher(repo, nil, nil, policy)
	balance := Message{ChannelID: 7, Event: storage.EventBalanceLow}
	first.SetNativeBridgeStatusProvider(func() NativeBridgeStatus { return NativeBridgeStatus{Enabled: true, Healthy: false} })
	require.False(t, first.shouldDeliverLocally(balance), "an unhealthy enabled bridge retries without local duplication")
	first.SetNativeBridgeStatusProvider(nil)
	require.True(t, first.shouldDeliverLocally(balance), "delegation must not consume the local cooldown")
	second := NewDispatcher(repo, nil, nil, policy)
	require.False(t, second.shouldDeliverLocally(balance))
	require.True(t, second.shouldDeliverLocally(Message{ChannelID: 8, Event: balance.Event}))
	for _, event := range []storage.NotificationEvent{storage.EventSubscriptionDailyLow, storage.EventSubscriptionWeeklyLow, storage.EventSubscriptionMonthlyLow, storage.EventSubscriptionExpiring} {
		msg := Message{ChannelID: 7, Event: event}
		require.True(t, second.shouldDeliverLocally(msg))
		require.False(t, second.shouldDeliverLocally(msg))
	}
	for range 2 {
		require.True(t, second.shouldDeliverLocally(Message{Event: balance.Event}))
		require.True(t, second.shouldDeliverLocally(Message{ChannelID: 7, Event: storage.EventAnnouncement}))
	}
}

func TestRateFanoutFiltersEachDestinationBeforeBatchingAndContinuesAfterFailure(t *testing.T) {
	repo := routingRepository(t)
	cipher, err := crypto.NewCipher("synthetic-routing-fixture")
	require.NoError(t, err)
	// Fail before any network request. The attempt log records the exact routed message.
	add := func(name, subscriptions string) uint {
		dest := &storage.NotificationChannel{Name: name, Type: storage.NotifyWebhook, Enabled: true, ConfigCipher: "invalid!", Subscriptions: subscriptions}
		require.NoError(t, repo.CreateChannel(dest))
		return dest.ID
	}
	legacy := add("legacy", `[{"channel_id":7,"mode":"groups","groups":["blue","green"]}]`)
	all := add("all", "[]")
	add("other", `[{"channel_ids":[8],"mode":"all"}]`)
	upstream := &storage.Channel{ID: 7, Name: "source"}
	changes := []RateChange{
		{GroupName: "blue", OldRatio: 1, NewRatio: 2},
		{GroupName: "red", OldRatio: 1, NewRatio: 3},
		{GroupName: "green", OldRatio: 1, NewRatio: 1.01},
	}
	policy := Policy{MinChangePct: 10, BatchRateChanges: true}
	d := NewDispatcher(repo, cipher, nil, policy)
	ctx := context.Background()
	err = d.DispatchRateBatch(ctx, upstream, changes)
	require.ErrorContains(t, err, "decrypt legacy")
	require.ErrorContains(t, err, "decrypt all")
	logs, err := repo.ListLogs(20)
	require.NoError(t, err)
	require.Len(t, logs, 2)
	for _, entry := range logs {
		require.Contains(t, entry.Body, "blue")
		require.NotContains(t, entry.Body, "green")
		if entry.ChannelID == legacy {
			require.NotContains(t, entry.Body, "red")
		} else {
			require.Equal(t, all, entry.ChannelID)
			require.Contains(t, entry.Body, "red")
		}
	}
	policy.BatchRateChanges = false
	d.UpdatePolicy(policy)
	require.Error(t, d.DispatchRateBatch(ctx, upstream, changes))
	require.Error(t, d.DispatchRateStructureBatch(ctx, upstream, RateStructureChange{Added: changes[:2], Removed: changes[2:]}))
	logs, err = repo.ListLogs(20)
	require.NoError(t, err)
	require.Len(t, logs, 7, "two merged, three individual and two structure notifications")
	var structureCount int
	for _, entry := range logs {
		if entry.Event == storage.EventRateStructureChanged {
			structureCount++
			require.Contains(t, entry.Body, "green", "structure changes ignore the percentage threshold")
			if entry.ChannelID == legacy {
				require.NotContains(t, entry.Body, "red")
			}
		}
	}
	require.Equal(t, 2, structureCount)
}
