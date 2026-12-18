package notify

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSubscriptionMatchesLegacyAllEvents(t *testing.T) {
	sub := Subscription{
		ChannelIDs: []uint{1},
		Mode:       SubscriptionModeGroups,
		Groups:     []string{"beta"},
	}

	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventAnnouncement}) {
		t.Fatal("legacy subscription should match non-rate events")
	}
	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventRateChanged, ModelName: "beta"}) {
		t.Fatal("legacy subscription should match selected rate group")
	}
	if sub.Matches(Message{ChannelID: 1, Event: storage.EventRateChanged, ModelName: "gamma"}) {
		t.Fatal("legacy subscription should reject unselected rate group")
	}
}

func TestSubscriptionMatchesSpecifiedEvents(t *testing.T) {
	sub := Subscription{
		ChannelIDs: []uint{1},
		Mode:       SubscriptionModeAll,
		Events: []storage.NotificationEvent{
			storage.EventAnnouncement,
			storage.EventBalanceLow,
		},
	}

	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventAnnouncement}) {
		t.Fatal("subscription should match selected announcement event")
	}
	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventBalanceLow}) {
		t.Fatal("subscription should match selected balance event")
	}
	if sub.Matches(Message{ChannelID: 1, Event: storage.EventMonitorFailed}) {
		t.Fatal("subscription should reject unselected event")
	}
	if sub.Matches(Message{ChannelID: 2, Event: storage.EventAnnouncement}) {
		t.Fatal("subscription should reject another channel")
	}
}

func TestSubscriptionMatchesSpecifiedEventsAndGroups(t *testing.T) {
	sub := Subscription{
		ChannelIDs: []uint{1},
		Mode:       SubscriptionModeGroups,
		Groups:     []string{"beta"},
		Events: []storage.NotificationEvent{
			storage.EventRateChanged,
			storage.EventSubscriptionExpiring,
		},
	}

	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventRateChanged, ModelName: "beta"}) {
		t.Fatal("subscription should match selected rate event and group")
	}
	if sub.Matches(Message{ChannelID: 1, Event: storage.EventRateChanged, ModelName: "gamma"}) {
		t.Fatal("subscription should reject selected rate event with unselected group")
	}
	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventSubscriptionExpiring}) {
		t.Fatal("subscription should match selected non-rate event without group")
	}
	if sub.Matches(Message{ChannelID: 1, Event: storage.EventAnnouncement}) {
		t.Fatal("subscription should reject unselected non-rate event")
	}
}

func TestSubscriptionGroupRefSurvivesRename(t *testing.T) {
	groupID := int64(42)
	sub := Subscription{
		ChannelIDs: []uint{1},
		Mode:       SubscriptionModeGroups,
		Groups:     []string{"old-name"},
		GroupRefs:  []SubscriptionGroup{{ChannelID: 1, GroupID: &groupID, Name: "old-name"}},
	}
	if !sub.Matches(Message{ChannelID: 1, GroupID: &groupID, Event: storage.EventRateChanged, ModelName: "new-name"}) {
		t.Fatal("stable group reference should match after rename")
	}
	otherID := int64(43)
	if sub.Matches(Message{ChannelID: 1, GroupID: &otherID, Event: storage.EventRateChanged, ModelName: "old-name"}) {
		t.Fatal("stable group reference should reject a different group with the old name")
	}
}

// 多选渠道：一条规则覆盖多个上游，任一命中即放行。
func TestSubscriptionMatchesMultipleChannels(t *testing.T) {
	sub := Subscription{
		ChannelIDs: []uint{1, 2, 3},
		Mode:       SubscriptionModeAll,
	}

	if !sub.Matches(Message{ChannelID: 1, Event: storage.EventAnnouncement}) {
		t.Fatal("subscription should match first channel")
	}
	if !sub.Matches(Message{ChannelID: 2, Event: storage.EventBalanceLow}) {
		t.Fatal("subscription should match second channel")
	}
	if !sub.Matches(Message{ChannelID: 3, Event: storage.EventMonitorFailed}) {
		t.Fatal("subscription should match third channel")
	}
	if sub.Matches(Message{ChannelID: 4, Event: storage.EventAnnouncement}) {
		t.Fatal("subscription should reject channel not in list")
	}
}

// 解析旧格式 channel_id（单值）应自动规整为 ChannelIDs。
func TestParseSubscriptionsLegacyChannelID(t *testing.T) {
	list, err := ParseSubscriptions(`[{"channel_id":7,"mode":"all"}]`)
	if err != nil {
		t.Fatalf("parse legacy: %v", err)
	}
	if len(list) != 1 || len(list[0].ChannelIDs) != 1 || list[0].ChannelIDs[0] != 7 {
		t.Fatalf("legacy channel_id should migrate to ChannelIDs=[7], got %+v", list)
	}
}

type countingCooldownStore struct {
	calls int
}

func (s *countingCooldownStore) TryClaimCooldown(_ uint, _ storage.NotificationEvent, _ time.Duration) (bool, error) {
	s.calls++
	return true, nil
}

func TestDispatcherDelegatedEventsRespectsBridgeAndAllowlist(t *testing.T) {
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "notify.db"),
	})
	require.NoError(t, err)
	require.NoError(t, storage.AutoMigrate(db))
	cipher, err := crypto.NewCipher("synthetic-notify-delegation-test-key")
	require.NoError(t, err)
	encCfg, err := cipher.Encrypt(`{}`)
	require.NoError(t, err)

	repo := storage.NewNotifications(db)
	ch := &storage.NotificationChannel{
		Name:          "legacy-hook",
		Type:          storage.NotifyWebhook,
		ConfigCipher:  encCfg,
		Subscriptions: "[]",
		Enabled:       true,
	}
	require.NoError(t, repo.CreateChannel(ch))

	cooldown := &countingCooldownStore{}
	dispatcher := NewDispatcherWithCooldown(
		repo,
		cipher,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		Policy{
			BalanceLowCooldown: time.Hour,
			SendMaxAttempts:    1,
			DelegatedEvents: []storage.NotificationEvent{
				storage.EventMonitorFailed,
				storage.EventBalanceLow,
				storage.EventAnnouncement,
				"unknown_event",
			},
		},
		cooldown,
	)

	assert.Equal(t, []storage.NotificationEvent{storage.EventBalanceLow, storage.EventMonitorFailed}, dispatcher.Policy().DelegatedEvents)

	state := dispatcher.CoordinationState()
	assert.False(t, state.Bridge.Enabled)
	assert.Equal(t, []storage.NotificationEvent{storage.EventBalanceLow, storage.EventMonitorFailed}, state.ConfiguredEvents)
	assert.Empty(t, state.EffectiveEvents)

	err = dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventBalanceLow, Subject: "low"})
	require.Error(t, err)
	assert.Equal(t, 1, cooldown.calls)
	_, total, err := repo.ListLogsPage(1, 20)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)

	bridgeStatus := NativeBridgeStatus{Enabled: true, Healthy: true}
	dispatcher.SetNativeBridgeStatusProvider(func() NativeBridgeStatus { return bridgeStatus })
	state = dispatcher.CoordinationState()
	assert.True(t, state.Bridge.Enabled)
	assert.Equal(t, []storage.NotificationEvent{storage.EventBalanceLow, storage.EventMonitorFailed}, state.EffectiveEvents)

	require.NoError(t, dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventBalanceLow, Subject: "low"}))
	require.NoError(t, dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventMonitorFailed, Subject: "monitor"}))
	assert.Equal(t, 1, cooldown.calls, "delegated balance_low must not claim cooldown")
	_, total, err = repo.ListLogsPage(1, 20)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total, "delegated events must not attempt legacy delivery")

	require.Error(t, dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventLoginFailed, Subject: "login"}))
	require.Error(t, dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventAnnouncement, Subject: "notice"}))
	_, total, err = repo.ListLogsPage(1, 20)
	require.NoError(t, err)
	assert.Equal(t, int64(3), total)

	// Test send button bypasses delegation even for a delegated event type.
	require.Error(t, dispatcher.Send(context.Background(), ch, Message{Event: storage.EventBalanceLow, Subject: "test"}))

	p := dispatcher.Policy()
	p.DelegatedEvents = nil
	dispatcher.UpdatePolicy(p)
	require.Error(t, dispatcher.Dispatch(context.Background(), Message{ChannelID: 1, Event: storage.EventBalanceLow, Subject: "low"}))
	assert.Equal(t, 2, cooldown.calls)
}
