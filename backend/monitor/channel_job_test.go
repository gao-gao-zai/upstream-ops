package monitor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/nativenotify"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRecoveryDuringSlowFailureNotificationKeepsOutcomeOrder(t *testing.T) {
	db := openTestDB(t)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:block_notification_lookup", func(tx *gorm.DB) {
		if tx.Statement.Table == "notification_channels" {
			close(entered)
			<-release
		}
	}))
	publisher := &recordingPublisher{}
	svc := &Service{dispatcher: notify.NewDispatcher(storage.NewNotifications(db), nil, nil, notify.Policy{})}
	svc.SetEventPublisher(publisher)
	channel := &storage.Channel{ID: 3, Name: "acme"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		svc.notifyError(context.Background(), channel, storage.EventMonitorFailed, channelJobBalance, "failed", errors.New("dummy failure"))
	}()
	<-entered
	svc.channelJobSucceeded(context.Background(), channel, channelJobBalance)
	unblock()
	<-done
	require.Len(t, publisher.events, 2)
	assert.Equal(t, "monitor.channel.failed", publisher.events[0].Type)
	assert.Equal(t, "monitor.channel.succeeded", publisher.events[1].Type)
	svc.channelJobSucceeded(context.Background(), channel, channelJobBalance)
	assert.Len(t, publisher.events, 2, "the final outcome remains successful")
}

type recordingPublisher struct {
	events []eventbus.Event
	err    error
}

func (p *recordingPublisher) Publish(_ context.Context, event eventbus.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, event)
	return nil
}

func TestChannelLoginFailureAllowsOneRecoveryAcrossJobs(t *testing.T) {
	publisher := &recordingPublisher{}
	svc := &Service{dispatcher: notify.NewDispatcher(storage.NewNotifications(openTestDB(t)), nil, nil, notify.Policy{})}
	svc.SetEventPublisher(publisher)
	channelEvents := svc.ChannelEventPublisher()
	ctx := t.Context()
	c, other := &storage.Channel{ID: 3}, &storage.Channel{ID: 4}
	login := func(kind string) {
		t.Helper()
		require.NoError(t, channelEvents.Publish(ctx, eventbus.Event{Type: kind, Data: map[string]any{"channel_id": c.ID}}))
	}
	svc.channelJobSucceeded(ctx, c, channelJobBalance)
	svc.channelJobSucceeded(ctx, c, channelJobSubscription)
	svc.channelJobSucceeded(ctx, other, channelJobBalance)
	login("channel.login.failed")
	login("channel.login.failed")
	svc.channelJobSucceeded(ctx, other, channelJobBalance)
	svc.channelJobSucceeded(ctx, c, channelJobBalance)
	svc.channelJobSucceeded(ctx, c, channelJobSubscription)
	svc.channelJobSucceeded(ctx, c, channelJobBalance)
	require.Len(t, publisher.events, 6)
	require.Equal(t, "monitor.channel.succeeded", publisher.events[5].Type)
	require.Equal(t, map[string]any{"channel_id": c.ID, "job": channelJobBalance}, publisher.events[5].Data)

	for _, kind := range []string{"channel.login.succeeded", "channel.session.refreshed"} {
		login("channel.login.failed")
		login(kind)
		svc.channelJobSucceeded(ctx, c, channelJobBalance)
	}
	require.Len(t, publisher.events, 10, "independent login recovery suppresses redundant monitor successes")

	svc.notifyError(ctx, c, storage.EventLoginFailed, channelJobBalance, "failed", errors.New("login failed"))
	svc.channelJobSucceeded(ctx, c, channelJobSubscription)
	svc.channelJobSucceeded(ctx, c, channelJobSubscription)
	svc.channelJobSucceeded(ctx, c, channelJobBalance)
	require.Len(t, publisher.events, 13)
	require.Equal(t, channelJobSubscription, publisher.events[11].Data["job"])
	require.Equal(t, channelJobBalance, publisher.events[12].Data["job"], "the failed job retains its own recovery")
}

func TestUnpublishedRecoveryDoesNotSuppressNextSuccess(t *testing.T) {
	publisher := &recordingPublisher{err: errors.New("append failed")}
	svc := &Service{}
	svc.SetEventPublisher(publisher)
	c := &storage.Channel{ID: 3}
	svc.channelJobSucceeded(t.Context(), c, channelJobRates)
	publisher.err = nil
	svc.channelJobSucceeded(t.Context(), c, channelJobRates)
	require.Len(t, publisher.events, 1)

	channelEvents := svc.ChannelEventPublisher()
	login := map[string]any{"channel_id": c.ID}
	require.NoError(t, channelEvents.Publish(t.Context(), eventbus.Event{Type: "channel.login.failed", Data: login}))
	publisher.err = errors.New("append failed")
	require.Error(t, channelEvents.Publish(t.Context(), eventbus.Event{Type: "channel.login.succeeded", Data: login}))
	svc.channelJobSucceeded(t.Context(), c, channelJobRates)
	publisher.err = nil
	svc.channelJobSucceeded(t.Context(), c, channelJobRates)
	require.Len(t, publisher.events, 3)
	require.Equal(t, "monitor.channel.succeeded", publisher.events[2].Type)
}

func markJobFailed(svc *Service, channelID uint, job string) {
	svc.jobMu.Lock()
	defer svc.jobMu.Unlock()
	svc.recordChannelOutcomeLocked(channelID, job, "")
}

type rejectFirstRecovery struct{ calls int }

func (p *rejectFirstRecovery) PushNotifyEvents(context.Context, []byte) (int, error) {
	p.calls++
	if p.calls == 1 {
		return 403, nil
	}
	return 204, nil
}

func TestRejectedChannelRecoveryRearmsProducer(t *testing.T) {
	db := openTestDB(t)
	log := storage.NewEvents(db)
	bus := eventbus.New(log, nil)
	svc := &Service{}
	svc.SetEventPublisher(bus)
	client := &rejectFirstRecovery{}
	forwarder, err := nativenotify.Start(t.Context(), nativenotify.Options{
		Events: bus, Offsets: log, States: storage.NewNativeNotifyStates(db), Client: client,
		OnChannelRecoveryRejected: svc.RearmChannelRecovery,
	})
	require.NoError(t, err)
	defer forwarder.Close()
	c := &storage.Channel{ID: 3}
	for _, offset := range []uint64{1, 2} {
		svc.channelJobSucceeded(t.Context(), c, channelJobBalance)
		require.Eventually(t, func() bool {
			got, err := log.ConsumerOffset(nativenotify.Consumer)
			return err == nil && got == offset
		}, 5*time.Second, 20*time.Millisecond)
	}
	forwarder.Close()
	require.Equal(t, 2, client.calls)
	require.False(t, forwarder.Status().LastAckAt.IsZero())
	svc.channelJobSucceeded(t.Context(), c, channelJobBalance)
	events, err := bus.Replay(0, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 2, "a later accepted recovery suppresses subsequent successes")
	require.NotEqual(t, events[0].ID, events[1].ID)
}

func TestRearmIgnoresSupersededOutcomesAndOnlyResetsRejectedKeys(t *testing.T) {
	publisher := &recordingPublisher{}
	svc := &Service{}
	svc.SetEventPublisher(publisher)
	c := &storage.Channel{ID: 3}
	success := func(job string) { svc.channelJobSucceeded(t.Context(), c, job) }
	success(channelJobRates)
	success(channelJobBalance)
	balance := publisher.events[1].ID
	svc.RearmChannelRecovery(c.ID, balance, channelJobBalance, false)
	success(channelJobRates)
	require.Len(t, publisher.events, 2, "a job-only rejection leaves login healthy")
	success(channelJobBalance)
	require.Len(t, publisher.events, 3)
	svc.RearmChannelRecovery(c.ID, balance, channelJobBalance, true)
	success(channelJobBalance)
	require.Len(t, publisher.events, 3, "a late rejection must not override a newer success")

	err := svc.ChannelEventPublisher().Publish(t.Context(), eventbus.Event{
		Type: "channel.session.refreshed", Data: map[string]any{"channel_id": c.ID},
	})
	require.NoError(t, err)
	require.Len(t, publisher.events, 4)
	svc.RearmChannelRecovery(c.ID, publisher.events[3].ID, "", true)
	success(channelJobRates)
	success(channelJobBalance)
	require.Len(t, publisher.events, 5, "any job can recover a rejected login")
	require.Equal(t, channelJobRates, publisher.events[4].Data["job"])
}

func TestChannelJobSucceededFollowsFailures(t *testing.T) {
	publisher := &recordingPublisher{}
	svc := &Service{}
	svc.SetEventPublisher(publisher)
	ctx := context.Background()
	channel := &storage.Channel{ID: 3, Name: "acme"}

	svc.channelJobSucceeded(ctx, channel, channelJobBalance)
	svc.channelJobSucceeded(ctx, channel, channelJobBalance)
	svc.channelJobSucceeded(ctx, channel, channelJobRates)
	if len(publisher.events) != 2 {
		t.Fatalf("first successes per job = %d, want 2", len(publisher.events))
	}
	markJobFailed(svc, channel.ID, channelJobBalance)
	svc.channelJobSucceeded(ctx, channel, channelJobRates)
	svc.channelJobSucceeded(ctx, channel, channelJobBalance)
	svc.channelJobSucceeded(ctx, channel, channelJobBalance)
	if len(publisher.events) != 3 {
		t.Fatalf("successes after a failure = %d, want 3", len(publisher.events))
	}
	last := publisher.events[2]
	if last.Type != "monitor.channel.succeeded" || last.AggregateID != "3" || last.Data["job"] != channelJobBalance || last.Data["channel_id"] != uint(3) {
		t.Fatalf("event = %#v", last)
	}
	if _, ok := last.Data["error"]; ok {
		t.Fatalf("success carries no error")
	}
}

// blockingPublisher holds its first Publish until release is closed.
type blockingPublisher struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingPublisher) Publish(context.Context, eventbus.Event) error {
	p.once.Do(func() {
		close(p.entered)
		<-p.release
	})
	return nil
}

// A failure recorded while a success of the same channel and job is being
// published waits for it, so the logged order matches the recorded outcome.
func TestChannelJobOutcomeAndEventChangeTogether(t *testing.T) {
	publisher := &blockingPublisher{entered: make(chan struct{}), release: make(chan struct{})}
	svc := &Service{}
	svc.SetEventPublisher(publisher)
	channel := &storage.Channel{ID: 3, Name: "acme"}
	go svc.channelJobSucceeded(context.Background(), channel, channelJobBalance)
	<-publisher.entered
	done := make(chan struct{})
	go func() {
		markJobFailed(svc, channel.ID, channelJobBalance)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("the outcome changed while its event was being published")
	case <-time.After(50 * time.Millisecond):
	}
	close(publisher.release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the failure was never recorded")
	}
}
