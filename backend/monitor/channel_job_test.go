package monitor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/eventbus"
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

type recordingPublisher struct{ events []eventbus.Event }

func (p *recordingPublisher) Publish(_ context.Context, event eventbus.Event) error {
	p.events = append(p.events, event)
	return nil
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
	svc.setChannelJobFailed(channel.ID, channelJobBalance, true)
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
		svc.setChannelJobFailed(channel.ID, channelJobBalance, true)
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
