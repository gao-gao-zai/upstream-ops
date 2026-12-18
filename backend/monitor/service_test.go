package monitor

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/channel"
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	_ "github.com/bejix/upstream-ops/backend/connector/sub2api"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func openTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{
		Driver: storage.DBDriverSQLite,
		Path:   filepath.Join(t.TempDir(), "monitor-test.db"),
	})
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		t.Fatalf("auto migrate: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("db handle: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

func TestCostCollectionFailurePreservesLastSample(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	rates := storage.NewRates(db)
	logs := storage.NewMonitorLogs(db)
	cipher, err := crypto.NewCipher("test-cost-reporting")
	require.NoError(t, err)
	var unavailable atomic.Bool
	unavailable.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"data":{"balance":50}}`))
		case "/api/v1/usage/stats":
			if unavailable.Load() {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":600}}`))
		case "/api/v1/usage/dashboard/stats":
			_, _ = w.Write([]byte(`{"code":0,"data":{"today_actual_cost":200,"total_actual_cost":900}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	one := 1.0
	ch := &storage.Channel{
		Name: "cost-reporting", Type: storage.ChannelTypeSub2API, SiteURL: srv.URL,
		CredentialMode: storage.CredentialModeToken, RechargeMultiplier: &one,
		PasswordCipher: mustEncrypt(t, cipher, `{"access_token":"test"}`),
	}
	require.NoError(t, channels.Create(ch))
	ctx := context.Background()
	require.NoError(t, channels.RecordCosts(ctx, ch.ID, 500, 800, time.Now().Add(-time.Hour)))
	channelSvc := channel.NewService(channels, storage.NewAuthSessions(db), storage.NewCaptchas(db), rates, logs, cipher)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dispatcher := notify.NewDispatcher(storage.NewNotifications(db), cipher, logger, notify.Policy{SendMaxAttempts: 1})
	svc := NewService(channels, storage.NewUpstreamAnnouncements(db), rates, logs, channelSvc, dispatcher, logger)
	require.Error(t, svc.RefreshBalance(ctx, ch))
	stored, err := channels.FindByID(ch.ID)
	require.NoError(t, err)
	assert.Contains(t, stored.LastError, "北京时间消费采集失败")
	require.NotNil(t, stored.TodayCost)
	assert.Equal(t, 500.0, *stored.TodayCost)
	var snapshots []storage.CostSnapshot
	require.NoError(t, db.Order("id").Find(&snapshots).Error)
	require.Len(t, snapshots, 1)
	assert.Equal(t, 500.0, snapshots[0].TodayCost)

	unavailable.Store(false)
	require.NoError(t, svc.RefreshBalance(ctx, ch))
	stored, err = channels.FindByID(ch.ID)
	require.NoError(t, err)
	assert.Empty(t, stored.LastError)
	require.NotNil(t, stored.TodayCost)
	assert.Equal(t, 600.0, *stored.TodayCost)
	require.NoError(t, db.Order("id").Find(&snapshots).Error)
	require.Len(t, snapshots, 2)
	assert.Equal(t, *stored.TodayCost, snapshots[1].TodayCost)
}

func TestRateRefreshPreservesNativeIdentityAndRevokesDisabledKeys(t *testing.T) {
	db := openTestDB(t)
	channels, rates, logs := storage.NewChannels(db), storage.NewRates(db), storage.NewMonitorLogs(db)
	cipher, err := crypto.NewCipher("synthetic-rate-refresh-master")
	require.NoError(t, err)
	var ratio atomic.Int64
	ratio.Store(2)
	var failKeys, disabled atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"data":{"id":1}}`))
		case "/api/v1/groups/available":
			_, _ = w.Write([]byte(`{"code":0,"data":[{"id":3,"name":"Plus","rate_multiplier":1}]}`))
		case "/api/v1/groups/rates":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]int64{"3": ratio.Load()}})
		case "/api/v1/keys":
			if r.URL.Query().Get("page") == "1" {
				_, _ = w.Write([]byte(`{"code":0,"data":{"items":[{"id":504,"key":"***","status":"active","group_id":3}],"total":2,"pages":2,"page_size":1}}`))
				return
			}
			if failKeys.Load() {
				http.Error(w, "synthetic list failure", http.StatusServiceUnavailable)
				return
			}
			status := "active"
			if disabled.Load() {
				status = "disabled"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": []any{map[string]any{"id": 230, "key": "***", "name": "actual key", "status": status, "group_id": 3}}, "total": 2, "pages": 2, "page_size": 1}})
		default:
			t.Errorf("unexpected provider request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	account := &storage.Channel{Name: "native rates", Type: storage.ChannelTypeSub2API, SiteURL: server.URL, CredentialMode: storage.CredentialModeToken, PasswordCipher: mustEncrypt(t, cipher, `{"access_token":"synthetic-token"}`), IgnoreAnnouncements: true}
	require.NoError(t, channels.Create(account))
	channelSvc := channel.NewService(channels, storage.NewAuthSessions(db), nil, rates, logs, cipher)
	channelSvc.NativeKeys = storage.NewNativeKeys(db)
	until := time.Now().UTC().Add(20 * time.Minute)
	inventory := storage.NativeKeyInventory{ChannelID: account.ID, KeyID: 230, Epoch: nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()), Fingerprint: nativedata.Fingerprint(cipher.NativeFingerprintKey(), "synthetic-active-relay-key"), AccountVersion: storage.NativeAccountVersion(account), KeyName: "actual key", GroupName: "Plus", Ratio: 1, MetadataReady: true, ObservedAt: time.Now().UTC(), ValidUntil: until}
	require.NoError(t, channelSvc.NativeKeys.Observe(t.Context(), &inventory))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dispatcher := notify.NewDispatcher(storage.NewNotifications(db), cipher, logger, notify.Policy{SendMaxAttempts: 1})
	svc := NewService(channels, storage.NewUpstreamAnnouncements(db), rates, logs, channelSvc, dispatcher, logger)
	for _, value := range []int64{2, 3} {
		ratio.Store(value)
		require.NoError(t, svc.RefreshRates(t.Context(), account))
		current, err := channelSvc.NativeKeys.Candidates(t.Context(), inventory.Epoch)
		require.NoError(t, err)
		require.Len(t, current, 1, "periodic rate refresh must not create an inventory gap")
		assert.Equal(t, float64(value), current[0].Ratio)
		assert.Equal(t, inventory.Fingerprint, current[0].Fingerprint)
		assert.WithinDuration(t, until, current[0].ValidUntil, time.Millisecond, "masked metadata must not extend identity expiry")
	}
	failKeys.Store(true)
	require.NoError(t, svc.RefreshRates(t.Context(), account))
	current, err := channelSvc.NativeKeys.Candidates(t.Context(), inventory.Epoch)
	require.NoError(t, err)
	require.Len(t, current, 1, "a failed list must not revoke previously verified keys")
	failKeys.Store(false)
	disabled.Store(true)
	require.NoError(t, svc.RefreshRates(t.Context(), account))
	current, err = channelSvc.NativeKeys.Candidates(t.Context(), inventory.Epoch)
	require.NoError(t, err)
	assert.Empty(t, current, "an explicitly disabled key must still be revoked immediately")
}

func TestScanChannelsHonorsConcurrency(t *testing.T) {
	list := make([]storage.Channel, 6)
	started := make(chan struct{}, len(list))
	release := make(chan struct{})
	done := make(chan int, 1)
	var active atomic.Int32
	var maxActive atomic.Int32
	var completed atomic.Int32

	go func() {
		done <- scanChannels(context.Background(), list, 2, func(*storage.Channel) error {
			current := active.Add(1)
			for {
				previous := maxActive.Load()
				if current <= previous || maxActive.CompareAndSwap(previous, current) {
					break
				}
			}
			started <- struct{}{}
			<-release
			completed.Add(1)
			active.Add(-1)
			return nil
		})
	}()

	<-started
	<-started
	select {
	case <-started:
		t.Fatal("more than two scans started before a worker was released")
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if failed := <-done; failed != 0 {
		t.Fatalf("failed scans = %d", failed)
	}
	if got := maxActive.Load(); got != 2 {
		t.Fatalf("max active scans = %d, want 2", got)
	}
	if got := completed.Load(); got != int32(len(list)) {
		t.Fatalf("completed scans = %d, want %d", got, len(list))
	}
}

func TestRefreshRatesSyncAnnouncementsAndNotify(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		var body struct {
			Event string `json:"event"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode webhook: %v", err)
		}
		if body.Event != string(storage.EventAnnouncement) {
			t.Fatalf("webhook event = %q, want announcement", body.Event)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:         "webhook",
		Type:         storage.NotifyWebhook,
		ConfigCipher: mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	var statusCalls atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			call := statusCalls.Add(1)
			id := 1
			title := "公告一"
			content := "首次公告"
			if call >= 2 {
				id = 2
				title = "公告二"
				content = "新增公告"
			}
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"quota_per_unit":500000,"announcements":[{"id":` +
				jsonNumber(id) + `,"title":"` + title + `","content":"` + content + `","type":"warning","publishDate":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"}]}}`))
		case "/api/user/self":
			if got := r.Header.Get("Cookie"); got != "session=1" {
				t.Fatalf("cookie = %q", got)
			}
			if got := r.Header.Get("New-Api-User"); got != "7" {
				t.Fatalf("New-Api-User = %q", got)
			}
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"quota":1000000,"used_quota":500000}}`))
		case "/api/user/self/groups":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"default":{"ratio":1,"desc":"default"}}}`))
		case "/api/token/":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"items":[{"id":1,"name":"key","status":1,"group":"default"}],"total":1,"page":1,"page_size":100,"pages":1}}`))
		case "/api/notice":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":""}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	ch := &storage.Channel{
		Name:           "demo",
		Type:           storage.ChannelTypeNewAPI,
		SiteURL:        apiSrv.URL,
		Username:       "u",
		PasswordCipher: mustEncrypt(t, cipher, `{"cookie":"session=1","user_id":"7"}`),
		CredentialMode: storage.CredentialModeToken,
		MonitorEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		SendMaxAttempts: 1,
	})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	if got := webhookHits.Load(); got != 0 {
		t.Fatalf("first refresh webhook hits = %d, want 0", got)
	}

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	if got := webhookHits.Load(); got != 1 {
		t.Fatalf("second refresh webhook hits = %d, want 1", got)
	}

	logs, err := notifies.ListLogs(10)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	if len(logs) != 1 || logs[0].Event != storage.EventAnnouncement || !logs[0].Success {
		t.Fatalf("logs = %#v", logs)
	}
	snapshots, err := rates.ListByChannel(ch.ID)
	if err != nil || len(snapshots) != 1 || snapshots[0].KeyCount != 1 {
		t.Fatalf("rate key count snapshots=%#v err=%v", snapshots, err)
	}
}

func TestRefreshRatesSkipsAnnouncementsWhenIgnored(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:         "webhook",
		Type:         storage.NotifyWebhook,
		ConfigCipher: mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	var statusCalls atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/status":
			statusCalls.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"quota_per_unit":500000,"announcements":[{"id":1,"title":"公告一","content":"首次公告","type":"warning","publishDate":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"}]}}`))
		case "/api/user/self":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"quota":1000000,"used_quota":500000}}`))
		case "/api/user/self/groups":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":{"default":{"ratio":1,"desc":"default"}}}`))
		case "/api/notice":
			_, _ = w.Write([]byte(`{"success":true,"message":"","data":""}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	ch := &storage.Channel{
		Name:                "demo",
		Type:                storage.ChannelTypeNewAPI,
		SiteURL:             apiSrv.URL,
		Username:            "u",
		PasswordCipher:      mustEncrypt(t, cipher, `{"cookie":"session=1","user_id":"7"}`),
		CredentialMode:      storage.CredentialModeToken,
		MonitorEnabled:      true,
		IgnoreAnnouncements: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{SendMaxAttempts: 1})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	list, total, err := announcements.ListPage(1, 10)
	if err != nil {
		t.Fatalf("list announcements: %v", err)
	}
	if total != 0 || len(list) != 0 {
		t.Fatalf("announcements should be skipped: total=%d list=%#v", total, list)
	}
	if got := statusCalls.Load(); got != 0 {
		t.Fatalf("status calls = %d, want 0", got)
	}
	logs, err := notifies.ListLogs(10)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("notification logs = %#v", logs)
	}
}

func TestRefreshRatesEmitsRateAddedAndRemoved(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:         "webhook",
		Type:         storage.NotifyWebhook,
		ConfigCipher: mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	var call atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"balance":50}}`))
		case "/api/v1/usage/stats":
			_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":1}}`))
		case "/api/v1/usage/dashboard/stats":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"today_actual_cost":1,"total_actual_cost":2}}`))
		case "/api/v1/groups/available":
			n := call.Add(1)
			if n == 1 {
				_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
					{"id":1,"name":"alpha","description":"a","rate_multiplier":1.0},
					{"id":2,"name":"beta","description":"b","rate_multiplier":2.0}
				]}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
				{"id":2,"name":"beta-renamed","description":"b","rate_multiplier":2.0},
				{"id":3,"name":"gamma","description":"c","rate_multiplier":3.0}
			]}`))
		case "/api/v1/groups/rates":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{}}`))
		case "/api/v1/announcements":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	ch := &storage.Channel{
		Name:                "sub",
		Type:                storage.ChannelTypeSub2API,
		SiteURL:             apiSrv.URL,
		Username:            "u",
		PasswordCipher:      mustEncrypt(t, cipher, `{"access_token":"token"}`),
		CredentialMode:      storage.CredentialModeToken,
		MonitorEnabled:      true,
		SubscriptionEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		BatchRateChanges: true,
		SendMaxAttempts:  1,
	})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	logs, err := notifies.ListLogs(10)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	if len(logs) != 0 {
		t.Fatalf("first refresh logs = %#v", logs)
	}

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	logs, err = notifies.ListLogs(20)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	var structureChanged int
	for _, log := range logs {
		if log.Event == storage.EventRateStructureChanged {
			structureChanged++
			if !strings.Contains(log.Subject, "[分组变动通知]") ||
				!strings.Contains(log.Subject, "新增 1 / 删除 1") ||
				!strings.Contains(log.Body, "gamma") ||
				!strings.Contains(log.Body, "alpha") {
				t.Fatalf("unexpected structure change log = %#v", log)
			}
		}
	}
	if structureChanged != 1 {
		t.Fatalf("structureChanged=%d logs=%#v", structureChanged, logs)
	}
	if got := webhookHits.Load(); got != 1 {
		t.Fatalf("webhook hits = %d, want 1", got)
	}

	list, err := rates.ListByChannel(ch.ID)
	if err != nil {
		t.Fatalf("list rates: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("rate snapshots len = %d, want 2", len(list))
	}
	got := map[string]bool{}
	for _, item := range list {
		got[item.ModelName] = true
	}
	if !got["beta-renamed"] || !got["gamma"] || got["alpha"] || got["beta"] {
		t.Fatalf("rate snapshots = %#v", got)
	}
}

func TestRefreshRatesAfterChannelReuseDoesNotEmitOldStructureChange(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:         "webhook",
		Type:         storage.NotifyWebhook,
		ConfigCipher: mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"balance":50}}`))
		case "/api/v1/groups/available":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
				{"id":1,"name":"new","description":"n","rate_multiplier":1.0}
			]}`))
		case "/api/v1/groups/rates":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{}}`))
		case "/api/v1/announcements":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	old := &storage.Channel{
		ID:             1,
		Name:           "old",
		Type:           storage.ChannelTypeSub2API,
		SiteURL:        apiSrv.URL,
		Username:       "u",
		PasswordCipher: mustEncrypt(t, cipher, `{"access_token":"token"}`),
		CredentialMode: storage.CredentialModeToken,
		MonitorEnabled: true,
	}
	if err := channels.Create(old); err != nil {
		t.Fatalf("create old channel: %v", err)
	}
	if _, err := rates.Upsert(&storage.RateSnapshot{
		ChannelID:  old.ID,
		ModelName:  "old",
		Ratio:      1,
		LastSeenAt: time.Now(),
	}); err != nil {
		t.Fatalf("upsert old snapshot: %v", err)
	}
	if err := channels.Delete(old.ID); err != nil {
		t.Fatalf("delete old channel: %v", err)
	}

	ch := &storage.Channel{
		ID:             old.ID,
		Name:           "new",
		Type:           storage.ChannelTypeSub2API,
		SiteURL:        apiSrv.URL,
		Username:       "u",
		PasswordCipher: mustEncrypt(t, cipher, `{"access_token":"token"}`),
		CredentialMode: storage.CredentialModeToken,
		MonitorEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create new channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		BatchRateChanges: true,
		SendMaxAttempts:  1,
	})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	logs, err := notifies.ListLogs(10)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	for _, log := range logs {
		if log.Event == storage.EventRateStructureChanged {
			t.Fatalf("unexpected structure change log: %#v", log)
		}
	}
	if got := webhookHits.Load(); got != 0 {
		t.Fatalf("webhook hits = %d, want 0", got)
	}
}

func TestRateEventSubscriptionFiltersGroups(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:          "webhook",
		Type:          storage.NotifyWebhook,
		ConfigCipher:  mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
		Subscriptions: `[{"channel_id":1,"mode":"groups","groups":["beta"]}]`,
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	var call atomic.Int32
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"balance":50}}`))
		case "/api/v1/usage/stats":
			_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":1}}`))
		case "/api/v1/usage/dashboard/stats":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"today_actual_cost":1,"total_actual_cost":2}}`))
		case "/api/v1/groups/available":
			n := call.Add(1)
			if n == 1 {
				_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
					{"id":1,"name":"alpha","description":"a","rate_multiplier":1.0}
				]}`))
				return
			}
			if n == 2 {
				_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
					{"id":1,"name":"alpha","description":"a","rate_multiplier":1.0},
					{"id":2,"name":"beta","description":"b","rate_multiplier":2.0},
					{"id":3,"name":"gamma","description":"c","rate_multiplier":3.0}
				]}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[
				{"id":1,"name":"alpha","description":"a","rate_multiplier":1.0},
				{"id":3,"name":"gamma","description":"c","rate_multiplier":3.0}
			]}`))
		case "/api/v1/groups/rates":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{}}`))
		case "/api/v1/announcements":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	ch := &storage.Channel{
		Name:                "sub",
		Type:                storage.ChannelTypeSub2API,
		SiteURL:             apiSrv.URL,
		Username:            "u",
		PasswordCipher:      mustEncrypt(t, cipher, `{"access_token":"token"}`),
		CredentialMode:      storage.CredentialModeToken,
		MonitorEnabled:      true,
		SubscriptionEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		BatchRateChanges: true,
		SendMaxAttempts:  1,
	})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("first refresh: %v", err)
	}
	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("second refresh: %v", err)
	}
	if err := svc.RefreshRates(context.Background(), ch); err != nil {
		t.Fatalf("third refresh: %v", err)
	}
	logs, err := notifies.ListLogs(20)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	var foundAddedBeta, foundRemovedBeta bool
	for _, log := range logs {
		if log.Event != storage.EventRateStructureChanged {
			continue
		}
		if strings.Contains(log.Subject, "新增 1 / 删除 0") &&
			strings.Contains(log.Body, "beta") {
			foundAddedBeta = true
		}
		if strings.Contains(log.Subject, "新增 0 / 删除 1") &&
			strings.Contains(log.Body, "beta") {
			foundRemovedBeta = true
		}
	}
	if !foundAddedBeta || !foundRemovedBeta {
		t.Fatalf("logs = %#v", logs)
	}
	if got := webhookHits.Load(); got != 2 {
		t.Fatalf("webhook hits = %d, want 2", got)
	}
}

func TestSubscriptionUsageAlertsAndCooldown(t *testing.T) {
	db := openTestDB(t)
	channels := storage.NewChannels(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monitorLogs := storage.NewMonitorLogs(db)
	notifies := storage.NewNotifications(db)
	cipher, err := crypto.NewCipher("secret")
	if err != nil {
		t.Fatalf("cipher: %v", err)
	}

	var webhookHits atomic.Int32
	webhookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		webhookHits.Add(1)
		var body struct {
			Event string `json:"event"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode webhook: %v", err)
		}
		if body.Event != string(storage.EventSubscriptionDailyLow) &&
			body.Event != string(storage.EventSubscriptionMonthlyLow) &&
			body.Event != string(storage.EventSubscriptionExpiring) {
			t.Fatalf("unexpected event = %q", body.Event)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer webhookSrv.Close()

	if err := notifies.CreateChannel(&storage.NotificationChannel{
		Name:         "webhook",
		Type:         storage.NotifyWebhook,
		ConfigCipher: mustEncrypt(t, cipher, `{"url":"`+webhookSrv.URL+`"}`),
	}); err != nil {
		t.Fatalf("create notify channel: %v", err)
	}

	expiresAt := time.Now().Add(2 * time.Hour).UTC().Format(time.RFC3339)
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/auth/me":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"balance":50}}`))
		case "/api/v1/usage/stats":
			_, _ = w.Write([]byte(`{"code":0,"data":{"total_actual_cost":1}}`))
		case "/api/v1/usage/dashboard/stats":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":{"today_actual_cost":1,"total_actual_cost":2}}`))
		case "/api/v1/subscriptions/progress":
			_, _ = w.Write([]byte(`{"code":0,"message":"success","data":[{"subscription":{"id":9,"group_id":3,"status":"active","starts_at":"2026-01-01T00:00:00Z","expires_at":"` + expiresAt + `","group":{"id":3,"name":"pro"}},"progress":{"id":9,"group_name":"pro","expires_at":"` + expiresAt + `","expires_in_days":0,"daily":{"limit_usd":10,"used_usd":9,"remaining_usd":1,"percentage":90,"window_start":"2026-01-01T00:00:00Z","resets_at":"2026-01-02T00:00:00Z","resets_in_seconds":3600},"weekly":{"limit_usd":0,"used_usd":0,"remaining_usd":0,"percentage":0},"monthly":{"limit_usd":100,"used_usd":96,"remaining_usd":4,"percentage":96,"window_start":"2026-01-01T00:00:00Z","resets_at":"2026-02-01T00:00:00Z","resets_in_seconds":3600}}}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	ch := &storage.Channel{
		Name:                "sub",
		Type:                storage.ChannelTypeSub2API,
		SiteURL:             apiSrv.URL,
		Username:            "u",
		PasswordCipher:      mustEncrypt(t, cipher, `{"access_token":"token"}`),
		CredentialMode:      storage.CredentialModeToken,
		MonitorEnabled:      true,
		SubscriptionEnabled: true,
	}
	if err := channels.Create(ch); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monitorLogs, cipher)
	dispatcher := notify.NewDispatcher(notifies, cipher, slog.New(slog.NewTextHandler(io.Discard, nil)), notify.Policy{
		SubscriptionDailyRemainingThresholdPct:   15,
		SubscriptionWeeklyRemainingThresholdPct:  15,
		SubscriptionMonthlyRemainingThresholdPct: 5,
		SubscriptionExpiryThreshold:              3 * time.Hour,
		SubscriptionAlertCooldown:                time.Hour,
		SendMaxAttempts:                          1,
	})
	svc := NewService(channels, announcements, rates, monitorLogs, channelSvc, dispatcher, slog.New(slog.NewTextHandler(io.Discard, nil)))

	svc.ScanAllBalances(context.Background())
	if got := webhookHits.Load(); got != 3 {
		t.Fatalf("webhook hits = %d, want 3", got)
	}
	svc.ScanAllBalances(context.Background())
	if got := webhookHits.Load(); got != 3 {
		t.Fatalf("webhook hits after cooldown = %d, want 3", got)
	}

	logs, err := notifies.ListLogs(10)
	if err != nil {
		t.Fatalf("list logs: %v", err)
	}
	seen := map[storage.NotificationEvent]bool{}
	for _, log := range logs {
		seen[log.Event] = true
	}
	if !seen[storage.EventSubscriptionDailyLow] || seen[storage.EventSubscriptionWeeklyLow] || !seen[storage.EventSubscriptionMonthlyLow] || !seen[storage.EventSubscriptionExpiring] {
		t.Fatalf("events = %#v", seen)
	}
}

func mustEncrypt(t *testing.T, cipher *crypto.Cipher, plain string) string {
	t.Helper()
	out, err := cipher.Encrypt(plain)
	if err != nil {
		t.Fatalf("encrypt: %v", err)
	}
	return out
}

func jsonNumber(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}
