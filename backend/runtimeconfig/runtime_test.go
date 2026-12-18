package runtimeconfig

import (
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

type fakeHTTPConfigConnector struct {
	cfg connector.HTTPConfig
}

func (f *fakeHTTPConfigConnector) SetHTTPConfig(cfg connector.HTTPConfig) {
	f.cfg = cfg
}

func TestApplyFromFileUpdatesUpstreamConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		Scheduler: config.SchedulerConfig{
			BalanceCron: "",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
		Upstream: config.UpstreamConfig{
			TimeoutSeconds: 45,
			UserAgent:      "custom-agent",
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	channelSvc := channel.NewService(nil, nil, nil, nil, nil, nil)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	mgr := New(
		path,
		"",
		log,
		nil,
		channelSvc,
		nil, // signer
		nil, // identitySvc
		nil, // schedulerSvc
		config.ProxyConfig{},
		config.UpstreamConfig{},
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, pcfg, nil, nil, nil, log)
		},
	)

	result, err := mgr.ApplyFromFile()
	if err != nil {
		t.Fatalf("ApplyFromFile: %v", err)
	}
	if len(result.AppliedSections) == 0 {
		t.Fatalf("applied sections empty")
	}
	if got := mgr.CurrentUpstream(); got.TimeoutSeconds != 45 || got.UserAgent != "custom-agent" {
		t.Fatalf("current upstream = %#v", got)
	}

	conn := &fakeHTTPConfigConnector{}
	channelSvc.ApplyHTTPConfig(conn)
	if conn.cfg.Timeout != 45*time.Second {
		t.Fatalf("timeout = %s", conn.cfg.Timeout)
	}
	if conn.cfg.UserAgent != "custom-agent" {
		t.Fatalf("user agent = %q", conn.cfg.UserAgent)
	}
}

func TestApplyFromFileHonorsEnvironmentOverrides(t *testing.T) {
	t.Setenv("AUTH_ENABLED", "true")
	t.Setenv("ADMIN_USERNAME", "env-admin")
	t.Setenv("ADMIN_PASSWORD", "env-password")
	t.Setenv("AUTH_TOKEN_SECRET", "")

	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		Auth: config.AuthConfig{
			Enabled:  false,
			Username: "file-admin",
			Password: "file-password",
		},
		Scheduler: config.SchedulerConfig{
			BalanceCron: "",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	// 预置一个签名器模拟 AUTH_ENABLED=false 启动；apply 后应被环境变量覆盖为新签名器。
	mgr := New(
		path,
		"security-secret-that-is-at-least-32-bytes",
		log,
		nil,
		nil,
		nil,
		nil,
		nil,
		config.ProxyConfig{},
		config.UpstreamConfig{},
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, pcfg, nil, nil, nil, log)
		},
	)

	if _, err := mgr.ApplyFromFile(); err != nil {
		t.Fatalf("ApplyFromFile: %v", err)
	}
	if !mgr.AuthEnabled() {
		t.Fatal("AUTH_ENABLED 环境变量未生效：apply 后鉴权仍关闭")
	}
	signer := mgr.CurrentSigner()
	if signer == nil {
		t.Fatal("CurrentSigner 为 nil；AUTH_ENABLED 覆盖被忽略")
	}
	// 签名器可用即可：签一对 token 验证往返。
	token, _, err := signer.Sign(auth.Claims{Sub: "1", Ver: 1})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if _, err := signer.Verify(token); err != nil {
		t.Fatalf("Verify: %v", err)
	}
}

func TestApplyFromFileDoesNotPartiallyApplyWhenSchedulerIsInvalid(t *testing.T) {
	t.Setenv("AUTH_ENABLED", "false")

	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		App: config.AppConfig{NotificationPrefix: "[new] "},
		Scheduler: config.SchedulerConfig{
			BalanceCron: "invalid cron",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
		Notifications: config.NotificationsConfig{SendMaxAttempts: 5},
		Upstream: config.UpstreamConfig{
			TimeoutSeconds: 45,
			UserAgent:      "new-agent",
		},
	}
	if err := config.Save(path, cfg); err != nil {
		t.Fatalf("save config: %v", err)
	}

	oldUpstream := config.UpstreamConfig{TimeoutSeconds: 20, UserAgent: "old-agent"}
	channelSvc := channel.NewService(nil, nil, nil, nil, nil, nil)
	channelSvc.UpdateUpstreamConfig(oldUpstream)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dispatcher := notify.NewDispatcher(nil, nil, log, notify.Policy{
		NotificationPrefix: "[old] ",
		SendMaxAttempts:    2,
	})
	mgr := New(
		path,
		"",
		log,
		dispatcher,
		channelSvc,
		nil, // signer
		nil, // identitySvc
		nil, // schedulerSvc
		config.ProxyConfig{},
		oldUpstream,
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, pcfg, nil, nil, nil, log)
		},
	)

	if _, err := mgr.ApplyFromFile(); err == nil {
		t.Fatal("ApplyFromFile error is nil for invalid cron")
	}

	conn := &fakeHTTPConfigConnector{}
	channelSvc.ApplyHTTPConfig(conn)
	if conn.cfg.Timeout != 20*time.Second || conn.cfg.UserAgent != "old-agent" {
		t.Fatalf("channel service was partially updated: %#v", conn.cfg)
	}
	policy := dispatcher.Policy()
	if policy.NotificationPrefix != "[old] " || policy.SendMaxAttempts != 2 {
		t.Fatalf("dispatcher policy was partially updated: %#v", policy)
	}
}

func TestApplyFromFileUpdatesDelegatedEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg := &config.Config{
		Scheduler: config.SchedulerConfig{
			BalanceCron: "",
			RateCron:    "",
			Retention:   config.RetentionConfig{Cron: ""},
		},
		Notifications: config.NotificationsConfig{
			SendMaxAttempts: 2,
			DelegatedEvents: []string{"monitor_failed", "balance_low"},
		},
	}
	require.NoError(t, config.Save(path, cfg))

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	dispatcher := notify.NewDispatcher(nil, nil, log, notify.Policy{SendMaxAttempts: 1})
	mgr := New(
		path,
		"",
		log,
		dispatcher,
		nil,
		nil,
		nil,
		nil,
		config.ProxyConfig{},
		config.UpstreamConfig{},
		func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
			return scheduler.New(scfg, nil, nil, nil, nil, nil, nil, nil, pcfg, nil, nil, nil, log)
		},
	)

	_, err := mgr.ApplyFromFile()
	require.NoError(t, err)
	require.Equal(t, []storage.NotificationEvent{storage.EventBalanceLow, storage.EventMonitorFailed}, dispatcher.Policy().DelegatedEvents)
}
