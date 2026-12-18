package config

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/stretchr/testify/require"
)

func TestClusterConfigReplacementAndRevocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	cfg, err := LoadFile(path)
	require.NoError(t, err)
	require.NoError(t, Save(path, cfg))
	cfg.App.Title = "cluster-updated"
	require.NoError(t, Save(path, cfg))
	loaded, err := LoadFile(path)
	require.NoError(t, err)
	require.Equal(t, "cluster-updated", loaded.App.Title)
	original, err := os.ReadFile(path)
	require.NoError(t, err)
	revoked := errors.New("synthetic expired lease")
	egress.SetClusterLeaseCheck(func(context.Context) error { return revoked })
	defer egress.SetClusterLeaseCheck(nil)
	cfg.App.Title = "stale-owner"
	require.ErrorIs(t, Save(path, cfg), revoked)
	actual, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, original, actual)
}

func TestManagedConfigurationEncryptsSecretsAndRequiresMasterKey(t *testing.T) {
	t.Setenv("MANAGED_MODE", "true")
	t.Setenv("APP_SECRET", "synthetic-managed-master-key")
	cfg, err := LoadFile(filepath.Join(t.TempDir(), "missing.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Auth.Password = "synthetic-admin-password"
	cfg.Auth.TokenSecret = "synthetic-auth-token-secret"
	cfg.Database.Password = "synthetic-database-password"
	cfg.Proxy.Password = "synthetic-proxy-password"
	path := filepath.Join(t.TempDir(), "managed.yaml")
	if err := Save(path, cfg); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{cfg.Security.AppSecret, cfg.Auth.Password, cfg.Auth.TokenSecret, cfg.Database.Password, cfg.Proxy.Password} {
		if strings.Contains(string(data), secret) {
			t.Fatal("managed configuration leaked a plaintext secret")
		}
	}
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Auth.Password != cfg.Auth.Password || loaded.Auth.TokenSecret != cfg.Auth.TokenSecret || loaded.Database.Password != cfg.Database.Password || loaded.Proxy.Password != cfg.Proxy.Password || loaded.Security.AppSecret != cfg.Security.AppSecret {
		t.Fatal("managed secrets did not round-trip")
	}
	// Saving must not mutate the running configuration.
	if cfg.Auth.Password != "synthetic-admin-password" {
		t.Fatal("Save mutated configuration")
	}
	t.Setenv("APP_SECRET", "synthetic-wrong-key")
	if _, err := LoadFile(path); err == nil {
		t.Fatal("wrong master key accepted")
	}
	t.Setenv("APP_SECRET", "")
	if _, err := LoadFile(path); err == nil {
		t.Fatal("missing master key accepted")
	}
	if err := Save(path, cfg); err == nil {
		t.Fatal("saved without master key")
	}
}

func TestLoadAppliesUpstreamDefaults(t *testing.T) {
	cfg, err := LoadFile(filepath.Join(t.TempDir(), "missing.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if cfg.Upstream.TimeoutSeconds != DefaultUpstreamTimeoutSeconds {
		t.Fatalf("timeout seconds = %d", cfg.Upstream.TimeoutSeconds)
	}
	if cfg.Upstream.UserAgent != DefaultUpstreamUserAgent {
		t.Fatalf("user agent = %q", cfg.Upstream.UserAgent)
	}
}

func TestLoadEnablesAuthenticationByDefault(t *testing.T) {
	cfg, err := LoadFile(filepath.Join(t.TempDir(), "missing.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if !cfg.Auth.Enabled {
		t.Fatal("authentication must be enabled by default")
	}
}

func TestUpstreamConfigWithDefaultsKeepsCustomUserAgent(t *testing.T) {
	cfg := UpstreamConfig{
		TimeoutSeconds: 0,
		UserAgent:      "custom-agent",
	}.WithDefaults()
	if cfg.TimeoutSeconds != DefaultUpstreamTimeoutSeconds {
		t.Fatalf("timeout seconds = %d", cfg.TimeoutSeconds)
	}
	if cfg.UserAgent != "custom-agent" {
		t.Fatalf("user agent = %q", cfg.UserAgent)
	}
}

func TestNotificationsDelegatedEventsValidationAndLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.yaml")
	cfg, err := LoadFile(path)
	require.NoError(t, err)
	require.NotNil(t, cfg.Notifications.DelegatedEvents)
	require.Empty(t, cfg.Notifications.DelegatedEvents)

	valid, err := ValidateDelegatedEvents([]string{"monitor_failed", "balance_low", "balance_low", " login_failed "})
	require.NoError(t, err)
	require.Equal(t, []string{"balance_low", "login_failed", "monitor_failed"}, valid)

	_, err = ValidateDelegatedEvents([]string{"balance_low", "rate_changed"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "rate_changed")

	_, err = ValidateDelegatedEvents([]string{"unknown_event"})
	require.Error(t, err)

	// Hand-edited YAML with unknown/non-delegatable entries is sanitized on load.
	rawPath := filepath.Join(t.TempDir(), "hand-edited.yaml")
	require.NoError(t, os.WriteFile(rawPath, []byte("notifications:\n  delegatedEvents:\n    - monitor_failed\n    - rate_changed\n    - bogus\n    - balance_low\n"), 0o600))
	loaded, err := LoadFile(rawPath)
	require.NoError(t, err)
	require.Equal(t, []string{"balance_low", "monitor_failed"}, loaded.Notifications.DelegatedEvents)
}
