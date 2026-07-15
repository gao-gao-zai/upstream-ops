package config

import (
	"path/filepath"
	"testing"
)

func TestLoadAppliesExternalAPIDefaults(t *testing.T) {
	cfg, err := LoadFile(filepath.Join(t.TempDir(), "missing.yaml"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if cfg.ExternalAPI.Enabled {
		t.Fatal("external API must be disabled by default")
	}
	if cfg.ExternalAPI.Host != "0.0.0.0" || cfg.ExternalAPI.Port != 8420 {
		t.Fatalf("external API address = %s:%d", cfg.ExternalAPI.Host, cfg.ExternalAPI.Port)
	}
	if cfg.ExternalAPI.ClientQueueSize != 512 || cfg.ExternalAPI.ReplayLimit != 1000 {
		t.Fatalf("external API limits = %#v", cfg.ExternalAPI)
	}
}
