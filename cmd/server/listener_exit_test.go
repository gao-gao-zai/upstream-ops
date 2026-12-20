//go:build linux

package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/stretchr/testify/require"
)

// Exercise the actual worker cleanup stack in a separate process. A direct
// os.Exit(1) from a listener also returns status 1 but skips the return marker.
func TestRunServerListenerFailure(t *testing.T) {
	const child = "UPSTREAMOPS_TEST_LISTENER_FAILURE"
	if scenario := os.Getenv(child); scenario != "" {
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
		os.Args = []string{os.Args[0], "-config", "config.yaml"}
		switch scenario {
		case "simultaneous":
			// The parent directory is deliberately absent for all three binds.
			os.Args = append(os.Args, "-managed-unix", "missing/admin.sock",
				"-health-unix", "missing/health.sock", "-external-unix", "missing/external.sock")
		case "partial":
			os.Args = append(os.Args, "-managed-unix", "missing/admin.sock",
				"-health-unix", "health.sock", "-external-unix", "external.sock")
		case "success":
			os.Args = append(os.Args, "-managed-unix", "admin.sock",
				"-health-unix", "health.sock", "-external-unix", "external.sock")
			go stopAfterReady()
		case "scheduler", "invalid-config":
			os.Args = append(os.Args, "-managed-unix", "admin.sock")
			code := runWorker(func() { fmt.Println("armed shutdown deadline") })
			fmt.Println("runWorker returned after cleanup")
			os.Exit(code)
		default:
			os.Args = append(os.Args, "-managed-unix", "admin.sock", "-health-unix", "health.sock")
		}
		code := runServer()
		fmt.Println("runServer returned after cleanup")
		os.Exit(code)
	}

	bin, err := os.Executable()
	require.NoError(t, err)
	for _, tc := range []struct {
		scenario string
		failures []string
	}{
		{"simultaneous", []string{"http server error", "managed health server error", "external API server error"}},
		{"partial", []string{"http server error"}},
		{"missing-external", []string{"managed external API requires a private Unix socket"}},
		{"scheduler", []string{"start scheduler failed"}},
		{"invalid-config", []string{"load config failed"}},
		{"success", nil},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "-test.run=^TestRunServerListenerFailure$")
			cmd.Dir = t.TempDir()
			cmd.Env = []string{
				child + "=" + tc.scenario, "HOME=" + cmd.Dir,
				"DATABASE_DRIVER=sqlite", "DATABASE_PATH=worker.db",
				"APP_SECRET=" + rand.Text() + rand.Text(), "ADMIN_PASSWORD=" + rand.Text() + "aA1!",
				"AUTH_ENABLED=true", "SERVER_MODE=release", "EXTERNAL_API_ENABLED=true",
			}
			if tc.scenario == "scheduler" {
				cmd.Env = append(cmd.Env, "SCHEDULER_BALANCECRON=invalid")
			}
			if tc.scenario == "invalid-config" {
				require.NoError(t, os.WriteFile(filepath.Join(cmd.Dir, "config.yaml"), []byte("server: ["), 0o600))
			}
			output, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err())
			logs := string(output)
			for _, socket := range []string{"admin.sock", "health.sock", "external.sock"} {
				require.NoFileExists(t, filepath.Join(cmd.Dir, socket))
			}
			if tc.scenario == "success" {
				require.NoError(t, err)
				require.Contains(t, logs, "shutdown signal received")
				require.Equal(t, []string{"system.started", "system.shutdown"}, lifecycleEvents(t, cmd.Dir))
				return
			}
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, 1, exit.ExitCode())
			if tc.scenario != "invalid-config" {
				require.Empty(t, lifecycleEvents(t, cmd.Dir))
			}
			require.NotContains(t, logs, "server listening")
			for _, message := range tc.failures {
				require.Truef(t, strings.Contains(logs, message), "missing worker log %q", message)
			}
			steps := []string{"shutting down after listener failure", "scheduler stopped", "strategy event triggers stopped", "runServer returned after cleanup"}
			if tc.scenario == "scheduler" || tc.scenario == "invalid-config" {
				require.Equal(t, 1, strings.Count(logs, "armed shutdown deadline"))
				steps = []string{"armed shutdown deadline", tc.failures[0], "runWorker returned after cleanup"}
			}
			for _, message := range steps {
				_, rest, found := strings.Cut(logs, message)
				require.Truef(t, found, "missing or out-of-order shutdown log %q", message)
				logs = rest
			}
		})
	}
}

func lifecycleEvents(t *testing.T, dir string) []string {
	t.Helper()
	db, err := storage.Open(storage.DBConfig{Driver: storage.DBDriverSQLite, Path: filepath.Join(dir, "worker.db")})
	require.NoError(t, err)
	conn, err := db.DB()
	require.NoError(t, err)
	defer conn.Close()
	var types []string
	require.NoError(t, db.Model(&storage.EventRecord{}).
		Where("type IN ?", []string{"system.started", "system.shutdown"}).
		Order("sequence").Pluck("type", &types).Error)
	return types
}

// Only used by the isolated worker process in the successful control case.
func stopAfterReady() {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", "admin.sock")
	}}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 2 * time.Second}
	for {
		resp, err := client.Get("http://worker/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
}
