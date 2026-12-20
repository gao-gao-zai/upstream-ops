//go:build linux

package main

import (
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Exercise the actual worker cleanup stack in a separate process. A direct
// os.Exit(1) from a listener also returns status 1 but skips the return marker.
func TestRunServerListenerFailure(t *testing.T) {
	const child = "UPSTREAMOPS_TEST_LISTENER_FAILURE"
	if scenario := os.Getenv(child); scenario != "" {
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
		os.Args = []string{os.Args[0], "-config", "config.yaml"}
		if scenario == "simultaneous" {
			// The parent directory is deliberately absent for all three binds.
			os.Args = append(os.Args, "-managed-unix", "missing/admin.sock",
				"-health-unix", "missing/health.sock", "-external-unix", "missing/external.sock")
		} else {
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
		{"missing-external", []string{"managed external API requires a private Unix socket"}},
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
			output, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err())
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, 1, exit.ExitCode())
			logs := string(output)
			for _, message := range tc.failures {
				require.Truef(t, strings.Contains(logs, message), "missing worker log %q", message)
			}
			for _, message := range []string{"shutting down after listener failure", "scheduler stopped", "strategy event triggers stopped", "runServer returned after cleanup"} {
				_, rest, found := strings.Cut(logs, message)
				require.Truef(t, found, "missing or out-of-order shutdown log %q", message)
				logs = rest
			}
			for _, socket := range []string{"admin.sock", "health.sock"} {
				require.NoFileExists(t, filepath.Join(cmd.Dir, socket))
			}
		})
	}
}
