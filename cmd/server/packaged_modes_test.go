//go:build linux

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Run the actual host-built artifacts in a network namespace with only lo.
// Neither process inherits the developer's environment or working directory.
func TestPackagedModes(t *testing.T) {
	for _, mode := range []string{"standalone", "managed"} {
		t.Run(mode, func(t *testing.T) {
			bin := os.Getenv("TEST_OPS_" + strings.ToUpper(mode) + "_BINARY")
			if bin == "" {
				t.Skip("supply the corresponding host-built binary")
			}
			require.True(t, filepath.IsAbs(bin))
			interfaces, err := net.Interfaces()
			require.NoError(t, err)
			require.Len(t, interfaces, 1, "run inside an isolated loopback-only network namespace")
			require.NotZero(t, interfaces[0].Flags&net.FlagLoopback)
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, bin, "-config", "config.yaml")
			cmd.Dir = dir
			cmd.Env = []string{
				"HOME=" + dir, "DATABASE_DRIVER=sqlite", "DATABASE_PATH=health.db",
				"APP_SECRET=" + rand.Text() + rand.Text(), "ADMIN_PASSWORD=" + rand.Text() + "aA1!",
				"AUTH_ENABLED=true", "SERVER_MODE=release", "SERVER_PORT=18418",
				"EXTERNAL_API_ENABLED=false",
			}
			base, prefix := "http://127.0.0.1:18418", "/"
			var nonce, challenge string
			tr := &http.Transport{}
			defer tr.CloseIdleConnections()
			if mode == "managed" {
				prefix = "/upstreamops-app/"
				socket := filepath.Join(dir, "ops.sock")
				cmd.Args = append(cmd.Args, "-managed-unix", socket, "-native-auth-stdin")
				pub, private, err := ed25519.GenerateKey(rand.Reader)
				require.NoError(t, err)
				nonce, challenge = hostChallenge(private)
				cmd.Stdin = strings.NewReader(fmt.Sprintf(`{"version":1,"public_key":"%s"}`, base64.RawURLEncoding.EncodeToString(pub)))
				tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", socket)
				}
			}
			require.NoError(t, cmd.Start())
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			defer func() {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				require.NoError(t, <-done, "process must shut down cleanly")
			}()
			client := &http.Client{Transport: tr, Timeout: 2 * time.Second}
			require.Eventually(t, func() bool {
				resp, err := client.Get(base + "/healthz")
				if err != nil {
					return false
				}
				defer resp.Body.Close()
				return resp.StatusCode == http.StatusOK
			}, 15*time.Second, 100*time.Millisecond)
			get := func(path string, status int) string {
				t.Helper()
				resp, err := client.Get(base + path)
				require.NoError(t, err)
				defer resp.Body.Close()
				require.Equal(t, status, resp.StatusCode, path)
				body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
				require.NoError(t, err)
				return string(body)
			}
			get("/api/channels", http.StatusUnauthorized)
			if mode == "managed" {
				get("/native-capabilities", http.StatusUnauthorized)
				req, err := http.NewRequest(http.MethodGet, base+"/native-capabilities", nil)
				require.NoError(t, err)
				req.Header.Set("X-NewAPI-UpstreamOps-Capabilities", challenge)
				reply, err := client.Do(req)
				require.NoError(t, err)
				body, err := io.ReadAll(io.LimitReader(reply.Body, 1025))
				reply.Body.Close()
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, reply.StatusCode)
				require.LessOrEqual(t, len(body), 1024)
				require.JSONEq(t, `{"version":1,"authorization_version":2,"native_auth":true,"nonce":"`+nonce+`"}`, string(body))
				conn, err := net.DialTimeout("tcp", "127.0.0.1:18418", time.Second)
				if err == nil {
					conn.Close()
					t.Fatal("managed process unexpectedly opened a TCP listener")
				}
			}
			html := get("/", http.StatusOK)
			entry := regexp.MustCompile(`src="([^"]+\.js)"`).FindStringSubmatch(html)
			require.Len(t, entry, 2)
			require.True(t, strings.HasPrefix(entry[1], prefix+"assets/"), entry[1])
			// The gateway strips the prefix when forwarding to the Unix socket.
			js := get("/"+strings.TrimPrefix(entry[1], prefix), http.StatusOK)
			require.NotEmpty(t, js)
			require.NotEqual(t, html, js)
		})
	}
}
