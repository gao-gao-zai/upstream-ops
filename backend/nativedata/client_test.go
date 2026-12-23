package nativedata

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func testCapabilities() (string, string, string, string, string) {
	material := make([]byte, 160)
	for index := range material {
		material[index] = byte(index)
	}
	encode := func(from int) string { return base64.RawURLEncoding.EncodeToString(material[from : from+32]) }
	return encode(0), encode(32), encode(64), encode(96), encode(128)
}

type rejectedRead struct{}

func (rejectedRead) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("private response"))}, nil
}

func TestReadRejectionOnlyNamesOperationAndStatus(t *testing.T) {
	c := Client{http: &http.Client{Transport: rejectedRead{}}, capability: "private capability"}
	_, err := c.Logs(t.Context(), url.Values{"start": {"private query"}})
	require.EqualError(t, err, "native data request rejected (logs, HTTP 503)")
}

func TestBootstrapNotifyCapability(t *testing.T) {
	read, match, event, automation, notify := testCapabilities()
	base := Bootstrap{Version: 1, Socket: filepath.Join(t.TempDir(), "host-data.sock"), Capability: read, MatchCapability: match, EventCapability: event, AutomationCapability: automation, NotifyCapability: notify}
	client, err := New(base)
	require.NoError(t, err)
	require.True(t, client.CanNotify())
	client.Close()

	without := base
	without.NotifyCapability = ""
	client, err = New(without)
	require.NoError(t, err, "the notification capability is optional")
	require.False(t, client.CanNotify())
	status, err := client.PushNotifyEvents(context.Background(), []byte(`{}`))
	require.Error(t, err)
	require.Zero(t, status)
	client.Close()

	only := Bootstrap{Version: 1, Socket: base.Socket, Capability: read, NotifyCapability: notify}
	client, err = New(only)
	require.NoError(t, err)
	require.True(t, client.CanNotify())
	client.Close()

	for name, value := range map[string]string{
		"same as data":       read,
		"same as match":      match,
		"same as event":      event,
		"same as automation": automation,
		"short":              base64.RawURLEncoding.EncodeToString(make([]byte, 31)),
		"long":               base64.RawURLEncoding.EncodeToString(make([]byte, 33)),
		"padded":             base64.URLEncoding.EncodeToString(make([]byte, 32)),
		"not base64":         strings.Repeat("!", 43),
	} {
		for _, mode := range []string{"socket", "network"} {
			t.Run(mode+"/"+name, func(t *testing.T) {
				invalid := base
				invalid.NotifyCapability = value
				if mode == "network" {
					invalid.Socket, invalid.Origin, invalid.Cluster = "", "https://bridge.example.test", true
					invalid.Gateways = []string{invalid.Origin}
				}
				_, err := New(invalid)
				require.EqualError(t, err, "invalid native notify bootstrap")
			})
		}
	}
}

func TestPushNotifyEvents(t *testing.T) {
	read, _, _, _, notify := testCapabilities()
	socket := filepath.Join(t.TempDir(), "host-data.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	received := make(chan *http.Request, 1)
	bodies := make(chan string, 1)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		received <- r
		bodies <- string(body)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("upstream text that is never read"))
	})}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()

	client, err := New(Bootstrap{Version: 1, Socket: socket, Capability: read, NotifyCapability: notify})
	require.NoError(t, err)
	defer client.Close()
	status, err := client.PushNotifyEvents(context.Background(), []byte(`{"version":1}`))
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, status)
	request := <-received
	require.Equal(t, http.MethodPost, request.Method)
	require.Equal(t, "native", request.Host)
	require.Equal(t, Prefix+"notify-events", request.URL.Path)
	require.Empty(t, request.URL.RawQuery)
	require.Equal(t, "Bearer "+notify, request.Header.Get("Authorization"))
	require.Equal(t, "application/json", request.Header.Get("Content-Type"))
	require.EqualValues(t, len(`{"version":1}`), request.ContentLength)
	require.Equal(t, `{"version":1}`, <-bodies)

	_, err = client.PushNotifyEvents(context.Background(), make([]byte, MaxNotifyBody+1))
	require.Error(t, err, "oversized batches are not sent")
}
