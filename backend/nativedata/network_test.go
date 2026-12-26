package nativedata

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNetworkReadsFailOverButCommandsStayPinned(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		require.Equal(t, "9", r.Header.Get("X-NewAPI-UpstreamOps-Term"))
		w.WriteHeader(200)
	}))
	defer server.Close()
	dead := httptest.NewTLSServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()
	transport := server.Client().Transport.(*http.Transport)
	defer transport.CloseIdleConnections()
	c := &Client{transport: transport}
	n := &networkClient{client: c, currentOrigin: deadURL, gateways: []string{deadURL, server.URL}, owner: "network:fixture", term: 9}
	request, _ := http.NewRequest("GET", "http://native"+Prefix+"capabilities", nil)
	response, err := n.RoundTrip(request)
	require.NoError(t, err)
	response.Body.Close()
	require.EqualValues(t, 1, calls.Load())
	mutation, _ := http.NewRequestWithContext(WithGatewayOrigin(context.Background(), deadURL), "PATCH", "http://native"+Prefix+"control/state", strings.NewReader(`{"command_id":"fixture"}`))
	mutation.Header.Set("Idempotency-Key", "fixture-command-key")
	_, err = n.RoundTrip(mutation)
	require.Error(t, err)
	require.EqualValues(t, 1, calls.Load(), "a confirmed command cannot move to a gateway that lacks its grant")
	n.currentOrigin = deadURL
	post, err := http.NewRequest("POST", "http://native"+Prefix+"automation/control", strings.NewReader(`{"command_id":"fixture"}`))
	require.NoError(t, err)
	post.Header.Set("Idempotency-Key", "fixture-command-key")
	_, err = n.RoundTrip(post)
	require.Error(t, err)
	assert.EqualValues(t, 1, calls.Load(), "an ordinary replayable POST cannot move between gateways")
	unknown, _ := http.NewRequestWithContext(WithGatewayOrigin(context.Background(), "https://untrusted.example.test"), "GET", "http://native"+Prefix+"snapshot", nil)
	_, err = n.RoundTrip(unknown)
	require.Error(t, err)
	require.EqualValues(t, 1, calls.Load())
}

func TestNetworkBootstrapNotifyCapability(t *testing.T) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		DNSNames: []string{"bridge.example.test"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}, IsCA: true, BasicConstraintsValid: true}
	certificate, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	require.NoError(t, err)
	key, err := x509.MarshalPKCS8PrivateKey(private)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})
	identity, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(certPEM))
	directory := t.TempDir()
	certFile, keyFile := filepath.Join(directory, "bridge.crt"), filepath.Join(directory, "bridge.key")
	require.NoError(t, os.WriteFile(certFile, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyFile, keyPEM, 0600))
	read, match, event, automation, notify := testCapabilities()
	var notifications atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, uint16(tls.VersionTLS13), r.TLS.Version)
		assert.NotEmpty(t, r.TLS.VerifiedChains)
		if r.URL.Path == Prefix+"lease" {
			assert.Equal(t, "Bearer "+automation, r.Header.Get("Authorization"))
			var lease struct{ Owner string }
			if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&lease)) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"owner": lease.Owner, "term": 1}))
			return
		}
		assert.Equal(t, Prefix+"notify-events", r.URL.Path)
		assert.Equal(t, "Bearer "+notify, r.Header.Get("Authorization"))
		notifications.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{identity}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	for _, capability := range []string{"", notify} {
		input := Bootstrap{Version: 1, Cluster: true, Origin: server.URL, Gateways: []string{server.URL}, TLSCert: certFile, TLSKey: keyFile, TLSCA: certFile, PeerName: "bridge.example.test",
			Capability: read, MatchCapability: match, EventCapability: event, AutomationCapability: automation, NotifyCapability: capability}
		client, err := New(input)
		require.NoError(t, err)
		assert.Equal(t, capability != "", client.CanNotify())
		status, pushErr := client.PushNotifyEvents(t.Context(), []byte(`{"version":1}`))
		client.Close()
		if capability == "" {
			require.Error(t, pushErr)
			assert.Zero(t, status)
		} else {
			require.NoError(t, pushErr)
			assert.Equal(t, http.StatusNoContent, status)
		}
	}
	assert.EqualValues(t, 1, notifications.Load(), "a network bootstrap without notify capability cannot send notifications")
}

func TestNetworkNotifyFailsOverWithUnchangedBatch(t *testing.T) {
	for _, test := range []struct {
		name       string
		status     int
		nextStatus int
		retry      bool
		group      bool
	}{
		{name: "network error", retry: true},
		{name: "response lost", status: -1, retry: true},
		{name: "internal error", status: 500, retry: true},
		{name: "bad gateway", status: 502, retry: true},
		{name: "lease unavailable", status: 503, retry: true},
		{name: "gateway timeout", status: 504, retry: true},
		{name: "bad request", status: 400},
		{name: "old gateway rejects group envelope", status: 400, retry: true, group: true},
		{name: "unauthorized", status: 401, retry: true},
		{name: "forbidden", status: 403},
		{name: "not found", status: 404, retry: true},
		{name: "all unauthorized", status: 401, nextStatus: 401, retry: true},
		{name: "all not found", status: 404, nextStatus: 404, retry: true},
		{name: "unauthorized then not found", status: 401, nextStatus: 404, retry: true},
		{name: "not found then unauthorized", status: 404, nextStatus: 401, retry: true},
		{name: "conflict", status: 409},
		{name: "not implemented", status: 501},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, _, _, notify := testCapabilities()
			nextStatus := test.nextStatus
			if nextStatus == 0 {
				nextStatus = http.StatusNoContent
			}
			body := `{"version":1,"source":"fixture-source","events":[{"id":"same-event-id","sequence":17}]}`
			if test.group {
				body = `{"version":2,"source":"fixture-source","events":[{"id":"group-event-id","sequence":1,"type":"downstream.group.fault"}]}`
			}
			firstBodies, secondBodies := make(chan string, 2), make(chan string, 2)
			first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				firstBodies <- string(data)
				if test.status == -1 {
					connection, _, err := w.(http.Hijacker).Hijack()
					if assert.NoError(t, err) {
						assert.NoError(t, connection.Close())
					}
					return
				}
				w.WriteHeader(test.status)
			}))
			t.Cleanup(first.Close)
			if test.status == 0 {
				first.Close()
			}
			second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				secondBodies <- string(data)
				assert.Equal(t, "Bearer "+notify, r.Header.Get("Authorization"))
				assert.Equal(t, "network:fixture", r.Header.Get("X-NewAPI-UpstreamOps-Owner"))
				assert.Equal(t, "9", r.Header.Get("X-NewAPI-UpstreamOps-Term"))
				w.WriteHeader(nextStatus)
			}))
			t.Cleanup(second.Close)
			transport := second.Client().Transport.(*http.Transport)
			t.Cleanup(transport.CloseIdleConnections)
			client := &Client{transport: transport, notifyCapability: notify}
			network := &networkClient{client: client, currentOrigin: first.URL, gateways: []string{first.URL, second.URL}, owner: "network:fixture", term: 9}
			client.network, client.http = network, &http.Client{Transport: network}
			status, err := client.PushNotifyEvents(t.Context(), []byte(body))
			require.NoError(t, err)
			if test.status != 0 {
				require.Len(t, firstBodies, 1)
				assert.Equal(t, body, <-firstBodies)
			}
			if test.retry {
				assert.Equal(t, nextStatus, status, "the final gateway status is returned even when every gateway rejects the batch")
				require.Len(t, secondBodies, 1)
				assert.Equal(t, body, <-secondBodies, "a resend retains the exact payload and event ID")
			} else {
				assert.Equal(t, test.status, status)
				assert.Empty(t, secondBodies, "a deterministic rejection stays with its original gateway")
			}
		})
	}
}

func TestNetworkNotifyReservesTimeForFailover(t *testing.T) {
	firstCanceled := make(chan struct{})
	first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
		close(firstCanceled)
	}))
	t.Cleanup(first.Close)
	second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	t.Cleanup(second.Close)
	_, _, _, _, notify := testCapabilities()
	transport := second.Client().Transport.(*http.Transport)
	t.Cleanup(transport.CloseIdleConnections)
	client := &Client{transport: transport, notifyCapability: notify}
	network := &networkClient{client: client, currentOrigin: first.URL, gateways: []string{first.URL, second.URL}, owner: "network:fixture", term: 1}
	client.network, client.http = network, &http.Client{Transport: network}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	status, err := client.PushNotifyEvents(ctx, []byte(`{"version":1}`))
	require.NoError(t, err, "an unresponsive first gateway must leave time for the second")
	assert.Equal(t, http.StatusNoContent, status)
	select {
	case <-firstCanceled:
	case <-ctx.Done():
		t.Fatal("the stalled attempt was not canceled")
	}
}

func TestNetworkNotifyFailoverIsRestrictedToItsCapabilityAndEndpoint(t *testing.T) {
	read, _, _, _, notify := testCapabilities()
	for _, test := range []struct {
		name   string
		method string
		path   string
		token  string
		replay bool
		pinned bool
		status int
	}{
		{name: "control", method: "POST", path: "automation/control", token: notify, replay: true},
		{name: "query", method: "POST", path: "notify-events?other=1", token: notify, replay: true},
		{name: "wrong method", method: "PUT", path: "notify-events", token: notify, replay: true},
		{name: "wrong capability", method: "POST", path: "notify-events", token: read, replay: true},
		{name: "wrong capability unauthorized", method: "POST", path: "notify-events", token: read, replay: true, status: http.StatusUnauthorized},
		{name: "wrong capability not found", method: "POST", path: "notify-events", token: read, replay: true, status: http.StatusNotFound},
		{name: "pinned unauthorized", method: "POST", path: "notify-events", token: notify, replay: true, pinned: true, status: http.StatusUnauthorized},
		{name: "pinned not found", method: "POST", path: "notify-events", token: notify, replay: true, pinned: true, status: http.StatusNotFound},
		{name: "no replay body", method: "POST", path: "notify-events", token: notify},
	} {
		t.Run(test.name, func(t *testing.T) {
			status := test.status
			if status == 0 {
				status = http.StatusServiceUnavailable
			}
			first := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
			t.Cleanup(first.Close)
			var calls atomic.Int32
			second := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(second.Close)
			transport := first.Client().Transport.(*http.Transport)
			t.Cleanup(transport.CloseIdleConnections)
			client := &Client{transport: transport, notifyCapability: notify}
			network := &networkClient{client: client, currentOrigin: first.URL, gateways: []string{first.URL, second.URL}, owner: "network:fixture", term: 1}
			request, err := http.NewRequestWithContext(t.Context(), test.method, "http://native"+Prefix+test.path, strings.NewReader(`{"version":1}`))
			require.NoError(t, err)
			request.Header.Set("Authorization", "Bearer "+test.token)
			request.Header.Set("Content-Type", "application/json")
			if !test.replay {
				request.GetBody = nil
			}
			if test.pinned {
				request = request.WithContext(WithGatewayOrigin(request.Context(), first.URL))
			}
			response, err := network.RoundTrip(request)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			assert.Equal(t, status, response.StatusCode)
			assert.Zero(t, calls.Load(), "pinned, unrelated or non-replayable mutations cannot fail over")
		})
	}
}

func TestNetworkEventFallbackUsesSameDurableSource(t *testing.T) {
	var upgrades, reads atomic.Int32
	now := time.Now().Unix()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ws") {
			upgrades.Add(1)
			http.NotFound(w, r)
			return
		}
		require.Equal(t, Prefix+"log-events", r.URL.Path)
		reads.Add(1)
		_ = json.NewEncoder(w).Encode(LogEvents{SourceID: "same-durable-source", StartedAt: now, RetainedFrom: now, ObservedAt: now, Items: []LogEvent{{ID: 1, Log: Log{ID: 2, Type: 2, HealthOutcome: "unknown"}}}})
	}))
	defer server.Close()
	transport := server.Client().Transport.(*http.Transport)
	defer transport.CloseIdleConnections()
	c := &Client{transport: transport, capability: "fixture-read", eventCapability: "fixture-event"}
	n := &networkClient{client: c, currentOrigin: server.URL, gateways: []string{server.URL}, owner: "network:fixture", term: 1}
	c.network = n
	c.http = &http.Client{Transport: n, Timeout: 3 * time.Second}
	for range 2 {
		page, err := c.LogEvents(t.Context())
		require.NoError(t, err)
		require.Equal(t, "same-durable-source", page.SourceID)
		require.Equal(t, "unknown", page.Items[0].Log.HealthOutcome)
	}
	require.EqualValues(t, 1, upgrades.Load(), "failed upgrade backs off rather than reconnecting for each batch")
	require.EqualValues(t, 2, reads.Load(), "fallback replays the durable event contract")
}
