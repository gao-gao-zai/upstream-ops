package nativedata

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/net/websocket"
)

type gatewayContextKey struct{}

func (c *Client) NetworkInstance() string {
	if c.network == nil {
		return ""
	}
	return strings.TrimPrefix(c.network.owner, "network:")
}

func (c *Client) NetworkLeaseDone() <-chan struct{} {
	if c.network == nil {
		return nil
	}
	return c.network.done
}

// Only set from a successfully verified, instance-bound native assertion.
func WithGatewayOrigin(ctx context.Context, origin string) context.Context {
	return context.WithValue(ctx, gatewayContextKey{}, origin)
}

func BridgeOrigin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || len(raw) > 512 || strings.HasSuffix(u.Host, ":") {
		return "", errors.New("invalid HTTPS bridge origin")
	}
	if u.Port() != "" {
		port, err := strconv.Atoi(u.Port())
		if err != nil || port < 1 || port > 65535 {
			return "", errors.New("invalid bridge port")
		}
	}
	if "https://"+strings.ToLower(u.Host) != raw {
		return "", errors.New("noncanonical bridge origin")
	}
	return raw, nil
}

func BridgeTLS(cert, key, ca, peer string) (*tls.Config, error) {
	identity, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, errors.New("bridge TLS identity unavailable")
	}
	pem, err := os.ReadFile(ca)
	pool := x509.NewCertPool()
	if err != nil || !pool.AppendCertsFromPEM(pem) || peer == "" {
		return nil, errors.New("bridge TLS trust unavailable")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{identity}, RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert,
		VerifyConnection: func(s tls.ConnectionState) error {
			if len(s.VerifiedChains) == 0 || len(s.PeerCertificates) == 0 {
				return errors.New("unverified bridge peer")
			}
			return s.PeerCertificates[0].VerifyHostname(peer)
		}}, nil
}

type networkClient struct {
	client        *Client
	origin        string
	currentOrigin string
	gateways      []string
	owner         string
	term          int64
	mu            sync.RWMutex
	lost          bool
	stop          chan struct{}
	done          chan struct{}
	once          sync.Once
	eventMu       sync.Mutex
	event         *websocket.Conn
	nextEventDial time.Time
}

func newNetworkClient(input Bootstrap) (*Client, error) {
	if input.Socket != "" || !input.Cluster || input.MatchCapability == "" || input.EventCapability == "" || input.AutomationCapability == "" || len(input.Gateways) < 1 || len(input.Gateways) > 100 {
		return nil, errors.New("invalid network native configuration")
	}
	if _, err := BridgeOrigin(input.Origin); err != nil {
		return nil, err
	}
	for _, origin := range input.Gateways {
		if _, err := BridgeOrigin(origin); err != nil {
			return nil, err
		}
	}
	if !slices.Contains(input.Gateways, input.Origin) {
		return nil, errors.New("default gateway must be trusted")
	}
	tlsConfig, err := BridgeTLS(input.TLSCert, input.TLSKey, input.TLSCA, input.PeerName)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: tlsConfig, TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{}, MaxIdleConns: 16, MaxIdleConnsPerHost: 4, IdleConnTimeout: 15 * time.Second, ResponseHeaderTimeout: 10 * time.Second, TLSHandshakeTimeout: 2 * time.Second, DialContext: (&net.Dialer{Timeout: 1500 * time.Millisecond}).DialContext}
	var owner [32]byte
	if _, err := rand.Read(owner[:]); err != nil {
		return nil, err
	}
	c := &Client{cluster: true, transport: transport, capability: input.Capability, matchCapability: input.MatchCapability, eventCapability: input.EventCapability, automationCapability: input.AutomationCapability, notifyCapability: input.NotifyCapability}
	n := &networkClient{client: c, origin: input.Origin, currentOrigin: input.Origin, gateways: append([]string(nil), input.Gateways...), owner: "network:" + base64.RawURLEncoding.EncodeToString(owner[:]), stop: make(chan struct{}), done: make(chan struct{})}
	c.network = n
	c.http = &http.Client{Transport: n, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("bridge redirect rejected") }}
	if err := n.lease("acquire"); err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}
	go n.renew()
	return c, nil
}

func (n *networkClient) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != "http" || request.URL.Host != "native" {
		return nil, errors.New("invalid native bridge target")
	}
	n.mu.RLock()
	origin := n.currentOrigin
	n.mu.RUnlock()
	pinned := false
	if value, _ := request.Context().Value(gatewayContextKey{}).(string); value != "" {
		if !slices.Contains(n.gateways, value) {
			return nil, errors.New("untrusted callback gateway")
		}
		origin = value
		pinned = true
	}
	n.mu.RLock()
	term, lost := n.term, n.lost
	n.mu.RUnlock()
	if request.URL.Path != Prefix+"lease" && (lost || term <= 0) {
		return nil, errors.New("bridge lease lost")
	}
	notifying := request.Method == http.MethodPost && request.URL.Path == Prefix+"notify-events" && request.URL.RawPath == "" && request.URL.RawQuery == "" && !request.URL.ForceQuery &&
		request.GetBody != nil && request.ContentLength > 0 && request.ContentLength <= MaxNotifyBody && len(request.TransferEncoding) == 0 && request.Header.Get("Content-Type") == "application/json" &&
		n.client.notifyCapability != "" && request.Header.Get("Authorization") == "Bearer "+n.client.notifyCapability
	origins := []string{origin}
	// Notify batches keep their bytes and event IDs across gateways; the shared
	// host receipt deduplicates an accepted batch whose response was lost.
	// Confirmed commands remain pinned to their issuing gateway.
	if !pinned && (request.Method == http.MethodGet || (request.URL.Path == Prefix+"lease" && request.GetBody != nil) || notifying) {
		for _, candidate := range n.gateways {
			if candidate != origin {
				origins = append(origins, candidate)
			}
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	if requestDeadline, ok := request.Context().Deadline(); ok {
		deadline = requestDeadline
	}
	var lastErr error
	for index, origin := range origins {
		if err := request.Context().Err(); err != nil {
			return nil, err
		}
		ctx := request.Context()
		var cancel context.CancelFunc
		if notifying {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return nil, context.DeadlineExceeded
			}
			// Reserve time for every remaining trusted gateway even when this
			// one accepts a connection but never sends response headers.
			ctx, cancel = context.WithTimeout(ctx, remaining/time.Duration(len(origins)-index))
		}
		copy := request.Clone(ctx)
		target, _ := url.Parse(origin)
		copy.URL.Scheme, copy.URL.Host = target.Scheme, target.Host
		copy.Host = target.Host
		if index > 0 && request.GetBody != nil {
			var err error
			copy.Body, err = request.GetBody()
			if err != nil {
				if cancel != nil {
					cancel()
				}
				return nil, err
			}
		}
		copy.Header.Set("X-NewAPI-UpstreamOps-Owner", n.owner)
		copy.Header.Set("X-NewAPI-UpstreamOps-Term", strconv.FormatInt(term, 10))
		if copy.Method != http.MethodGet && copy.Method != http.MethodHead {
			copy.Close = true
			copy.GetBody = nil
		}
		response, err := n.client.transport.RoundTrip(copy)
		if err == nil {
			if notifying && index+1 < len(origins) {
				switch response.StatusCode {
				case http.StatusUnauthorized, http.StatusNotFound, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
					// Disabled or older gateways may reject notifications;
					// every alternate still authenticates the same request.
					_ = response.Body.Close()
					cancel()
					continue
				}
			}
			if !pinned {
				n.mu.Lock()
				n.currentOrigin = origin
				n.mu.Unlock()
			}
			if cancel != nil {
				response.Body = &networkResponseBody{ReadCloser: response.Body, cancel: cancel}
			}
			return response, nil
		}
		if cancel != nil {
			cancel()
		}
		lastErr = err
	}
	return nil, lastErr
}

// The caller may still read the body after RoundTrip returns; keep the
// attempt alive until its response is closed.
type networkResponseBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *networkResponseBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

func (n *networkClient) lease(operation string) error {
	n.mu.RLock()
	term := n.term
	n.mu.RUnlock()
	body, _ := json.Marshal(map[string]any{"operation": operation, "owner": n.owner, "term": term})
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://native"+Prefix+"lease", bytes.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+n.client.automationCapability)
	request.Header.Set("Content-Type", "application/json")
	res, err := n.client.http.Do(request)
	if err != nil {
		return errors.New("network bridge lease unavailable")
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 2049))
	var lease struct {
		Owner string
		Term  int64
		URL   string
	}
	if res.StatusCode != 200 || err != nil || len(data) > 2048 || json.Unmarshal(data, &lease) != nil || lease.Owner != n.owner || lease.Term <= 0 {
		return errors.New("network bridge lease rejected")
	}
	if operation == "acquire" {
		n.mu.Lock()
		n.term = lease.Term
		n.mu.Unlock()
	}
	return nil
}

func (n *networkClient) renew() {
	defer close(n.done)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C:
		}
		if n.lease("renew") != nil {
			n.mu.Lock()
			n.lost = true
			n.mu.Unlock()
			return
		}
	}
}

func (n *networkClient) close() {
	n.once.Do(func() {
		close(n.stop)
		<-n.done
		n.mu.Lock()
		n.lost = true
		n.mu.Unlock()
		n.eventMu.Lock()
		if n.event != nil {
			_ = n.event.Close()
			n.event = nil
		}
		n.eventMu.Unlock()
		_ = n.lease("release")
	})
}

func (n *networkClient) logEvents(ctx context.Context) (*LogEvents, error) {
	n.eventMu.Lock()
	defer n.eventMu.Unlock()
	n.mu.RLock()
	term, lost, origin := n.term, n.lost, n.currentOrigin
	n.mu.RUnlock()
	if lost {
		return nil, errors.New("bridge lease lost")
	}
	if n.event == nil {
		if time.Now().Before(n.nextEventDial) {
			return nil, errors.New("bridge event reconnect deferred")
		}
		n.nextEventDial = time.Now().Add(5 * time.Second)
		endpoint := "wss" + strings.TrimPrefix(origin, "https") + Prefix + "log-events/ws"
		location, _ := url.Parse(endpoint)
		// x/net's NewConfig requires an Origin URI. A machine connection has
		// no browser origin; the public Config supports an empty Origin value.
		config := &websocket.Config{Location: location, Origin: &url.URL{}, Version: websocket.ProtocolVersionHybi13, Header: make(http.Header)}
		config.TlsConfig = n.client.transport.TLSClientConfig.Clone()
		target, _ := url.Parse(origin)
		config.TlsConfig.ServerName = target.Hostname()
		config.Header.Set("Authorization", "Bearer "+n.client.eventCapability)
		config.Header.Set("X-NewAPI-UpstreamOps-Owner", n.owner)
		config.Header.Set("X-NewAPI-UpstreamOps-Term", strconv.FormatInt(term, 10))
		config.Dialer = &net.Dialer{Timeout: 3 * time.Second}
		dialContext, cancel := context.WithTimeout(ctx, 5*time.Second)
		conn, err := config.DialContext(dialContext)
		cancel()
		if err != nil {
			return nil, errors.New("bridge event stream unavailable")
		}
		conn.MaxPayloadBytes = MaxResponseBytes
		n.event = conn
		n.nextEventDial = time.Time{}
	}
	deadline := time.Now().Add(9 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = n.event.SetDeadline(deadline)
	var page LogEvents
	err := websocket.Message.Send(n.event, "{\"type\":\"next\"}")
	if err == nil {
		err = websocket.JSON.Receive(n.event, &page)
	}
	if err != nil {
		_ = n.event.Close()
		n.event = nil
		n.nextEventDial = time.Now().Add(5 * time.Second)
		return nil, errors.New("bridge event stream interrupted")
	}
	return &page, nil
}
