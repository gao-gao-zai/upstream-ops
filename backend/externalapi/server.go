package externalapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"golang.org/x/net/websocket"
)

type ServerConfig struct {
	SubscribeTimeout time.Duration
	Heartbeat        time.Duration
	WriteTimeout     time.Duration
	ClientQueueSize  int
	ReplayLimit      int
	AllowedOrigins   []string
}

type Server struct {
	cfg              ServerConfig
	bus              *eventbus.Bus
	auth             *Authenticator
	catalog          *Catalog
	log              *slog.Logger
	downstreamReader DownstreamReader
	ratesReader      RatesReader
	healthReader     HealthReader

	connectionsMu sync.Mutex
	connections   map[uint]int
	sockets       map[*websocket.Conn]struct{}
}

func NewServer(cfg ServerConfig, bus *eventbus.Bus, auth *Authenticator, catalog *Catalog, log *slog.Logger) *Server {
	if cfg.SubscribeTimeout <= 0 {
		cfg.SubscribeTimeout = 10 * time.Second
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = 30 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	if cfg.ClientQueueSize <= 0 {
		cfg.ClientQueueSize = 512
	}
	if cfg.ReplayLimit <= 0 {
		cfg.ReplayLimit = 1000
	}
	if catalog == nil {
		catalog = DefaultCatalog()
	}
	return &Server{
		cfg:         cfg,
		bus:         bus,
		auth:        auth,
		catalog:     catalog,
		log:         log,
		connections: make(map[uint]int),
		sockets:     make(map[*websocket.Conn]struct{}),
	}
}

type DownstreamReader interface {
	Get() (*storage.Downstream, error)
	ListChannels(context.Context) ([]downstream.RemoteChannel, error)
}

type RatesReader interface {
	ListRateGroups(storage.RateScope) ([]storage.RateGroupView, error)
	ListChangeViewsPage(uint, storage.RateScope, int, int) ([]storage.RateChangeView, int64, error)
}

type HealthReader interface {
	Overview(start, end time.Time) (*health.Overview, error)
}

func (s *Server) SetReadDependencies(
	downstreamReader DownstreamReader,
	ratesReader RatesReader,
	healthReader HealthReader,
) {
	s.downstreamReader = downstreamReader
	s.ratesReader = ratesReader
	s.healthReader = healthReader
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/events/ws", s.serveEvents)
	mux.HandleFunc("/v1/downstream", s.serveDownstream)
	mux.HandleFunc("/v1/downstream/channels", s.serveDownstreamChannels)
	mux.HandleFunc("/v1/rate-groups", s.serveRateGroups)
	mux.HandleFunc("/v1/rate-changes", s.serveRateChanges)
	mux.HandleFunc("/v1/health/overview", s.serveHealthOverview)
	return mux
}

func (s *Server) serveEvents(w http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.bus == nil || s.auth == nil {
		http.Error(w, "external API unavailable", http.StatusServiceUnavailable)
		return
	}
	authorized, err := s.auth.Authenticate(request.Header.Get("Authorization"))
	if err != nil {
		s.publishAudit(request.Context(), eventbus.Event{
			Type:       "external_api.authentication.failed",
			Source:     "external_api",
			Severity:   eventbus.SeverityWarning,
			Visibility: eventbus.VisibilityAdmin,
			Summary:    "外部 API 鉴权失败",
		})
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if !contains(authorized.Permissions.Scopes, ScopeEventsSubscribe) {
		http.Error(w, "scope required", http.StatusForbidden)
		return
	}
	if !s.acquire(authorized.Client.ID, authorized.Client.MaxConnections) {
		http.Error(w, "connection limit exceeded", http.StatusTooManyRequests)
		return
	}
	defer s.release(authorized.Client.ID)

	wsServer := websocket.Server{
		Handshake: func(config *websocket.Config, request *http.Request) error {
			return s.checkOrigin(config, request)
		},
		Handler: func(connection *websocket.Conn) {
			s.handleConnection(connection, request, authorized)
		},
	}
	wsServer.ServeHTTP(w, request)
}

func (s *Server) checkOrigin(config *websocket.Config, request *http.Request) error {
	raw := strings.TrimSpace(request.Header.Get("Origin"))
	if raw == "" {
		return nil
	}
	for _, allowed := range s.cfg.AllowedOrigins {
		if raw == strings.TrimSpace(allowed) {
			origin, err := url.Parse(raw)
			if err != nil {
				return err
			}
			config.Origin = origin
			return nil
		}
	}
	return errors.New("origin not allowed")
}

func (s *Server) handleConnection(ws *websocket.Conn, request *http.Request, authorized *AuthorizedClient) {
	s.trackSocket(ws, true)
	defer s.trackSocket(ws, false)
	connectionID := eventbus.NewID()
	ctx := eventbus.WithMetadata(
		request.Context(),
		&eventbus.Actor{Type: "external_client", ID: fmt.Sprint(authorized.Client.ID), IP: remoteIP(request)},
		connectionID,
		connectionID,
		"",
	)
	s.publishAudit(ctx, eventbus.Event{
		Type:          "external_api.client.connected",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   fmt.Sprint(authorized.Client.ID),
		Summary:       "外部 API 客户端已连接",
		Data:          map[string]any{"client_id": authorized.Client.ID, "connection_id": connectionID},
	})
	defer s.publishAudit(context.WithoutCancel(ctx), eventbus.Event{
		Type:          "external_api.client.disconnected",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   fmt.Sprint(authorized.Client.ID),
		Summary:       "外部 API 客户端已断开",
		Data:          map[string]any{"client_id": authorized.Client.ID, "connection_id": connectionID},
	})

	ws.MaxPayloadBytes = 64 << 10
	_ = ws.SetReadDeadline(time.Now().Add(s.cfg.SubscribeTimeout))
	var requestMessage SubscribeRequest
	if err := websocket.JSON.Receive(ws, &requestMessage); err != nil {
		_ = s.send(ws, ErrorMessage{Op: "error", Code: "invalid_subscribe", Message: "未在规定时间内发送有效 subscribe 消息"})
		return
	}
	_ = ws.SetReadDeadline(time.Time{})

	subscription, err := buildSubscription(requestMessage, s.catalog)
	if err != nil {
		_ = s.send(ws, ErrorMessage{Op: "error", Code: "invalid_subscribe", Message: err.Error()})
		return
	}
	live, overflow, highWatermark, cancel, err := s.bus.ReliableStream(s.cfg.ClientQueueSize)
	if err != nil {
		_ = s.send(ws, ErrorMessage{Op: "error", Code: "stream_unavailable", Message: "事件流暂不可用"})
		return
	}
	defer cancel()

	earliest, earliestErr := s.bus.EarliestSequence()
	if earliestErr != nil {
		_ = s.send(ws, ErrorMessage{Op: "error", Code: "stream_unavailable", Message: "无法读取事件游标"})
		return
	}
	if requestMessage.AfterSequence < highWatermark &&
		(earliest == 0 || requestMessage.AfterSequence+1 < earliest) {
		_ = s.send(ws, ErrorMessage{
			Op:      "error",
			Code:    "cursor_expired",
			Message: fmt.Sprintf("游标已过期，当前最早可用 sequence 为 %d", earliest),
		})
		return
	}
	if requestMessage.AfterSequence > highWatermark {
		_ = s.send(ws, ErrorMessage{
			Op:      "error",
			Code:    "invalid_cursor",
			Message: fmt.Sprintf("after_sequence %d 超过当前高水位 %d", requestMessage.AfterSequence, highWatermark),
		})
		return
	}

	subscriptionID := eventbus.NewID()
	if err := s.send(ws, ReadyMessage{
		Op:               "ready",
		ConnectionID:     connectionID,
		SubscriptionID:   subscriptionID,
		HeartbeatSeconds: int(s.cfg.Heartbeat / time.Second),
		HighWatermark:    highWatermark,
	}); err != nil {
		return
	}
	s.publishAudit(ctx, eventbus.Event{
		Type:          "external_api.client.subscribed",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   fmt.Sprint(authorized.Client.ID),
		Summary:       "外部 API 客户端已订阅事件",
		Data: map[string]any{
			"client_id":       authorized.Client.ID,
			"connection_id":   connectionID,
			"subscription_id": subscriptionID,
			"event_types":     requestMessage.EventTypes,
			"after_sequence":  requestMessage.AfterSequence,
			"high_watermark":  highWatermark,
		},
	})

	readError := make(chan error, 1)
	go readUntilClosed(ws, readError)

	if err := s.replay(ws, subscription, requestMessage.AfterSequence, highWatermark, overflow); err != nil {
		if errors.Is(err, errReplayLimit) {
			_ = s.send(ws, ErrorMessage{Op: "error", Code: "replay_limit_exceeded", Message: "历史补发事件数超过限制，请使用更近的 after_sequence"})
			s.publishAudit(ctx, eventbus.Event{
				Type:       "external_api.replay_limit_exceeded",
				Source:     "external_api",
				Severity:   eventbus.SeverityWarning,
				Visibility: eventbus.VisibilityAdmin,
				Summary:    "外部 API 历史补发超过限制",
				Data:       map[string]any{"client_id": authorized.Client.ID, "after_sequence": requestMessage.AfterSequence, "high_watermark": highWatermark},
			})
		} else if errors.Is(err, errSlowConsumer) {
			s.auditSlowConsumer(ctx, authorized, connectionID)
		} else if errors.Is(err, errCursorGap) {
			_ = s.send(ws, ErrorMessage{Op: "error", Code: "cursor_expired", Message: "事件历史存在缺口，请从当前可用游标重新开始"})
		}
		return
	}

	heartbeat := time.NewTicker(s.cfg.Heartbeat)
	defer heartbeat.Stop()
	highSequence := highWatermark
	for {
		select {
		case <-overflow:
			s.auditSlowConsumer(ctx, authorized, connectionID)
			return
		case <-readError:
			return
		case <-heartbeat.C:
			if !s.auth.ClientActive(authorized.Client.ID) {
				_ = s.send(ws, ErrorMessage{Op: "error", Code: "credential_revoked", Message: "客户端凭据已失效"})
				return
			}
			if err := s.send(ws, HeartbeatMessage{
				Op:           "heartbeat",
				SentAt:       time.Now(),
				HighSequence: highSequence,
			}); err != nil {
				return
			}
		case event := <-live:
			if event.Sequence <= highWatermark {
				continue
			}
			if event.Sequence > highSequence {
				highSequence = event.Sequence
			}
			if !subscription.matches(event) {
				continue
			}
			projected, ok := s.catalog.Project(event)
			if !ok {
				continue
			}
			if err := s.send(ws, EventMessage{Op: "event", Sequence: event.Sequence, Event: projected}); err != nil {
				return
			}
		}
	}
}

// Close 主动关闭所有已升级的 WebSocket；net/http.Server.Shutdown 不会接管
// Hijack 后的连接，因此进程优雅退出时必须显式处理。
func (s *Server) Close() {
	s.connectionsMu.Lock()
	sockets := make([]*websocket.Conn, 0, len(s.sockets))
	for socket := range s.sockets {
		sockets = append(sockets, socket)
	}
	s.connectionsMu.Unlock()
	for _, socket := range sockets {
		_ = socket.Close()
	}
}

func (s *Server) trackSocket(socket *websocket.Conn, add bool) {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if add {
		s.sockets[socket] = struct{}{}
	} else {
		delete(s.sockets, socket)
	}
}

var (
	errReplayLimit  = errors.New("replay limit exceeded")
	errSlowConsumer = errors.New("slow consumer")
	errCursorGap    = errors.New("event sequence gap")
)

func (s *Server) replay(ws *websocket.Conn, subscription *subscription, after, through uint64, overflow <-chan struct{}) error {
	cursor := after
	sent := 0
	for cursor < through {
		select {
		case <-overflow:
			return errSlowConsumer
		default:
		}
		events, err := s.bus.Replay(cursor, through, 500)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		for _, event := range events {
			if event.Sequence != cursor+1 {
				return errCursorGap
			}
			cursor = event.Sequence
			if !subscription.matches(event) {
				continue
			}
			projected, ok := s.catalog.Project(event)
			if !ok {
				continue
			}
			sent++
			if sent > s.cfg.ReplayLimit {
				return errReplayLimit
			}
			if err := s.send(ws, EventMessage{Op: "event", Sequence: event.Sequence, Event: projected}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) send(ws *websocket.Conn, value any) error {
	_ = ws.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
	err := websocket.JSON.Send(ws, value)
	_ = ws.SetWriteDeadline(time.Time{})
	return err
}

func readUntilClosed(ws *websocket.Conn, result chan<- error) {
	for {
		var message json.RawMessage
		if err := websocket.JSON.Receive(ws, &message); err != nil {
			select {
			case result <- err:
			default:
			}
			return
		}
	}
}

func (s *Server) acquire(clientID uint, maximum int) bool {
	if maximum <= 0 {
		maximum = 1
	}
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if s.connections[clientID] >= maximum {
		return false
	}
	s.connections[clientID]++
	return true
}

func (s *Server) release(clientID uint) {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if s.connections[clientID] <= 1 {
		delete(s.connections, clientID)
		return
	}
	s.connections[clientID]--
}

func (s *Server) auditSlowConsumer(ctx context.Context, authorized *AuthorizedClient, connectionID string) {
	s.publishAudit(ctx, eventbus.Event{
		Type:          "external_api.slow_consumer",
		Source:        "external_api",
		Severity:      eventbus.SeverityWarning,
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   fmt.Sprint(authorized.Client.ID),
		Summary:       "外部 API 慢消费者已断开",
		Data:          map[string]any{"client_id": authorized.Client.ID, "connection_id": connectionID},
	})
}

func (s *Server) publishAudit(ctx context.Context, event eventbus.Event) {
	if s.bus == nil {
		return
	}
	if err := s.bus.Publish(ctx, event); err != nil && s.log != nil {
		s.log.Warn("publish external API audit event failed", "type", event.Type, "err", err)
	}
}

func remoteIP(request *http.Request) string {
	if host, _, err := net.SplitHostPort(request.RemoteAddr); err == nil {
		return host
	}
	return request.RemoteAddr
}
