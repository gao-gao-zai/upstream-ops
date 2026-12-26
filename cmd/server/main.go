package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/bejix/upstream-ops/backend/api"
	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/bejix/upstream-ops/backend/logger"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/nativenotify"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
	"github.com/bejix/upstream-ops/web"
	"github.com/gin-gonic/gin"

	// 注册 connector 实现。
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	_ "github.com/bejix/upstream-ops/backend/connector/sub2api"
)

// shutdownDeadline bounds the whole shutdown sequence, including deferred
// cleanup, so the process exits before docker stop escalates to SIGKILL.
const shutdownDeadline = 50 * time.Second

func main() {
	os.Exit(runServer())
}

// Return startup and listener errors through the cleanup stack. In network
// mode the host lease can already be held before configuration is loaded.
func runServer() int {
	return runWorker(func() {
		// Keep this armed through the last deferred cleanup, including lease release.
		// A blocked stderr must not hold up the hard exit either.
		time.AfterFunc(shutdownDeadline, func() { os.Exit(1) })
		time.AfterFunc(shutdownDeadline-time.Second, func() {
			fmt.Fprintf(os.Stderr, "shutdown approaching deadline; forcing exit at %s\n", shutdownDeadline)
		})
	})
}

func runWorker(armDeadline func()) int {
	beginShutdown := sync.OnceFunc(armDeadline)
	// Startup errors bypass the serving loop. The first deferred stop must
	// start the same deadline before it waits for any background work.
	cleanup := func(stop func()) {
		beginShutdown()
		stop()
	}
	configPath := flag.String("config", "", "path to config.yaml (optional; env vars also supported)")
	migrateOnly := flag.Bool("migrate-only", false, "apply database migrations and exit without starting services or upstream requests")
	resetAdmin := flag.String("reset-admin", "", "reset (or create) a super admin account with a generated password, then exit; e.g. --reset-admin --username admin")
	resetUsername := flag.String("username", "admin", "username used together with --reset-admin")
	var integration integrationOptions
	flag.StringVar(&integration.managedUnix, "managed-unix", "", "private administrative Unix socket for NewAPI integration")
	flag.StringVar(&integration.externalUnix, "external-unix", "", "private external API Unix socket for NewAPI integration")
	flag.StringVar(&integration.healthUnix, "health-unix", "", "private read-only health Unix socket for NewAPI integration")
	flag.BoolVar(&integration.nativeStdin, "native-auth-stdin", false, "read managed native authentication public key from stdin")
	flag.Parse()

	mode, err := integration.resolveMode(os.Getenv("NEWAPI_BRIDGE_ENABLED"))
	if err != nil {
		beginShutdown()
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	native, err := mode.initializeNative(integration.nativeStdin, os.Stdin)
	defer cleanup(native.close)
	if err != nil {
		beginShutdown()
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	nativeVerifier, nativeDataClient := native.verifier, native.client
	if mode.managed() {
		_ = os.Setenv("MANAGED_MODE", "true")
	}

	cfg, usedConfigPath, err := config.LoadWithPath(*configPath)
	if err != nil {
		beginShutdown()
		fmt.Fprintf(os.Stderr, "load config failed: %v\n", err)
		return 1
	}
	if nativeDataClient != nil && nativeDataClient.ClusterEnabled() && usedConfigPath == "" {
		beginShutdown()
		fmt.Fprintln(os.Stderr, "cluster requires an existing shared configuration")
		return 1
	}
	resolvedConfigPath := config.ResolvePath(*configPath, usedConfigPath)

	log := logger.New(cfg.Log.Level, cfg.Log.Format)
	// Arm before logging as well as before cleanup: a blocked log sink must
	// not leave a failed worker renewing its host lease.
	startupFailure := func(message string, args ...any) int {
		beginShutdown()
		log.Error(message, args...)
		return 1
	}
	log.Info("starting UpstreamOps", "port", cfg.Server.Port, "mode", cfg.Server.Mode)

	if _, err := os.Stat(resolvedConfigPath); errors.Is(err, os.ErrNotExist) {
		if err := config.Save(resolvedConfigPath, cfg); err != nil {
			return startupFailure("create config failed", "path", resolvedConfigPath, "err", err)
		}
		log.Info("config created", "path", resolvedConfigPath)
	}

	cipher, err := crypto.NewCipher(cfg.Security.AppSecret)
	if err != nil {
		return startupFailure("init cipher failed (set APP_SECRET)", "err", err)
	}
	if mode == startupNetwork {
		capabilities, err := nativeDataClient.Capabilities(context.Background())
		if err != nil || capabilities.RelayIdentityEpoch != nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()) {
			return startupFailure("network bridge fingerprint epoch mismatch")
		}
	}

	// 装配顺序：DB → 身份 → 签名器 → 引导管理员。身份依赖数据库，
	// 必须先开库；bootstrap 在签名器构造之后执行（与开关无关，始终保证
	// 库里至少有一个超管，避免之后开启鉴权时无人能登录）。
	db, err := storage.Open(cfg.Database.ToStorageConfig())
	if err != nil {
		return startupFailure("open database failed", "err", err)
	}
	if err := native.guardDatabase(db); err != nil {
		return startupFailure("cluster database guard unavailable", "err", err)
	}
	if err := storage.AutoMigrate(db); err != nil {
		return startupFailure("auto migrate failed", "err", err)
	}
	if *migrateOnly {
		log.Info("database migrations completed; no services started")
		return 0
	}
	identitySvc := identity.NewService(db, log)
	if mode.managed() {
		if !cfg.Auth.Enabled {
			return startupFailure("managed mode requires authentication")
		}
		var count int64
		if err := db.Model(&storage.User{}).Count(&count).Error; err != nil || (count == 0 && cfg.Auth.Password == "") {
			return startupFailure("managed mode requires an initial administrator password for an empty database")
		}
	}

	// CLI 逃生口：--reset-admin 只做账号救援，不启动服务。
	if *resetAdmin != "" {
		password, err := identitySvc.ResetAdmin(*resetUsername)
		if err != nil {
			return startupFailure("--reset-admin failed", "err", err)
		}
		fmt.Fprintf(os.Stderr, "管理员 %s 的口令已重置为：%s\n（请立即登录并修改，本消息不会再次显示）\n", *resetUsername, password)
		return 0
	}

	if err := identitySvc.EnsureBootstrapAdmin(cfg.Auth); err != nil {
		return startupFailure("bootstrap admin failed", "err", err)
	}

	// Auth 默认启用。token secret 缺省回退到 AppSecret；
	// 仅在明确设置 AUTH_ENABLED=false 时开放全部管理 API（匿名超管）。
	// Username/Password 现在只是"首次引导凭据"，登录一律走 users 表。
	var signer *auth.Signer
	if cfg.Auth.Enabled {
		tokenSecret := cfg.Auth.TokenSecret
		if tokenSecret == "" {
			tokenSecret = cfg.Security.AppSecret
		}
		signer, err = auth.NewSigner(
			tokenSecret,
			time.Duration(cfg.Auth.SessionTTLHours)*time.Hour,
		)
		if err != nil {
			return startupFailure("init auth failed (set AUTH_TOKEN_SECRET or APP_SECRET)", "err", err)
		}
		log.Info("auth enabled (multi-user)", "bootstrap_username", cfg.Auth.Username)
	} else {
		log.Warn("auth disabled — all /api/* endpoints act as anonymous super admin; set AUTH_ENABLED=true for production exposure")
	}

	channels := storage.NewChannels(db)
	downstreams := storage.NewDownstreams(db)
	authSessions := storage.NewAuthSessions(db)
	captchas := storage.NewCaptchas(db)
	notifies := storage.NewNotifications(db)
	eventRecords := storage.NewEvents(db)
	externalClients := storage.NewExternalAPIClients(db)
	announcements := storage.NewUpstreamAnnouncements(db)
	rates := storage.NewRates(db)
	monLogs := storage.NewMonitorLogs(db)
	margins := storage.NewMargins(db)
	healthRepo := storage.NewHealth(db)
	strategies := storage.NewStrategies(db)
	events := eventbus.New(eventRecords, log)
	externalCatalog := externalapi.DefaultCatalog()
	externalAuth := externalapi.NewAuthenticator(externalClients, externalCatalog)

	channelSvc := channel.NewService(channels, authSessions, captchas, rates, monLogs, cipher)
	downstreamSvc := downstream.NewService(downstreams, cipher)
	downstreamSvc.SetEventPublisher(events)
	downstreamSvc.SetMarginRepository(margins)
	if nativeDataClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		attached, err := downstreamSvc.AttachNative(ctx, nativeDataClient)
		cancel()
		if err != nil {
			return startupFailure("native data handshake failed")
		}
		if !attached {
			log.Warn("existing foreign downstream retained; local source not attached")
		} else {
			nativeKeys := storage.NewNativeKeys(db)
			channelSvc.NativeKeys = nativeKeys
			downstreamSvc.SetNativeKeyRepository(nativeKeys)
			downstreamSvc.SetNativeKeyMetadataReader(channelSvc)
		}
	}
	channelSvc.UpdateProxyConfig(cfg.Proxy)
	channelSvc.UpdateUpstreamConfig(cfg.Upstream)
	dispatcher := notify.NewDispatcher(notifies, cipher, log, notify.Policy{
		NotificationPrefix:                       cfg.App.NotificationPrefix,
		BatchRateChanges:                         cfg.Notifications.BatchRateChanges,
		MinChangePct:                             cfg.Notifications.MinChangePct,
		BalanceLowCooldown:                       time.Duration(cfg.Notifications.BalanceLowCooldownMinutes) * time.Minute,
		SubscriptionDailyRemainingThresholdPct:   cfg.Notifications.SubscriptionDailyRemainingThresholdPct,
		SubscriptionWeeklyRemainingThresholdPct:  cfg.Notifications.SubscriptionWeeklyRemainingThresholdPct,
		SubscriptionMonthlyRemainingThresholdPct: cfg.Notifications.SubscriptionMonthlyRemainingThresholdPct,
		SubscriptionExpiryThreshold:              time.Duration(cfg.Notifications.SubscriptionExpiryThresholdHours) * time.Hour,
		SubscriptionAlertCooldown:                time.Duration(cfg.Notifications.SubscriptionAlertCooldownMinutes) * time.Minute,
		SendMaxAttempts:                          cfg.Notifications.SendMaxAttempts,
		DelegatedEvents:                          notify.DelegatedEventsFromStrings(cfg.Notifications.DelegatedEvents),
	})
	dispatcher.UpdateProxyConfig(cfg.Proxy)
	monitorSvc := monitor.NewService(channels, announcements, rates, monLogs, channelSvc, dispatcher, log)
	monitorSvc.SetEventPublisher(events)
	channelSvc.SetEventPublisher(monitorSvc.ChannelEventPublisher())
	marginSvc := marginservice.NewService(margins, downstreams, downstreamSvc, channels, rates, channelSvc, log)
	marginSvc.SetEventPublisher(events)
	healthSvc := healthservice.NewService(healthRepo, downstreamSvc, channelSvc, log)
	healthSvc.SetEventPublisher(events)
	// The host issues the notification capability only in native mode
	// with its bridge switched on; delegated events suppress Ops' own channels
	// only while this forwarder is active.
	var groupBridge notify.GroupBridge
	if nativeDataClient != nil && nativeDataClient.CanNotify() {
		groupBridge = notify.GroupBridge{DownstreamID: downstreamSvc.NativeDownstreamID(), Client: nativeDataClient}
		notifyForwarder, err := nativenotify.Start(context.Background(), nativenotify.Options{
			OnChannelRecoveryRejected: monitorSvc.RearmChannelRecovery,
			Events:                    events, Offsets: eventRecords, States: storage.NewNativeNotifyStates(db), Channels: channels,
			Client: nativeDataClient, NativeDownstreamID: downstreamSvc.NativeDownstreamID, Log: log,
		})
		if err != nil {
			return startupFailure("native notify forwarder initialization failed")
		}
		dispatcher.SetNativeBridgeStatusProvider(func() notify.NativeBridgeStatus {
			st := notifyForwarder.Status()
			return notify.NativeBridgeStatus{
				Enabled:         st.Enabled,
				Healthy:         st.Healthy,
				PendingCount:    st.PendingCount,
				LastAckAt:       st.LastAckAt,
				LastErrorAt:     st.LastErrorAt,
				LastErrorStatus: st.LastErrorStatus,
			}
		})
		defer cleanup(notifyForwarder.Close)
	}
	strategySvc, err := strategyservice.NewService(strategies, margins, downstreams, rates, channels, healthRepo, downstreamSvc, log)
	if err != nil {
		return startupFailure("init strategy service failed", "err", err)
	}
	strategySvc.SetEventPublisher(events)
	strategyEventTriggers := strategyservice.NewEventTriggerManager(strategySvc, events, log)
	if err := strategyEventTriggers.Start(
		context.Background(), events, eventRecords, "strategy-event-triggers",
	); err != nil {
		return startupFailure("start strategy event trigger consumer failed", "err", err)
	}
	defer cleanup(strategyEventTriggers.Close)
	closeGroupAlerts := notify.StartGroupAlerts(context.Background(), db, dispatcher, groupBridge, log)
	defer cleanup(closeGroupAlerts)

	// Establish consumer offsets before the first passive snapshot can commit.
	closeNativeEvents, err := downstreamSvc.StartNativeLogEventsWithLogger(context.Background(), storage.NewNativeLogs(db), healthSvc.IngestNativeLogs, log)
	if err != nil {
		return startupFailure("native log events initialization failed")
	}
	defer cleanup(closeNativeEvents)

	schedulerFactory := func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
		value := scheduler.New(scfg, monitorSvc, monLogs, rates, notifies, announcements, captchas, cipher, pcfg, marginSvc, healthSvc, strategySvc, log)
		value.SetEventPublisher(events)
		value.SetEventStore(eventRecords)
		value.SetTemporaryGroupRatioService(downstreamSvc)
		return value
	}
	sch := schedulerFactory(cfg.Scheduler, cfg.Proxy)
	if err := sch.Start(); err != nil {
		return startupFailure("start scheduler failed", "err", err)
	}
	defer cleanup(sch.Stop)
	runtimeMgr := runtimeconfig.New(
		resolvedConfigPath,
		cfg.Security.AppSecret,
		log,
		dispatcher,
		channelSvc,
		signer,
		identitySvc,
		sch,
		cfg.Proxy,
		cfg.Upstream,
		schedulerFactory,
	)
	runtimeMgr.SetSchedulerConfig(cfg.Scheduler)

	gin.SetMode(cfg.Server.Mode)
	router := gin.New()
	router.Use(gin.Recovery())
	if len(cfg.Server.TrustedProxies) > 0 {
		_ = router.SetTrustedProxies(cfg.Server.TrustedProxies)
	}

	// 仅在嵌入了真实前端产物时挂载静态 handler。
	// 本地 `go run` 跑出来的二进制 dist 是空占位，此时由 vite dev server 接管 :3010。
	var frontendFS fs.FS
	if web.HasFrontend() {
		frontendFS = web.DistFS()
		log.Info("frontend embedded, serving SPA on /")
	} else {
		log.Info("no embedded frontend, run vite dev server separately for UI")
	}

	var nativeMiddleware gin.HandlerFunc
	if nativeVerifier != nil {
		nativeMiddleware = api.NativeAuthMiddleware(nativeVerifier)
		router.GET("/native-capabilities", native.capabilityHandler(mode))
	}
	api.Register(router, &api.Deps{
		DB:              db,
		Cipher:          cipher,
		Runtime:         runtimeMgr,
		NativeAuth:      nativeMiddleware,
		Channels:        channels,
		Sessions:        authSessions,
		Captchas:        captchas,
		Notifies:        notifies,
		Announcements:   announcements,
		Rates:           rates,
		MonLogs:         monLogs,
		ChannelSvc:      channelSvc,
		DownstreamSvc:   downstreamSvc,
		MarginSvc:       marginSvc,
		StrategySvc:     strategySvc,
		HealthSvc:       healthSvc,
		Monitor:         monitorSvc,
		Dispatcher:      dispatcher,
		Events:          events,
		ExternalClients: externalClients,
		ExternalAuth:    externalAuth,
		Log:             log,
		Frontend:        frontendFS,
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Server.Port),
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	networkHandlers := map[string]http.Handler{"admin": router}

	var endpoints []serverEndpoint
	var healthHTTPServer *http.Server
	if integration.healthUnix != "" || mode == startupNetwork {
		healthHTTPServer = &http.Server{
			Handler:           api.ManagedHealthHandler(&api.Deps{HealthSvc: healthSvc, DownstreamSvc: downstreamSvc, DB: db, Channels: channels, Sessions: authSessions, ChannelSvc: channelSvc, AgentVerifier: nativeVerifier, Log: log}),
			ReadHeaderTimeout: 10 * time.Second,
		}
		networkHandlers["health"] = healthHTTPServer.Handler
		if mode != startupNetwork {
			endpoints = append(endpoints, serverEndpoint{server: healthHTTPServer, socket: integration.healthUnix, failure: "managed health server error"})
		}
	}
	var externalHTTPServer *http.Server
	var externalEventServer *externalapi.Server
	if cfg.ExternalAPI.Enabled {
		externalRouter := gin.New()
		externalRouter.Use(gin.Recovery())
		api.RegisterExternal(externalRouter, &api.Deps{
			DB:              db,
			Cipher:          cipher,
			Runtime:         runtimeMgr,
			Channels:        channels,
			Sessions:        authSessions,
			Captchas:        captchas,
			Notifies:        notifies,
			Announcements:   announcements,
			Rates:           rates,
			MonLogs:         monLogs,
			ChannelSvc:      channelSvc,
			DownstreamSvc:   downstreamSvc,
			MarginSvc:       marginSvc,
			StrategySvc:     strategySvc,
			HealthSvc:       healthSvc,
			Monitor:         monitorSvc,
			Dispatcher:      dispatcher,
			Events:          events,
			ExternalClients: externalClients,
			ExternalAuth:    externalAuth,
			Log:             log,
		})
		externalEventServer = externalapi.NewServer(externalapi.ServerConfig{
			SubscribeTimeout: time.Duration(cfg.ExternalAPI.SubscribeTimeoutSeconds) * time.Second,
			Heartbeat:        time.Duration(cfg.ExternalAPI.HeartbeatSeconds) * time.Second,
			WriteTimeout:     time.Duration(cfg.ExternalAPI.WriteTimeoutSeconds) * time.Second,
			ClientQueueSize:  cfg.ExternalAPI.ClientQueueSize,
			ReplayLimit:      cfg.ExternalAPI.ReplayLimit,
			AllowedOrigins:   cfg.ExternalAPI.AllowedOrigins,
		}, events, externalAuth, externalCatalog, log)
		externalEventServer.SetReadDependencies(downstreamSvc, rates, healthSvc)
		externalMux := http.NewServeMux()
		// The WebSocket handler remains owned by the event server. All HTTP
		// business routes are served by the explicit external Gin router.
		externalMux.Handle("/v1/events/ws", externalEventServer.Handler())
		externalMux.Handle("/v1/", externalRouter)
		externalHTTPServer = &http.Server{
			Addr:              net.JoinHostPort(cfg.ExternalAPI.Host, fmt.Sprint(cfg.ExternalAPI.Port)),
			Handler:           externalMux,
			ReadHeaderTimeout: time.Duration(cfg.ExternalAPI.HandshakeTimeoutSeconds) * time.Second,
		}
		networkHandlers["external"] = externalMux
		if mode != startupNetwork {
			endpoints = append(endpoints, serverEndpoint{server: externalHTTPServer, socket: integration.externalUnix, failure: "external API server error"})
		}
	} else {
		log.Info("external API server disabled")
	}
	if mode == startupNetwork {
		if err := configureNetworkServer(srv, networkHandlers); err != nil {
			return startupFailure("network bridge server configuration unavailable")
		}
	}
	endpoints = append(endpoints, serverEndpoint{server: srv, socket: integration.managedUnix, tls: mode == startupNetwork, failure: "http server error"})

	stop, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	var leaseDone <-chan struct{}
	if mode == startupNetwork {
		leaseDone = nativeDataClient.NetworkLeaseDone()
	}
	// Keep failure latched even if a signal or lease loss wins the select.
	listenerFailed := make(chan struct{})
	reportFailure := sync.OnceFunc(func() {
		beginShutdown()
		close(listenerFailed)
	})
	var listeners sync.WaitGroup
	// Bind every required endpoint before serving even one request. A managed
	// worker with a missing external socket must never fall back to TCP.
	var validationErr error
	if externalHTTPServer != nil {
		validationErr = integration.validateExternalListener(mode)
	}
	if validationErr != nil {
		reportFailure()
		log.Error(validationErr.Error())
	} else {
		for i := range endpoints {
			if err := endpoints[i].bind(stop); err != nil {
				reportFailure()
				log.Error(endpoints[i].failure, "err", err)
			}
		}
	}

	closeNativeKeys := func() {}
	var startupPublished chan error
	ready := false
	select {
	case <-listenerFailed:
	case <-stop.Done():
	case <-leaseDone:
	default:
		ready = true
	}
	if !ready {
		beginShutdown()
		for _, endpoint := range endpoints {
			if endpoint.listener != nil {
				_ = endpoint.listener.Close()
			}
		}
	} else {
		// Inventory can publish login failures immediately. Start only after
		// the notification cursor exists and all required listeners are bound.
		closeNativeKeys = sync.OnceFunc(downstreamSvc.StartNativeKeyInventory(stop, channelSvc, log))
		defer cleanup(closeNativeKeys)
		for _, endpoint := range endpoints {
			listeners.Go(func() {
				if err := endpoint.serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
					reportFailure()
					log.Error(endpoint.failure, "err", err)
				}
			})
		}
		log.Info("http server listening", "addr", srv.Addr)
		if externalHTTPServer != nil {
			if mode == startupNetwork {
				log.Info("external API available through mutual-TLS bridge", "path", "/v1/")
			} else {
				log.Info("external API server listening", "addr", externalHTTPServer.Addr,
					"websocket", "/v1/events/ws", "health_overview", "/v1/health/overview")
			}
		}
		// Do not block signal or listener-failure handling on a database write.
		startupPublished = make(chan error, 1)
		go func() {
			startupPublished <- events.Publish(context.Background(), eventbus.Event{
				Type:    "system.started",
				Source:  "system",
				Summary: "UpstreamOps 服务已启动",
				Data:    map[string]any{"port": cfg.Server.Port, "mode": cfg.Server.Mode},
			})
		}()
	}

	select {
	case <-stop.Done():
		beginShutdown()
		log.Info("shutdown signal received")
	case <-listenerFailed:
		log.Error("shutting down after listener failure")
	case <-leaseDone:
		beginShutdown()
		log.Error("network bridge lease lost; stopping independent worker")
	}
	closeNativeKeys()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if healthHTTPServer != nil {
		if err := healthHTTPServer.Shutdown(ctx); err != nil {
			log.Error("managed health shutdown error")
		}
	}
	if externalEventServer != nil {
		externalEventServer.Close()
	}
	if externalHTTPServer != nil {
		if err := externalHTTPServer.Shutdown(ctx); err != nil {
			log.Error("external API shutdown error", "err", err)
		}
	}
	if err := srv.Shutdown(ctx); err != nil {
		log.Error("http shutdown error", "err", err)
	}
	listeners.Wait()
	// Background jobs used to be stopped only by deferred calls after "bye",
	// waiting without bound for in-flight upstream collection. Stop them here,
	// bounded, and log each step so a slow exit is attributable.
	stepStarted := time.Now()
	runtimeMgr.StopScheduler()
	log.Info("scheduler stopped", "duration_ms", time.Since(stepStarted).Milliseconds())
	stepStarted = time.Now()
	strategyEventTriggers.Close()
	log.Info("strategy event triggers stopped", "duration_ms", time.Since(stepStarted).Milliseconds())
	closeGroupAlerts()
	if startupPublished != nil {
		if err := <-startupPublished; err != nil {
			log.Error("publish system.started failed", "err", err)
		} else if err := events.Publish(context.Background(), eventbus.Event{
			Type:    "system.shutdown",
			Source:  "system",
			Summary: "UpstreamOps 服务已停止",
		}); err != nil {
			log.Error("publish system.shutdown failed", "err", err)
		}
	}
	log.Info("bye")
	select {
	case <-listenerFailed:
		return 1
	default:
		return 0
	}
}

type serverEndpoint struct {
	server   *http.Server
	socket   string
	tls      bool
	failure  string
	listener net.Listener
}

func (e *serverEndpoint) bind(ctx context.Context) error {
	var lc net.ListenConfig
	if e.socket == "" {
		var err error
		e.listener, err = lc.Listen(ctx, "tcp", e.server.Addr)
		return err
	}
	listener, err := lc.Listen(ctx, "unix", e.socket)
	if err != nil {
		return err
	}
	if err := os.Chmod(e.socket, 0o600); err != nil {
		_ = listener.Close()
		return err
	}
	// Only the parent gateway has access to the private socket. It supplies
	// the verified client IP for login and audit handling.
	handler := e.server.Handler
	e.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = "127.0.0.1:0"
		handler.ServeHTTP(w, r)
	})
	e.listener = listener
	return nil
}

func (e serverEndpoint) serve() error {
	if e.tls {
		return e.server.ServeTLS(e.listener, "", "")
	}
	return e.server.Serve(e.listener)
}
