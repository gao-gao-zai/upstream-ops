package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bejix/upstream-ops/backend/api"
	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/crypto"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/egress"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/bejix/upstream-ops/backend/logger"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/monitor"
	"github.com/bejix/upstream-ops/backend/nativeauth"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/bejix/upstream-ops/backend/nativenotify"
	"github.com/bejix/upstream-ops/backend/notify"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
	"github.com/bejix/upstream-ops/backend/scheduler"
	"github.com/bejix/upstream-ops/backend/storage"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
	"github.com/bejix/upstream-ops/web"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	// 注册 connector 实现。
	_ "github.com/bejix/upstream-ops/backend/connector/newapi"
	_ "github.com/bejix/upstream-ops/backend/connector/sub2api"
)

// shutdownDeadline bounds the whole shutdown sequence, including deferred
// cleanup, so the process exits before docker stop escalates to SIGKILL.
const shutdownDeadline = 50 * time.Second

func main() {
	configPath := flag.String("config", "", "path to config.yaml (optional; env vars also supported)")
	migrateOnly := flag.Bool("migrate-only", false, "apply database migrations and exit without starting services or upstream requests")
	resetAdmin := flag.String("reset-admin", "", "reset (or create) a super admin account with a generated password, then exit; e.g. --reset-admin --username admin")
	resetUsername := flag.String("username", "admin", "username used together with --reset-admin")
	managedUnix := flag.String("managed-unix", "", "private administrative Unix socket for NewAPI integration")
	externalUnix := flag.String("external-unix", "", "private external API Unix socket for NewAPI integration")
	healthUnix := flag.String("health-unix", "", "private read-only health Unix socket for NewAPI integration")
	nativeStdin := flag.Bool("native-auth-stdin", false, "read managed native authentication public key from stdin")
	flag.Parse()
	var nativeVerifier *nativeauth.Verifier
	var nativeDataClient *nativedata.Client
	networkMode := os.Getenv("NEWAPI_BRIDGE_ENABLED") == "true"
	if networkMode {
		if *nativeStdin || *managedUnix != "" || *externalUnix != "" || *healthUnix != "" {
			fmt.Fprintln(os.Stderr, "network and Unix integration modes are mutually exclusive")
			os.Exit(1)
		}
		var err error
		nativeVerifier, nativeDataClient, err = networkBootstrap()
		if err != nil {
			fmt.Fprintf(os.Stderr, "network bridge initialization failed: %v\n", err)
			os.Exit(1)
		}
		defer nativeDataClient.Close()
		_ = os.Setenv("MANAGED_MODE", "true")
	}
	if *nativeStdin {
		if *managedUnix == "" {
			fmt.Fprintln(os.Stderr, "native authentication requires managed mode")
			os.Exit(1)
		}
		bootstrap, err := io.ReadAll(io.LimitReader(os.Stdin, 4097))
		if err != nil || len(bootstrap) > 4096 {
			fmt.Fprintln(os.Stderr, "invalid native authentication bootstrap")
			os.Exit(1)
		}
		var input struct {
			Version   int                   `json:"version"`
			PublicKey string                `json:"public_key"`
			HostData  *nativedata.Bootstrap `json:"host_data,omitempty"`
		}
		decoder := json.NewDecoder(bytes.NewReader(bootstrap))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			fmt.Fprintln(os.Stderr, "invalid native authentication bootstrap")
			os.Exit(1)
		}
		var trailing any
		public, err := base64.RawURLEncoding.Strict().DecodeString(input.PublicKey)
		if decoder.Decode(&trailing) != io.EOF || input.Version != 1 || err != nil || len(public) != ed25519.PublicKeySize ||
			base64.RawURLEncoding.EncodeToString(public) != input.PublicKey {
			fmt.Fprintln(os.Stderr, "invalid native authentication bootstrap")
			os.Exit(1)
		}
		nativeVerifier, err = nativeauth.NewVerifier(public)
		if err != nil {
			fmt.Fprintln(os.Stderr, "invalid native authentication bootstrap")
			os.Exit(1)
		}
		if input.HostData != nil {
			nativeDataClient, err = nativedata.New(*input.HostData)
			if err != nil {
				fmt.Fprintln(os.Stderr, "invalid native data bootstrap")
				os.Exit(1)
			}
			defer nativeDataClient.Close()
		}
	}
	if *healthUnix != "" && *managedUnix == "" {
		fmt.Fprintln(os.Stderr, "health socket requires managed mode")
		os.Exit(1)
	}
	if *managedUnix != "" {
		_ = os.Setenv("MANAGED_MODE", "true")
	}

	cfg, usedConfigPath, err := config.LoadWithPath(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config failed: %v\n", err)
		os.Exit(1)
	}
	if nativeDataClient != nil && nativeDataClient.ClusterEnabled() && usedConfigPath == "" {
		fmt.Fprintln(os.Stderr, "cluster requires an existing shared configuration")
		os.Exit(1)
	}
	resolvedConfigPath := config.ResolvePath(*configPath, usedConfigPath)

	log := logger.New(cfg.Log.Level, cfg.Log.Format)
	log.Info("starting UpstreamOps", "port", cfg.Server.Port, "mode", cfg.Server.Mode)

	if _, err := os.Stat(resolvedConfigPath); errors.Is(err, os.ErrNotExist) {
		if err := config.Save(resolvedConfigPath, cfg); err != nil {
			log.Error("create config failed", "path", resolvedConfigPath, "err", err)
			os.Exit(1)
		}
		log.Info("config created", "path", resolvedConfigPath)
	}

	cipher, err := crypto.NewCipher(cfg.Security.AppSecret)
	if err != nil {
		log.Error("init cipher failed (set APP_SECRET)", "err", err)
		os.Exit(1)
	}
	if networkMode {
		capabilities, err := nativeDataClient.Capabilities(context.Background())
		if err != nil || capabilities.RelayIdentityEpoch != nativedata.FingerprintEpoch(cipher.NativeFingerprintKey()) {
			log.Error("network bridge fingerprint epoch mismatch")
			os.Exit(1)
		}
	}

	// 装配顺序：DB → 身份 → 签名器 → 引导管理员。身份依赖数据库，
	// 必须先开库；bootstrap 在签名器构造之后执行（与开关无关，始终保证
	// 库里至少有一个超管，避免之后开启鉴权时无人能登录）。
	db, err := storage.Open(cfg.Database.ToStorageConfig())
	if err != nil {
		log.Error("open database failed", "err", err)
		os.Exit(1)
	}
	if nativeDataClient != nil && nativeDataClient.ClusterEnabled() {
		if err := nativeDataClient.CheckLease(context.Background()); err != nil {
			log.Error("cluster lease unavailable")
			os.Exit(1)
		}
		egress.SetClusterLeaseCheck(nativeDataClient.CheckLease)
		// Recheck before database work as well as outgoing requests, rejecting
		// resumed jobs once the host lease has been revoked.
		guard := func(tx *gorm.DB) {
			if tx.Error == nil {
				_ = tx.AddError(nativeDataClient.CheckLease(tx.Statement.Context))
			}
		}
		for _, register := range []func(string, func(*gorm.DB)) error{
			db.Callback().Create().Before("gorm:begin_transaction").Register,
			db.Callback().Update().Before("gorm:begin_transaction").Register,
			db.Callback().Delete().Before("gorm:begin_transaction").Register,
			db.Callback().Query().Before("gorm:query").Register,
			db.Callback().Row().Before("gorm:row").Register,
			db.Callback().Raw().Before("gorm:raw").Register,
		} {
			if err := register("upstreamops:cluster_lease", guard); err != nil {
				log.Error("cluster database guard unavailable")
				os.Exit(1)
			}
		}
	}
	if err := storage.AutoMigrate(db); err != nil {
		log.Error("auto migrate failed", "err", err)
		os.Exit(1)
	}
	if *migrateOnly {
		log.Info("database migrations completed; no services started")
		return
	}
	identitySvc := identity.NewService(db, log)
	if *managedUnix != "" || networkMode {
		if !cfg.Auth.Enabled {
			log.Error("managed mode requires authentication")
			os.Exit(1)
		}
		var count int64
		if err := db.Model(&storage.User{}).Count(&count).Error; err != nil || (count == 0 && cfg.Auth.Password == "") {
			log.Error("managed mode requires an initial administrator password for an empty database")
			os.Exit(1)
		}
	}

	// CLI 逃生口：--reset-admin 只做账号救援，不启动服务。
	if *resetAdmin != "" {
		password, err := identitySvc.ResetAdmin(*resetUsername)
		if err != nil {
			log.Error("--reset-admin failed", "err", err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "管理员 %s 的口令已重置为：%s\n（请立即登录并修改，本消息不会再次显示）\n", *resetUsername, password)
		return
	}

	if err := identitySvc.EnsureBootstrapAdmin(cfg.Auth); err != nil {
		log.Error("bootstrap admin failed", "err", err)
		os.Exit(1)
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
			log.Error("init auth failed (set AUTH_TOKEN_SECRET or APP_SECRET)", "err", err)
			os.Exit(1)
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
	channelSvc.SetEventPublisher(events)
	downstreamSvc := downstream.NewService(downstreams, cipher)
	downstreamSvc.SetEventPublisher(events)
	downstreamSvc.SetMarginRepository(margins)
	if nativeDataClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		attached, err := downstreamSvc.AttachNative(ctx, nativeDataClient)
		cancel()
		if err != nil {
			log.Error("native data handshake failed")
			os.Exit(1)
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
	closeNativeKeys := downstreamSvc.StartNativeKeyInventory(context.Background(), channelSvc, log)
	defer closeNativeKeys()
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
	marginSvc := marginservice.NewService(margins, downstreams, downstreamSvc, channels, rates, channelSvc, log)
	marginSvc.SetEventPublisher(events)
	healthSvc := healthservice.NewService(healthRepo, downstreamSvc, channelSvc, log)
	healthSvc.SetEventPublisher(events)
	closeNativeEvents, err := downstreamSvc.StartNativeLogEvents(context.Background(), storage.NewNativeLogs(db), healthSvc.IngestNativeLogs)
	if err != nil {
		log.Error("native log events initialization failed")
		os.Exit(1)
	}
	defer closeNativeEvents()
	// The host issues the notification capability only in native mode
	// with its bridge switched on; delegated events suppress Ops' own channels
	// only while this forwarder is active.
	if nativeDataClient != nil && nativeDataClient.CanNotify() {
		notifyForwarder, err := nativenotify.Start(context.Background(), nativenotify.Options{
			Events: events, Offsets: eventRecords, States: storage.NewNativeNotifyStates(db), Channels: channels,
			Client: nativeDataClient, NativeDownstreamID: downstreamSvc.NativeDownstreamID, Log: log,
		})
		if err != nil {
			log.Error("native notify forwarder initialization failed")
			os.Exit(1)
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
		defer notifyForwarder.Close()
	}
	strategySvc, err := strategyservice.NewService(strategies, margins, downstreams, rates, channels, healthRepo, downstreamSvc, log)
	if err != nil {
		log.Error("init strategy service failed", "err", err)
		os.Exit(1)
	}
	strategySvc.SetEventPublisher(events)
	strategyEventTriggers := strategyservice.NewEventTriggerManager(strategySvc, events, log)
	if err := strategyEventTriggers.Start(
		context.Background(), events, eventRecords, "strategy-event-triggers",
	); err != nil {
		log.Error("start strategy event trigger consumer failed", "err", err)
		os.Exit(1)
	}
	defer func() {
		strategyEventTriggers.Close()
	}()

	schedulerFactory := func(scfg config.SchedulerConfig, pcfg config.ProxyConfig) *scheduler.Scheduler {
		value := scheduler.New(scfg, monitorSvc, monLogs, rates, notifies, announcements, captchas, cipher, pcfg, marginSvc, healthSvc, strategySvc, log)
		value.SetEventPublisher(events)
		value.SetEventStore(eventRecords)
		value.SetTemporaryGroupRatioService(downstreamSvc)
		return value
	}
	sch := schedulerFactory(cfg.Scheduler, cfg.Proxy)
	if err := sch.Start(); err != nil {
		log.Error("start scheduler failed", "err", err)
		os.Exit(1)
	}
	defer sch.Stop()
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
		// This private probe has no Principal and cannot dispatch business work.
		router.GET("/native-capabilities", func(c *gin.Context) {
			c.Header("Cache-Control", "no-store")
			nonce, err := nativeVerifier.VerifyCapabilityChallenge(c.GetHeader("X-NewAPI-UpstreamOps-Capabilities"))
			if err != nil {
				c.AbortWithStatus(http.StatusUnauthorized)
				return
			}
			if networkMode && nativeDataClient.CheckLease(c.Request.Context()) != nil {
				c.AbortWithStatus(http.StatusServiceUnavailable)
				return
			}
			capability := gin.H{"version": 1, "native_auth": true, "authorization_version": 2, "nonce": nonce}
			if networkMode {
				capability["instance"] = nativeDataClient.NetworkInstance()
			}
			c.JSON(http.StatusOK, capability)
		})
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

	var healthHTTPServer *http.Server
	if *healthUnix != "" || networkMode {
		healthHTTPServer = &http.Server{
			Handler:           api.ManagedHealthHandler(&api.Deps{HealthSvc: healthSvc, DownstreamSvc: downstreamSvc, DB: db, Channels: channels, Sessions: authSessions, ChannelSvc: channelSvc, AgentVerifier: nativeVerifier, Log: log}),
			ReadHeaderTimeout: 10 * time.Second,
		}
		networkHandlers["health"] = healthHTTPServer.Handler
		if !networkMode {
			go func() {
				if err := serve(healthHTTPServer, *healthUnix); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("managed health server error")
					os.Exit(1)
				}
			}()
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
		if !networkMode {
			go func() {
				if *managedUnix != "" && *externalUnix == "" {
					log.Error("managed external API requires a private Unix socket")
					os.Exit(1)
				}
				if err := serve(externalHTTPServer, *externalUnix); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Error("external API server error", "err", err)
					os.Exit(1)
				}
			}()
		}
		if networkMode {
			log.Info("external API available through mutual-TLS bridge", "path", "/v1/")
		} else {
			log.Info(
				"external API server listening",
				"addr", externalHTTPServer.Addr,
				"websocket", "/v1/events/ws",
				"health_overview", "/v1/health/overview",
			)
		}
	} else {
		log.Info("external API server disabled")
	}
	if networkMode {
		if err := configureNetworkServer(srv, networkHandlers); err != nil {
			log.Error("network bridge server configuration unavailable")
			os.Exit(1)
		}
	}
	go func() {
		var err error
		if networkMode {
			err = srv.ListenAndServeTLS("", "")
		} else {
			err = serve(srv, *managedUnix)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server error", "err", err)
			os.Exit(1)
		}
	}()
	log.Info("http server listening", "addr", srv.Addr)
	_ = events.Publish(context.Background(), eventbus.Event{
		Type:    "system.started",
		Source:  "system",
		Summary: "UpstreamOps 服务已启动",
		Data:    map[string]any{"port": cfg.Server.Port, "mode": cfg.Server.Mode},
	})

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	var leaseDone <-chan struct{}
	if networkMode {
		leaseDone = nativeDataClient.NetworkLeaseDone()
	}
	select {
	case <-stop:
	case <-leaseDone:
		log.Error("network bridge lease lost; stopping independent worker")
	}
	log.Info("shutdown signal received")
	// Hard deadline below docker stop's 60s used by deployments: if any step
	// still hangs, exit with a log line instead of being SIGKILLed silently.
	// Never stopped: it must also cover the deferred cleanup after "bye".
	time.AfterFunc(shutdownDeadline, func() {
		log.Error("shutdown deadline exceeded; forcing exit", "deadline", shutdownDeadline)
		os.Exit(1)
	})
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
	// Background jobs used to be stopped only by deferred calls after "bye",
	// waiting without bound for in-flight upstream collection. Stop them here,
	// bounded, and log each step so a slow exit is attributable.
	stepStarted := time.Now()
	runtimeMgr.StopScheduler()
	log.Info("scheduler stopped", "duration_ms", time.Since(stepStarted).Milliseconds())
	stepStarted = time.Now()
	strategyEventTriggers.Close()
	log.Info("strategy event triggers stopped", "duration_ms", time.Since(stepStarted).Milliseconds())
	_ = events.Publish(context.Background(), eventbus.Event{
		Type:    "system.shutdown",
		Source:  "system",
		Summary: "UpstreamOps 服务已停止",
	})
	log.Info("bye")
}

// Managed mode has no TCP listener. Socket access is limited to the parent
// gateway, which supplies the verified client IP for login/audit handling.
func serve(server *http.Server, socket string) error {
	if socket == "" {
		return server.ListenAndServe()
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := os.Chmod(socket, 0o600); err != nil {
		return err
	}
	handler := server.Handler
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = "127.0.0.1:0"
		handler.ServeHTTP(w, r)
	})
	return server.Serve(listener)
}
