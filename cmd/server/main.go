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
	"github.com/bejix/upstream-ops/backend/logger"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/monitor"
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

func main() {
	configPath := flag.String("config", "", "path to config.yaml (optional; env vars also supported)")
	flag.Parse()

	cfg, usedConfigPath, err := config.LoadWithPath(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config failed: %v\n", err)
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

	// Auth 默认启用。账号/密码必填，token secret 缺省回退到 AppSecret；
	// 仅在明确设置 AUTH_ENABLED=false 时开放全部管理 API。
	var authSvc *auth.Service
	if cfg.Auth.Enabled {
		tokenSecret := cfg.Auth.TokenSecret
		if tokenSecret == "" {
			tokenSecret = cfg.Security.AppSecret
		}
		authSvc, err = auth.New(
			cfg.Auth.Username,
			cfg.Auth.Password,
			tokenSecret,
			time.Duration(cfg.Auth.SessionTTLHours)*time.Hour,
		)
		if err != nil {
			log.Error("init auth failed (set ADMIN_USERNAME / ADMIN_PASSWORD or AUTH_ENABLED=false)", "err", err)
			os.Exit(1)
		}
		log.Info("auth enabled", "username", cfg.Auth.Username)
	} else {
		log.Warn("auth disabled — all /api/* endpoints are open; set AUTH_ENABLED=true for production exposure")
	}

	db, err := storage.Open(cfg.Database.ToStorageConfig())
	if err != nil {
		log.Error("open database failed", "err", err)
		os.Exit(1)
	}
	if err := storage.AutoMigrate(db); err != nil {
		log.Error("auto migrate failed", "err", err)
		os.Exit(1)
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
	})
	dispatcher.UpdateProxyConfig(cfg.Proxy)
	monitorSvc := monitor.NewService(channels, announcements, rates, monLogs, channelSvc, dispatcher, log)
	monitorSvc.SetEventPublisher(events)
	marginSvc := marginservice.NewService(margins, downstreams, downstreamSvc, channels, rates, channelSvc, log)
	marginSvc.SetEventPublisher(events)
	healthSvc := healthservice.NewService(healthRepo, downstreamSvc, channelSvc, log)
	healthSvc.SetEventPublisher(events)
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
		authSvc,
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

	api.Register(router, &api.Deps{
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
		Frontend:        frontendFS,
	})

	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Server.Port),
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server error", "err", err)
			os.Exit(1)
		}
	}()
	log.Info("http server listening", "addr", srv.Addr)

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
		go func() {
			if err := externalHTTPServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("external API server error", "err", err)
				os.Exit(1)
			}
		}()
		log.Info(
			"external API server listening",
			"addr", externalHTTPServer.Addr,
			"websocket", "/v1/events/ws",
			"health_overview", "/v1/health/overview",
		)
	} else {
		log.Info("external API server disabled")
	}
	_ = events.Publish(context.Background(), eventbus.Event{
		Type:    "system.started",
		Source:  "system",
		Summary: "UpstreamOps 服务已启动",
		Data:    map[string]any{"port": cfg.Server.Port, "mode": cfg.Server.Mode},
	})

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Info("shutdown signal received")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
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
	_ = events.Publish(context.Background(), eventbus.Event{
		Type:    "system.shutdown",
		Source:  "system",
		Summary: "UpstreamOps 服务已停止",
	})
	log.Info("bye")
}
