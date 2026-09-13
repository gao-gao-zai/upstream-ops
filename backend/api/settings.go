package api

import (
	"net/http"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/gin-gonic/gin"
)

type settingsConfigView struct {
	App           config.AppConfig           `json:"app"`
	Display       config.DisplayConfig       `json:"display"`
	Auth          settingsAuthView           `json:"auth"`
	Scheduler     config.SchedulerConfig     `json:"scheduler"`
	Notifications config.NotificationsConfig `json:"notifications"`
	Proxy         settingsProxyView          `json:"proxy"`
	Upstream      config.UpstreamConfig      `json:"upstream"`
}

// settingsProxyView 代理配置的脱敏视图。
// 此前直接内嵌 config.ProxyConfig，把代理口令明文返回给前端（MEDIUM）。
type settingsProxyView struct {
	Enabled              bool   `json:"enabled"`
	VersionCheckEnabled  bool   `json:"versionCheckEnabled"`
	Protocol             string `json:"protocol"`
	Host                 string `json:"host"`
	Port                 int    `json:"port"`
	Username             string `json:"username"`
	// Password 不返回明文；PasswordConfigured 告知前端是否已配置。
	Password            string `json:"password"`
	PasswordConfigured  bool   `json:"passwordConfigured"`
}

func newSettingsProxyView(p config.ProxyConfig) settingsProxyView {
	return settingsProxyView{
		Enabled:             p.Enabled,
		VersionCheckEnabled: p.VersionCheckEnabled,
		Protocol:            p.Protocol,
		Host:                p.Host,
		Port:                p.Port,
		Username:            p.Username,
		Password:            "",
		PasswordConfigured:  p.Password != "",
	}
}

type settingsAuthView struct {
	Enabled               bool   `json:"enabled"`
	Username              string `json:"username"`
	Password              string `json:"password"`
	TokenSecret           string `json:"tokenSecret"`
	SessionTTLHours       int    `json:"sessionTTLHours"`
	PasswordConfigured    bool   `json:"passwordConfigured"`
	TokenSecretConfigured bool   `json:"tokenSecretConfigured"`
}

type settingsConfigInput struct {
	App           config.AppConfig           `json:"app" binding:"required"`
	Display       config.DisplayConfig       `json:"display"`
	Auth          config.AuthConfig          `json:"auth" binding:"required"`
	Scheduler     config.SchedulerConfig     `json:"scheduler" binding:"required"`
	Notifications config.NotificationsConfig `json:"notifications" binding:"required"`
	Proxy         config.ProxyConfig         `json:"proxy"`
	Upstream      config.UpstreamConfig      `json:"upstream"`
}

func registerSettings(g *gin.RouterGroup, d *Deps) {
	gs := g.Group("/settings")
	gs.GET("/config", func(c *gin.Context) { getSettingsConfig(c, d) })
	gs.PUT("/config", func(c *gin.Context) { saveSettingsConfig(c, d) })
	gs.POST("/apply", func(c *gin.Context) { applySettingsConfig(c, d) })
	gs.POST("/proxy/test", func(c *gin.Context) { testProxy(c) })
}

func getSettingsConfig(c *gin.Context, d *Deps) {
	cfg, err := config.LoadFile(d.Runtime.ConfigPath())
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	authView := settingsAuthView{
		Enabled:               cfg.Auth.Enabled,
		Username:              cfg.Auth.Username,
		Password:              "",
		TokenSecret:           "",
		SessionTTLHours:       cfg.Auth.SessionTTLHours,
		PasswordConfigured:    cfg.Auth.Password != "",
		TokenSecretConfigured: cfg.Auth.TokenSecret != "",
	}
	if currentAuth := d.Runtime.CurrentAuth(); currentAuth != nil {
		authView.Enabled = true
		authView.Username = currentAuth.Username()
		authView.PasswordConfigured = true
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"config_path": d.Runtime.ConfigPath(),
			"config": settingsConfigView{
				App:           cfg.App,
				Display:       cfg.Display,
				Auth:          authView,
				Scheduler:     cfg.Scheduler,
				Notifications: cfg.Notifications,
				Proxy:         newSettingsProxyView(cfg.Proxy),
				Upstream:      cfg.Upstream,
			},
		},
	})
}

func saveSettingsConfig(c *gin.Context, d *Deps) {
	var in settingsConfigInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}

	path := d.Runtime.ConfigPath()
	cfg, err := config.LoadFile(path)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	cfg.App.Title = in.App.Title
	cfg.App.NotificationPrefix = in.App.NotificationPrefix
	cfg.Display = in.Display.WithDefaults()
	if in.Auth.Password == "" {
		in.Auth.Password = cfg.Auth.Password
	}
	if in.Auth.TokenSecret == "" {
		in.Auth.TokenSecret = cfg.Auth.TokenSecret
	}
	cfg.Auth = in.Auth
	cfg.Scheduler = in.Scheduler
	cfg.Notifications = in.Notifications
	// 代理口令与 auth 一致的"空则保留"语义：GET 返回脱敏视图后，
	// 前端不回传口令时不应清掉已配置的值
	if in.Proxy.Password == "" {
		in.Proxy.Password = cfg.Proxy.Password
	}
	cfg.Proxy = in.Proxy
	cfg.Upstream = in.Upstream.WithDefaults()

	if err := config.Save(path, cfg); err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"config_path": path,
			"message":     "已写入配置文件",
		},
	})
}

func applySettingsConfig(c *gin.Context, d *Deps) {
	result, err := d.Runtime.ApplyFromFile()
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}
