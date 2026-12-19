package api

import (
	"errors"
	"net/http"

	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/runtimeconfig"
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
	Enabled             bool   `json:"enabled"`
	VersionCheckEnabled bool   `json:"versionCheckEnabled"`
	Protocol            string `json:"protocol"`
	Host                string `json:"host"`
	Port                int    `json:"port"`
	Username            string `json:"username"`
	// Password 不返回明文；PasswordConfigured 告知前端是否已配置。
	Password           string `json:"password"`
	PasswordConfigured bool   `json:"passwordConfigured"`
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
	stable := c.Query("stable") == "true"
	cfg, err := d.Runtime.ReadSettingsFile(stable)
	if settingsConflict(c, err) {
		return
	}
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
	// 多用户模式：Enabled 反映运行态；Username/Password 降级为"引导管理员凭据"，
	// 已配置时向界面展示"引导凭据已设置"状态，不再作为登录账号本身。
	// Conflict review must show the draft, even when the running service
	// still has authentication enabled and the file would disable it.
	if !stable && d.Runtime.AuthEnabled() {
		authView.Enabled = true
		authView.PasswordConfigured = cfg.Auth.Password != "" || authView.PasswordConfigured
	}
	if identitySvc := d.Runtime.CurrentIdentity(); identitySvc != nil {
		// 展示库里引导账号的口令状态：随机生成口令时配置里没有明文，
		// 但库里一定有哈希（EnsureBootstrapAdmin 保证），因此按配置推导即可。
		if cfg.Auth.Username != "" {
			authView.PasswordConfigured = true
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"config_path":         d.Runtime.ConfigPath(),
			"notify_coordination": buildNotifyCoordinationView(d),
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

	delegatedEvents, err := config.ValidateDelegatedEvents(in.Notifications.DelegatedEvents)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	in.Notifications.DelegatedEvents = delegatedEvents

	path := d.Runtime.ConfigPath()
	_, err = d.Runtime.UpdateFile(c.Request.Context(), func(cfg *config.Config) {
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
	}, false)
	if settingsConflict(c, err) {
		return
	}
	if err != nil {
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
	result, err := d.Runtime.UpdateFile(c.Request.Context(), nil, true)
	if settingsConflict(c, err) {
		return
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": result})
}

const (
	settingsChangedMessage = "配置文件已变更，请重新读取并合并修改后再提交，不要自动重试"
	settingsSavedMessage   = "配置文件已写入，但未应用到运行时，请重新读取并核对后再应用，不要自动重试"
)

func settingsConflict(c *gin.Context, err error) bool {
	if errors.Is(err, runtimeconfig.ErrChanged) {
		c.JSON(http.StatusConflict, gin.H{"code": "settings_changed", "error": settingsChangedMessage})
		return true
	}
	if errors.Is(err, runtimeconfig.ErrSavedNotApplied) {
		c.JSON(http.StatusConflict, gin.H{"code": "settings_saved_not_applied", "error": settingsSavedMessage})
		return true
	}
	if !errors.Is(err, runtimeconfig.ErrBusy) {
		return false
	}
	c.Header("Retry-After", "5")
	c.JSON(http.StatusConflict, gin.H{"code": "settings_busy", "error": "设置或调度任务正忙，请稍后重新读取并核对配置"})
	return true
}
