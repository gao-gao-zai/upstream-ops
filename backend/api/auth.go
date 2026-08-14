package api

import (
	"errors"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/gin-gonic/gin"
)

const authCookieName = "uh_token"

func registerAuth(g *gin.RouterGroup, d *Deps) {
	g.POST("/auth/login", func(c *gin.Context) { login(c, d) })
	g.GET("/auth/me", func(c *gin.Context) { whoami(c, d) })
	g.POST("/auth/logout", func(c *gin.Context) {
		clearAuthCookie(c)
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
}

type loginInput struct {
	Username string `json:"username" binding:"required"`
	Password string `json:"password" binding:"required"`
}

func login(c *gin.Context, d *Deps) {
	// 鉴权关闭：任何登录请求都直接成功；前端在 /auth/me 已经知道无需登录。
	authSvc := d.Runtime.CurrentAuth()
	if authSvc == nil {
		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"auth_disabled": true,
				"username":      "anonymous",
			},
		})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<10)
	var in loginInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	token, exp, err := authSvc.LoginFor(loginSource(c), in.Username, in.Password)
	if err != nil {
		publishAPIEvent(c, d, eventbus.Event{
			Type:       "security.login.failed",
			Source:     "security",
			Severity:   eventbus.SeverityWarning,
			Visibility: eventbus.VisibilityAdmin,
			Summary:    "管理端登录失败",
			Data:       map[string]any{"username": in.Username},
		})
		if errors.Is(err, auth.ErrTooManyAttempts) {
			c.Header("Retry-After", "300")
			c.JSON(http.StatusTooManyRequests, gin.H{"error": "too many login attempts; try again later"})
			return
		}
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid username or password"})
		return
	}
	setAuthCookie(c, token, exp)
	publishAPIEvent(c, d, eventbus.Event{
		Type:       "security.login.succeeded",
		Source:     "security",
		Visibility: eventbus.VisibilityAdmin,
		Summary:    "管理端登录成功",
		Data:       map[string]any{"username": authSvc.Username()},
	})
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"expires_at": exp.Unix(),
			"username":   authSvc.Username(),
		},
	})
}

func setAuthCookie(c *gin.Context, token string, expiresAt time.Time) {
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(
		authCookieName,
		token,
		int(time.Until(expiresAt).Seconds()),
		"/",
		"",
		requestIsSecure(c),
		true,
	)
	c.Header("Cache-Control", "no-store")
}

func clearAuthCookie(c *gin.Context) {
	c.SetSameSite(http.SameSiteLaxMode)
	c.SetCookie(authCookieName, "", -1, "/", "", requestIsSecure(c), true)
	c.Header("Cache-Control", "no-store")
}

func requestIsSecure(c *gin.Context) bool {
	if c.Request.TLS != nil {
		return true
	}
	return strings.EqualFold(c.GetHeader("X-Forwarded-Proto"), "https")
}

func loginSource(c *gin.Context) string {
	remote := requestRemoteIP(c.Request)
	if remote != nil && (remote.IsPrivate() || remote.IsLoopback()) {
		if forwarded := net.ParseIP(strings.TrimSpace(c.GetHeader("X-Real-IP"))); forwarded != nil {
			return forwarded.String()
		}
		if first, _, _ := strings.Cut(c.GetHeader("X-Forwarded-For"), ","); first != "" {
			if forwarded := net.ParseIP(strings.TrimSpace(first)); forwarded != nil {
				return forwarded.String()
			}
		}
	}
	if remote != nil {
		return remote.String()
	}
	return c.Request.RemoteAddr
}

func requestRemoteIP(r *http.Request) net.IP {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	return net.ParseIP(strings.TrimSpace(host))
}

// whoami 既是"前端启动探测"接口也是"已登录信息"接口。
//
//   - 鉴权关闭 → 返回 {auth_disabled: true}，前端据此跳过登录页
//   - 鉴权开启但未带 token → 中间件已经在前面 401 拦截，根本走不到这里
//   - 鉴权开启 + 有效 token → 返回 username
func whoami(c *gin.Context, d *Deps) {
	c.Header("Cache-Control", "no-store")
	if d.Runtime.CurrentAuth() == nil {
		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"auth_disabled": true,
				"username":      "anonymous",
			},
		})
		return
	}
	sub, _ := c.Get("authSubject")
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"username": sub}})
}
