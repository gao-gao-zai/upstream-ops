package api

import (
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/auth"
	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/gin-gonic/gin"
)

const authCookieName = "uh_token"

func registerAuth(g *gin.RouterGroup, d *Deps) {
	if d.NativeAuth != nil {
		g.GET("/auth/me", func(c *gin.Context) { whoami(c, d) })
		g.POST("/auth/login", hostAuthRequired("login"))
		g.POST("/auth/password", hostAuthRequired("security"))
		g.POST("/auth/step-up", hostAuthRequired("security"))
		g.POST("/auth/logout", hostAuthRequired("logout"))
		return
	}
	g.POST("/auth/login", func(c *gin.Context) { login(c, d) })
	g.GET("/auth/me", func(c *gin.Context) { whoami(c, d) })
	g.POST("/auth/logout", func(c *gin.Context) {
		clearAuthCookie(c)
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	g.POST("/auth/password", func(c *gin.Context) { changeOwnPassword(c, d) })
	g.POST("/auth/step-up", func(c *gin.Context) { stepUp(c, d) })
}

func hostAuthRequired(action string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		c.JSON(http.StatusConflict, gin.H{"code": "host_auth_required", "action": action})
	}
}

type loginInput struct {
	Username string `json:"username" binding:"required"`
	Password string `json:"password" binding:"required"`
}

func login(c *gin.Context, d *Deps) {
	signer := d.Runtime.CurrentSigner()
	identitySvc := d.Runtime.CurrentIdentity()
	// 鉴权关闭：任何登录请求都直接成功；前端在 /auth/me 已经知道无需登录。
	if signer == nil {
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
	source := loginSource(c)
	outcome, err := identitySvc.Login(in.Username, in.Password, source, c.GetHeader("User-Agent"))
	if err != nil {
		publishAPIEvent(c, d, eventbus.Event{
			Type:       "security.login.failed",
			Source:     "security",
			Severity:   eventbus.SeverityWarning,
			Visibility: eventbus.VisibilityAdmin,
			Summary:    "管理端登录失败",
			Data:       map[string]any{"username": in.Username},
		})
		switch {
		case errors.Is(err, identity.ErrTooManyAttempts):
			c.Header("Retry-After", "300")
			c.JSON(http.StatusTooManyRequests, gin.H{"error": "too many login attempts; try again later"})
		case errors.Is(err, identity.ErrUserDisabled):
			c.JSON(http.StatusUnauthorized, gin.H{"error": "account is disabled"})
		default:
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid username or password"})
		}
		return
	}
	user := outcome.User
	token, exp, err := signer.Sign(auth.Claims{
		Sub: uintToString(user.ID),
		Un:  user.Username,
		Ver: user.TokenVersion,
		PV:  user.PermissionsVersion,
	})
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	setAuthCookie(c, token, exp)
	publishAPIEvent(c, d, eventbus.Event{
		Type:       "security.login.succeeded",
		Source:     "security",
		Visibility: eventbus.VisibilityAdmin,
		Summary:    "管理端登录成功",
		Data:       map[string]any{"username": user.Username},
	})
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"expires_at":           exp.Unix(),
			"username":             user.Username,
			"must_change_password": user.MustChangePassword,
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
//   - 鉴权关闭 → 返回 {auth_disabled: true, ...匿名超管信息}，前端据此跳过登录页
//   - 鉴权开启 + 有效 token → 返回用户与权限视图
func whoami(c *gin.Context, d *Deps) {
	c.Header("Cache-Control", "no-store")
	if p := authz.FromContext(c); p != nil && p.NativeProvider == "newapi" {
		// Mirror nativeKeyImpactPermission for existing keys. Foreign downstreams
		// bypass the impact check. Writes still require server-side verification.
		canMutateKeys := p.Can(authz.PermChannelsCredentialsWrite) && (!nativeDownstreamEnabled(d.DownstreamSvc) ||
			(p.NewAPIChannelRead && p.Can(authz.PermDownstreamRead) && (p.IsSuperAdmin || p.AllChannels)))
		c.JSON(http.StatusOK, gin.H{"data": gin.H{
			"auth_provider": "newapi", "protocol_version": 1,
			"native_user_id": p.NativeUserID, "username": p.Username,
			"display_name": p.DisplayName, "is_super_admin": p.IsSuperAdmin,
			"permissions": p.Permissions, "permissions_version": p.PermissionsVersion,
			"auth_disabled": false, "elevated_until": 0,
			"native_partial_scope":        !p.AllChannels,
			"native_key_mutation_allowed": canMutateKeys,
		}})
		return
	}
	if !d.Runtime.AuthEnabled() {
		c.JSON(http.StatusOK, gin.H{
			"data": gin.H{
				"auth_disabled":  true,
				"username":       "anonymous",
				"is_super_admin": true,
			},
		})
		return
	}
	principal := authz.MustPrincipal(c)
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"username":            principal.Username,
			"display_name":        principal.DisplayName,
			"user_id":             principal.UserID,
			"is_super_admin":      principal.IsSuperAdmin,
			"permissions":         principal.Permissions,
			"permissions_version": principal.PermissionsVersion,
			"elevated_until":      unixOrZero(principal.ElevatedUntil),
		},
	})
}

type changePasswordInput struct {
	OldPassword string `json:"old_password" binding:"required"`
	NewPassword string `json:"new_password" binding:"required"`
}

// changeOwnPassword 自助改密。成功后重签 cookie（旧 token 已随 TokenVersion+1 失效）。
func changeOwnPassword(c *gin.Context, d *Deps) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<10)
	var in changePasswordInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	principal := authz.MustPrincipal(c)
	identitySvc := d.Runtime.CurrentIdentity()
	if identitySvc == nil {
		fail(c, http.StatusInternalServerError, errors.New("identity service unavailable"))
		return
	}
	if err := identitySvc.ChangeOwnPassword(principal.UserID, in.OldPassword, in.NewPassword, loginSource(c), c.GetHeader("User-Agent")); err != nil {
		switch {
		case errors.Is(err, identity.ErrInvalidCredentials):
			c.JSON(http.StatusUnauthorized, gin.H{"error": "旧口令不正确"})
		default:
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		}
		return
	}
	publishAPIEvent(c, d, eventbus.Event{
		Type:       "security.password.changed",
		Source:     "security",
		Visibility: eventbus.VisibilityAdmin,
		Summary:    "管理端用户修改了自己的口令",
		Data:       map[string]any{"username": principal.Username},
	})

	// 鉴权关闭时没有可重签的会话（匿名超管），直接返回成功。
	signer := d.Runtime.CurrentSigner()
	if signer == nil {
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"relogin": false}})
		return
	}
	// 拿到改密后的用户信息重签。
	user, err := identitySvc.UserForResign(principal.UserID)
	if err != nil {
		// 改密成功但拿不到新会话：让前端重新登录。
		clearAuthCookie(c)
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"relogin": true}})
		return
	}
	token, exp, err := signer.Sign(auth.Claims{
		Sub: strconv.FormatUint(uint64(user.ID), 10),
		Un:  user.Username,
		Ver: user.TokenVersion,
		PV:  user.PermissionsVersion,
	})
	if err != nil {
		clearAuthCookie(c)
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"relogin": true}})
		return
	}
	setAuthCookie(c, token, exp)
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"relogin": false, "expires_at": exp.Unix()}})
}

type stepUpInput struct {
	Password string `json:"password" binding:"required"`
}

const stepUpWindow = 5 * time.Minute

// stepUp 高危操作前重新输口令。成功后重签一个带 Elev 的 token（5 分钟窗口）。
// 无状态：Elev 只是 Claims 里的时间戳，服务端不保存窗口。
func stepUp(c *gin.Context, d *Deps) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 4<<10)
	var in stepUpInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	principal := authz.MustPrincipal(c)
	signer := d.Runtime.CurrentSigner()
	identitySvc := d.Runtime.CurrentIdentity()

	// 鉴权关闭时不存在"用户口令"，且匿名超管本来就有全部权限，直接成功。
	if signer == nil || identitySvc == nil {
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"elevated_for_seconds": int(stepUpWindow.Seconds())}})
		return
	}
	ok, err := identitySvc.VerifyPasswordForUser(principal.UserID, in.Password)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	if !ok {
		identitySvc.Audit(&principal.UserID, principal.Username, "step_up.failed", "user", uintToString(principal.UserID), "failed", loginSource(c), c.GetHeader("User-Agent"), nil)
		c.JSON(http.StatusUnauthorized, gin.H{"error": "口令不正确"})
		return
	}
	identitySvc.Audit(&principal.UserID, principal.Username, "step_up.succeeded", "user", uintToString(principal.UserID), "success", loginSource(c), c.GetHeader("User-Agent"), nil)

	elevatedUntil := time.Now().Add(stepUpWindow)
	token, exp, err := signer.Sign(auth.Claims{
		Sub:  uintToString(principal.UserID),
		Un:   principal.Username,
		Ver:  principal.TokenVersion,
		PV:   principal.PermissionsVersion,
		Elev: elevatedUntil.Unix(),
	})
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	setAuthCookie(c, token, exp)
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"elevated_for_seconds": int(stepUpWindow.Seconds()),
			"elevated_until":       elevatedUntil.Unix(),
			"expires_at":           exp.Unix(),
		},
	})
}

func uintToString(v uint) string {
	return strconv.FormatUint(uint64(v), 10)
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Unix()
}
