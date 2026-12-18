package api

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/gin-gonic/gin"
)

// nativeScopeGuard runs only for gateway identities. Collection adapters filter
// before counting/pagination; an endpoint without a scoped adapter is closed for
// a partial scope. Shared settings, global pricing and automatic policies still
// require full scope.
// Legacy authentication and background repositories retain their own behavior.
func nativeScopeGuard() gin.HandlerFunc {
	return func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" {
			c.Next()
			return
		}
		if (c.FullPath() == "/api/downstream/channels" || c.FullPath() == "/api/downstream/control" || c.FullPath() == "/api/downstream/channels/:channel_id/context") && !p.NewAPIChannelRead {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"code": "permission_denied", "required": "channel:read"})
			return
		}
		if p.IsSuperAdmin || p.AllChannels {
			c.Next()
			return
		}
		route := c.FullPath()
		if route == "/api/auth/me" || route == "/api/version" || route == "/api/permissions" {
			c.Next()
			return
		}
		if strings.HasPrefix(route, "/api/channels/:id") {
			id, err := strconv.ParseUint(c.Param("id"), 10, 32)
			if err != nil || !p.CanSeeChannel(uint(id)) {
				c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "channel not found"})
				return
			}
			// Only reviewed account-local operations accept a partial scope.
			// Updates/deletion and any future routes remain closed by default.
			switch c.Request.Method + " " + route {
			case "GET /api/channels/:id", "GET /api/channels/:id/rates", "GET /api/channels/:id/balance-history",
				"GET /api/channels/:id/catfk/products", "GET /api/channels/:id/catfk/quote", "GET /api/channels/:id/catfk/order",
				"POST /api/channels/:id/catfk/orders", "POST /api/channels/:id/catfk/orders/:order_id/qr", "POST /api/channels/:id/catfk/orders/:order_id/poll",
				"POST /api/channels/:id/catfk/orders/:order_id/reveal", "POST /api/channels/:id/catfk/orders/:order_id/resolve",
				"GET /api/channels/:id/recharge-info", "GET /api/channels/:id/subscription-info", "GET /api/channels/:id/subscription-usage",
				"GET /api/channels/:id/api-keys", "GET /api/channels/:id/api-keys/groups",
				// The impact handler requires full scope for a native downstream;
				// a foreign downstream only returns native=false.
				"GET /api/channels/:id/api-keys/:key_id/native-impact",
				"POST /api/channels/:id/clear-login-info", "POST /api/channels/:id/enable", "POST /api/channels/:id/disable",
				"POST /api/channels/:id/test-login", "POST /api/channels/:id/refresh-balance", "POST /api/channels/:id/refresh-rates",
				"POST /api/channels/:id/redeem", "POST /api/channels/:id/recharge", "POST /api/channels/:id/subscription",
				"POST /api/channels/:id/api-keys", "PUT /api/channels/:id/api-keys/:key_id", "DELETE /api/channels/:id/api-keys/:key_id",
				"POST /api/channels/:id/api-keys/:key_id/reveal", "POST /api/channels/:id/sync":
				c.Next()
			default:
				nativeScopeRequired(c)
			}
			return
		}
		if c.Request.Method == http.MethodGet {
			switch route {
			case "/api/channels", "/api/monitor-logs", "/api/announcements", "/api/downstream/channels", "/api/downstream/channels/:channel_id/context",
				"/api/dashboard/summary", "/api/dashboard/balance-trend", "/api/dashboard/cost-trend", "/api/rate-groups", "/api/rate-changes",
				"/api/health/overview", "/api/health/targets", "/api/health/settings", "/api/health/channels/:id/trend", "/api/health/channels/:id/observations", "/api/health/channels/:id/transitions",
				"/api/downstream/margins/summary", "/api/downstream/margins/trend", "/api/downstream/margins/breakdown", "/api/downstream/margins/detail",
				"/api/strategy/overview", "/api/strategy/policy", "/api/strategy/plans", "/api/strategy/plans/:id", "/api/strategy/executions", "/api/strategy/executions/:id",
				"/api/strategy/plans/:id/native-command",
				"/api/events", "/api/events/:id", "/api/events/stream":
				if strings.HasPrefix(route, "/api/health/") && c.Query("sync") != "" && c.Query("sync") != "false" {
					nativeScopeRequired(c)
					return
				}
				c.Next()
				return
			}
		}
		if c.Request.Method == http.MethodPost && (route == "/api/strategy/plans/:id/native-execute" || route == "/api/strategy/plans/:id/native-recover") {
			c.Next()
			return
		}
		nativeScopeRequired(c)
	}
}

func nativeScopeRequired(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"code": "native_full_scope_required", "error": "该功能目前需要全部渠道范围授权"})
}

func nativeScopedPrincipal(c *gin.Context) *authz.Principal {
	p := authz.FromContext(c)
	if p != nil && p.NativeProvider == "newapi" && !p.IsSuperAdmin && !p.AllChannels {
		return p
	}
	return nil
}

// Only non-secret route metadata is audited. Query strings, bodies, passwords,
// keys, cookies and assertions must never enter the audit payload.
func nativeRequestAudit(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" || d.Runtime == nil {
			c.Next()
			return
		}
		identity := d.Runtime.CurrentIdentity()
		if identity == nil {
			c.Next()
			return
		}
		c.Next()
		result := "success"
		if c.Writer.Status() >= 400 {
			result = "denied_or_failed"
		}
		channelID, _ := strconv.ParseUint(c.Param("id"), 10, 64)
		downstreamID, _ := strconv.ParseUint(c.Param("channel_id"), 10, 64)
		keyID, _ := strconv.ParseInt(c.Param("key_id"), 10, 64)
		identity.AuditPrincipal(p, "native.request", "route", c.FullPath(), result, c.ClientIP(), "", map[string]any{
			"request_id": p.NativeRequestID, "method": c.Request.Method, "status": c.Writer.Status(), "result": result,
			"channel_id": channelID, "downstream_channel_id": downstreamID, "upstream_key_id": keyID,
		})
	}
}
