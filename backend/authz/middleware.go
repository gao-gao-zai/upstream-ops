package authz

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Guard 是管理端 /api 的授权守卫（fail-closed）。
//
// 职责边界：只做"这条路由需要什么权限"的判定。认证（token 解析、用户装载）
// 由原生认证或 runtimeconfig.AuthMiddleware 在前面完成并注入 Principal。
//
// 未声明的路由一律 403（route_not_declared）而不是放行——新增路由漏写权限时
// 表现为"全被拒绝"而非"裸奔"，由 TestEveryAPIRouteDeclaresPermission 在 CI 兜底。
func Guard(deny func(c *gin.Context, status int, code, message string, extra map[string]any)) gin.HandlerFunc {
	return func(c *gin.Context) {
		fullPath := c.FullPath()
		if fullPath == "" {
			// gin 在 NoRoute 下 FullPath 为空；/api 前缀已在 api.go 拦 404，
			// 这里防御性拒绝，避免任何意外路径绕过守卫。
			denyGuard(c, deny, http.StatusForbidden, "route_not_declared", "该接口尚未声明权限，已按默认拒绝处理", nil)
			return
		}
		rule := MatchRule(c.Request.Method, fullPath)
		if rule == nil {
			denyGuard(c, deny, http.StatusForbidden, "route_not_declared", "该接口尚未声明权限，已按默认拒绝处理", map[string]any{
				"route": c.Request.Method + " " + fullPath,
			})
			return
		}
		if rule.Public {
			c.Next()
			return
		}
		p := FromContext(c)
		if p == nil {
			// 无 Principal 却命中了非公开路由：认证中间件未启用（AUTH_ENABLED=false
			// 时会注入匿名超管，正常不会走到这里）。按未登录拒绝。
			unauthorized(c)
			return
		}
		if rule.Perm != "" && !p.Can(rule.Perm) {
			denyGuard(c, deny, http.StatusForbidden, "permission_denied", "缺少访问该接口所需的权限", map[string]any{
				"required": rule.Perm,
			})
			return
		}
		// These two GET routes optionally write the synchronized target inventory.
		if c.Request.Method == http.MethodGet && (fullPath == "/api/health/settings" || fullPath == "/api/health/targets") &&
			c.Query("sync") == "true" && !p.Can(PermHealthManage) {
			denyGuard(c, deny, http.StatusForbidden, "permission_denied", "同步健康监控目标需要健康管理权限", map[string]any{"required": PermHealthManage})
			return
		}
		elevated := p.Elevated()
		if p.NativeProvider != "" {
			elevated = p.NativeVerified
		}
		requiresElevation := rule.Elevated
		if p.NativeProvider == "newapi" {
			_, highRisk := HighRisk[rule.Perm]
			requiresElevation = requiresElevation || highRisk
		}
		if requiresElevation && !elevated {
			if p.NativeProvider == "newapi" {
				operation, exists := c.Get("native.operation")
				if !exists {
					c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "native operation unavailable"})
					return
				}
				c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
					"error":     "该操作需要安全验证",
					"code":      "SECURITY_PROOF_REQUIRED",
					"operation": operation,
				})
				return
			}
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{
				"error": "该操作需要重新输入密码确认",
				"code":  "step_up_required",
			})
			return
		}
		c.Next()
	}
}

func denyGuard(c *gin.Context, deny func(*gin.Context, int, string, string, map[string]any), status int, code, message string, extra map[string]any) {
	if deny != nil {
		deny(c, status, code, message, extra)
		c.Abort()
		return
	}
	c.AbortWithStatusJSON(status, gin.H{"error": message, "code": code})
}

func unauthorized(c *gin.Context) {
	c.Header("WWW-Authenticate", "Bearer")
	c.Header("Cache-Control", "no-store")
	c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "authentication required"})
}
