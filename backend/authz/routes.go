package authz

import "net/http"

// RouteRule 声明一条管理端路由所需的权限。
//
//   - Public=true         完全免鉴权（登录、登出、版本探测）
//   - Perm==""            仅需登录（自助接口：/auth/me、改自己密码）
//   - Perm!=""+Elevated   高危写操作，另需 step-up 再认证窗口
type RouteRule struct {
	Method   string
	Pattern  string
	Perm     string
	Public   bool
	Elevated bool
}

// routeRules 是 /api 全部路由的权限声明表（fail-closed 守卫的数据源）。
//
// 维护规则：新增路由必须同步在此声明，TestEveryAPIRouteDeclaresPermission
// 会遍历 gin 路由树强制校验；删除路由时 TestNoStaleAuthzRule 会发现幽灵规则。
var routeRules = []RouteRule{
	// ---------- 公开 ----------
	{Method: http.MethodPost, Pattern: "/api/auth/login", Public: true},
	{Method: http.MethodPost, Pattern: "/api/auth/logout", Public: true},
	{Method: http.MethodGet, Pattern: "/api/version", Public: true},

	// ---------- 自助 ----------
	{Method: http.MethodGet, Pattern: "/api/auth/me"},
	{Method: http.MethodPost, Pattern: "/api/auth/password"},
	{Method: http.MethodPost, Pattern: "/api/auth/step-up"},

	// ---------- 用户管理 ----------
	{Method: http.MethodGet, Pattern: "/api/users", Perm: PermUsersRead},
	{Method: http.MethodPost, Pattern: "/api/users", Perm: PermUsersManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/users/:id", Perm: PermUsersRead},
	{Method: http.MethodPut, Pattern: "/api/users/:id", Perm: PermUsersManage, Elevated: true},
	{Method: http.MethodDelete, Pattern: "/api/users/:id", Perm: PermUsersManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/users/:id/reset-password", Perm: PermUsersManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/users/:id/status", Perm: PermUsersManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/users/:id/revoke-sessions", Perm: PermUsersManage, Elevated: true},

	// ---------- 角色与权限目录 ----------
	{Method: http.MethodGet, Pattern: "/api/roles", Perm: PermRolesRead},
	{Method: http.MethodPost, Pattern: "/api/roles", Perm: PermRolesManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/roles/:id", Perm: PermRolesRead},
	{Method: http.MethodPut, Pattern: "/api/roles/:id", Perm: PermRolesManage, Elevated: true},
	{Method: http.MethodDelete, Pattern: "/api/roles/:id", Perm: PermRolesManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/permissions", Perm: PermRolesRead},

	// ---------- 审计 ----------
	{Method: http.MethodGet, Pattern: "/api/audit-logs", Perm: PermAuditRead},

	// ---------- 外部 API 凭据（仅管理端；/v1 不暴露）----------
	{Method: http.MethodGet, Pattern: "/api/external-clients", Perm: PermExternalClientsRead},
	{Method: http.MethodGet, Pattern: "/api/external-clients/catalog", Perm: PermExternalClientsRead},
	{Method: http.MethodGet, Pattern: "/api/external-clients/scopes", Perm: PermExternalClientsRead},
	{Method: http.MethodPost, Pattern: "/api/external-clients", Perm: PermExternalClientsManage, Elevated: true},
	{Method: http.MethodPut, Pattern: "/api/external-clients/:id", Perm: PermExternalClientsManage, Elevated: true},
	{Method: http.MethodDelete, Pattern: "/api/external-clients/:id", Perm: PermExternalClientsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/external-clients/:id/rotate", Perm: PermExternalClientsManage, Elevated: true},

	// ---------- 上游渠道 ----------
	{Method: http.MethodGet, Pattern: "/api/channels", Perm: PermChannelsRead},
	{Method: http.MethodPost, Pattern: "/api/channels", Perm: PermChannelsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/channels/sync-all", Perm: PermChannelsOperate},
	{Method: http.MethodGet, Pattern: "/api/channels/:id", Perm: PermChannelsRead},
	{Method: http.MethodPut, Pattern: "/api/channels/:id", Perm: PermChannelsManage, Elevated: true},
	{Method: http.MethodDelete, Pattern: "/api/channels/:id", Perm: PermChannelsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/clear-login-info", Perm: PermChannelsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/enable", Perm: PermChannelsManage},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/disable", Perm: PermChannelsManage},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/test-login", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/refresh-balance", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/refresh-rates", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/sync", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/redeem", Perm: PermChannelsOperate},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/recharge-info", Perm: PermChannelsRead},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/recharge", Perm: PermChannelsOperate},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/catfk/products", Perm: PermChannelsRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/catfk/quote", Perm: PermChannelsRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/catfk/order", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/catfk/orders", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/catfk/orders/:order_id/qr", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/catfk/orders/:order_id/poll", Perm: PermChannelsOperate},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/catfk/orders/:order_id/reveal", Perm: PermChannelsOperate, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/catfk/orders/:order_id/resolve", Perm: PermChannelsOperate, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/subscription-info", Perm: PermChannelsRead},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/subscription", Perm: PermChannelsOperate},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/subscription-usage", Perm: PermChannelsRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/rates", Perm: PermRatesRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/balance-history", Perm: PermChannelsRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/api-keys/groups", Perm: PermChannelsCredentialsRead},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/api-keys", Perm: PermChannelsCredentialsRead},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/api-keys", Perm: PermChannelsCredentialsWrite},
	{Method: http.MethodPut, Pattern: "/api/channels/:id/api-keys/:key_id", Perm: PermChannelsCredentialsWrite},
	{Method: http.MethodDelete, Pattern: "/api/channels/:id/api-keys/:key_id", Perm: PermChannelsCredentialsWrite},
	{Method: http.MethodPost, Pattern: "/api/channels/:id/api-keys/:key_id/reveal", Perm: PermChannelsCredentialsWrite, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/channels/:id/api-keys/:key_id/native-impact", Perm: PermChannelsCredentialsRead},

	// ---------- 下游与绑定 ----------
	{Method: http.MethodGet, Pattern: "/api/downstream", Perm: PermDownstreamRead},
	{Method: http.MethodPut, Pattern: "/api/downstream", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodDelete, Pattern: "/api/downstream", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/downstream/test", Perm: PermDownstreamManage},
	{Method: http.MethodGet, Pattern: "/api/downstream/summary", Perm: PermDownstreamRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/channels", Perm: PermDownstreamRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/channels/:channel_id/context", Perm: PermDownstreamRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/group-ratio-control", Perm: PermDownstreamRead},
	{Method: http.MethodPatch, Pattern: "/api/downstream/group-ratio-control", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodPatch, Pattern: "/api/downstream/group-ratio-recover", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/downstream/control", Perm: PermDownstreamRead},
	{Method: http.MethodPatch, Pattern: "/api/downstream/control", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/downstream/channels/:channel_id/native-association", Perm: PermBindingsManage},
	{Method: http.MethodPost, Pattern: "/api/downstream/channels/:channel_id/native-association", Perm: PermBindingsManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/downstream/channels/:channel_id/native-key-control", Perm: PermBindingsManage},
	{Method: http.MethodPost, Pattern: "/api/downstream/native-key-control", Perm: PermBindingsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/downstream/native-key-recover", Perm: PermBindingsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/downstream/native-temporary-ratio", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/downstream/native-temporary-ratio-recover", Perm: PermDownstreamManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/downstream/temporary-group-ratios", Perm: PermDownstreamRead},
	{Method: http.MethodPut, Pattern: "/api/downstream/groups/:group/temporary-ratio", Perm: PermDownstreamManage},
	{Method: http.MethodDelete, Pattern: "/api/downstream/groups/:group/temporary-ratio", Perm: PermDownstreamManage},
	{Method: http.MethodGet, Pattern: "/api/downstream/key-options", Perm: PermBindingsManage},
	{Method: http.MethodPut, Pattern: "/api/downstream/channels/:channel_id/binding", Perm: PermBindingsManage},
	{Method: http.MethodPut, Pattern: "/api/downstream/channels/:channel_id/ratio-override", Perm: PermBindingsManage},
	{Method: http.MethodDelete, Pattern: "/api/downstream/channels/:channel_id/binding", Perm: PermBindingsManage, Elevated: true},

	// ---------- 毛利 ----------
	{Method: http.MethodGet, Pattern: "/api/downstream/margins/summary", Perm: PermMarginsRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/margins/trend", Perm: PermMarginsRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/margins/breakdown", Perm: PermMarginsRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/margins/detail", Perm: PermMarginsRead},
	{Method: http.MethodGet, Pattern: "/api/downstream/margins/jobs", Perm: PermMarginsRead},
	{Method: http.MethodPost, Pattern: "/api/downstream/margins/refresh", Perm: PermMarginsOperate},
	{Method: http.MethodPost, Pattern: "/api/downstream/margins/reconcile", Perm: PermMarginsOperate},

	// ---------- 倍率 ----------
	{Method: http.MethodGet, Pattern: "/api/rate-groups", Perm: PermRatesRead},
	{Method: http.MethodGet, Pattern: "/api/rate-changes", Perm: PermRatesRead},

	// ---------- 渠道健康 ----------
	{Method: http.MethodGet, Pattern: "/api/health/overview", Perm: PermHealthRead},
	{Method: http.MethodGet, Pattern: "/api/health/settings", Perm: PermHealthRead},
	{Method: http.MethodGet, Pattern: "/api/health/probe-sources", Perm: PermHealthManage},
	{Method: http.MethodGet, Pattern: "/api/health/targets", Perm: PermHealthRead},
	{Method: http.MethodGet, Pattern: "/api/health/channels/:id/trend", Perm: PermHealthRead},
	{Method: http.MethodGet, Pattern: "/api/health/channels/:id/observations", Perm: PermHealthRead},
	{Method: http.MethodGet, Pattern: "/api/health/channels/:id/transitions", Perm: PermHealthRead},
	{Method: http.MethodPost, Pattern: "/api/health/probe-keys", Perm: PermHealthManage},
	{Method: http.MethodPost, Pattern: "/api/health/probe-plans/dedicated", Perm: PermHealthManage},
	{Method: http.MethodPost, Pattern: "/api/health/probe-plans", Perm: PermHealthManage},
	{Method: http.MethodPut, Pattern: "/api/health/probe-plans/:id", Perm: PermHealthManage},
	{Method: http.MethodDelete, Pattern: "/api/health/probe-plans/:id", Perm: PermHealthManage},
	{Method: http.MethodPost, Pattern: "/api/health/settings/preview", Perm: PermHealthManage},
	{Method: http.MethodPut, Pattern: "/api/health/settings", Perm: PermHealthManage},
	{Method: http.MethodPut, Pattern: "/api/health/targets", Perm: PermHealthManage},
	{Method: http.MethodPost, Pattern: "/api/health/collect", Perm: PermHealthOperate},
	{Method: http.MethodPost, Pattern: "/api/health/probe-usage/collect", Perm: PermHealthOperate},

	// ---------- 策略 ----------
	{Method: http.MethodGet, Pattern: "/api/strategy/overview", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/automation-status", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/policy", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/native-pricing-automation", Perm: PermStrategyRead},
	{Method: http.MethodPost, Pattern: "/api/strategy/native-pricing-automation", Perm: PermStrategyManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/strategy/native-automation", Perm: PermStrategyRead},
	{Method: http.MethodPost, Pattern: "/api/strategy/native-automation", Perm: PermStrategyManage, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/strategy/plans", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/plans/:id", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/plans/:id/native-command", Perm: PermStrategyExecute},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-recover", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-pricing-execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-pricing-recover", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/strategy/plans/:id/native-override-command", Perm: PermStrategyRead},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-override-execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-override-recover", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-pricing-override-execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/native-pricing-override-recover", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodGet, Pattern: "/api/strategy/executions", Perm: PermStrategyRead},
	{Method: http.MethodGet, Pattern: "/api/strategy/executions/:id", Perm: PermStrategyRead},
	{Method: http.MethodPut, Pattern: "/api/strategy/policy", Perm: PermStrategyManage},
	{Method: http.MethodPost, Pattern: "/api/strategy/evaluate", Perm: PermStrategyManage},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/approve", Perm: PermStrategyManage},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/reject", Perm: PermStrategyManage},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/actions/:action_id/execute", Perm: PermStrategyExecute, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/strategy/plans/:id/actions/:action_id/confirm-execute", Perm: PermStrategyExecute, Elevated: true},

	// ---------- 通知 ----------
	{Method: http.MethodGet, Pattern: "/api/notifications/channels", Perm: PermNotificationsRead},
	{Method: http.MethodGet, Pattern: "/api/notifications/coordination", Perm: PermNotificationsRead},
	{Method: http.MethodGet, Pattern: "/api/notifications/logs", Perm: PermNotificationsRead},
	{Method: http.MethodPost, Pattern: "/api/notifications/channels", Perm: PermNotificationsManage},
	{Method: http.MethodPut, Pattern: "/api/notifications/channels/:id", Perm: PermNotificationsManage},
	{Method: http.MethodDelete, Pattern: "/api/notifications/channels/:id", Perm: PermNotificationsManage},
	{Method: http.MethodPost, Pattern: "/api/notifications/channels/:id/test", Perm: PermNotificationsManage},

	// ---------- 验证码 ----------
	{Method: http.MethodGet, Pattern: "/api/captcha-configs", Perm: PermCaptchaRead},
	{Method: http.MethodPost, Pattern: "/api/captcha-configs", Perm: PermCaptchaManage},
	{Method: http.MethodPut, Pattern: "/api/captcha-configs/:id", Perm: PermCaptchaManage},
	{Method: http.MethodPost, Pattern: "/api/captcha-configs/:id/refresh-balance", Perm: PermCaptchaManage},
	{Method: http.MethodDelete, Pattern: "/api/captcha-configs/:id", Perm: PermCaptchaManage},

	// ---------- 公告与日志 ----------
	{Method: http.MethodGet, Pattern: "/api/announcements", Perm: PermLogsRead},
	{Method: http.MethodGet, Pattern: "/api/monitor-logs", Perm: PermLogsRead},

	// ---------- 仪表盘 ----------
	{Method: http.MethodGet, Pattern: "/api/dashboard/summary", Perm: PermDashboardRead},
	{Method: http.MethodGet, Pattern: "/api/dashboard/balance-trend", Perm: PermDashboardRead},
	{Method: http.MethodGet, Pattern: "/api/dashboard/cost-trend", Perm: PermDashboardRead},

	// ---------- 事件 ----------
	{Method: http.MethodGet, Pattern: "/api/events", Perm: PermEventsRead},
	{Method: http.MethodGet, Pattern: "/api/events/stream", Perm: PermEventsSubscribe},
	{Method: http.MethodGet, Pattern: "/api/events/:id", Perm: PermEventsRead},

	// ---------- 设置 ----------
	{Method: http.MethodGet, Pattern: "/api/settings/config", Perm: PermSettingsRead},
	{Method: http.MethodPut, Pattern: "/api/settings/config", Perm: PermSettingsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/settings/apply", Perm: PermSettingsManage, Elevated: true},
	{Method: http.MethodPost, Pattern: "/api/settings/proxy/test", Perm: PermSettingsManage},
}

// Rules 返回声明表副本。
func Rules() []RouteRule {
	out := make([]RouteRule, len(routeRules))
	copy(out, routeRules)
	return out
}

// MatchRule 按 method + gin FullPath 匹配声明。找不到返回 nil。
// 不做参数模式匹配：gin 的 FullPath() 已是带 :param 的模板形式，
// 与声明表逐字相等即可（与 externalRouteGuard 的做法一致）。
func MatchRule(method, fullPath string) *RouteRule {
	for i := range routeRules {
		if routeRules[i].Method == method && routeRules[i].Pattern == fullPath {
			rule := routeRules[i]
			return &rule
		}
	}
	return nil
}
