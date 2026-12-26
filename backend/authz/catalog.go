// Package authz 是权限目录与授权判定的单一事实来源。
//
// 它同时服务两个消费者：管理端 WebUI（/api/*，人）与外部 API（/v1/*，机器凭据）。
// 共享权限与 externalapi 使用相同字符串。仅供机器使用的 scope 通过
// ExternalScopePermission 对应到管理端权限，不改变原生会话权限协议。
package authz

// ExternalScopePermission maps a machine scope to the corresponding human
// capability. This is a one-way mapping for the issuer, never a grant to a client.
func ExternalScopePermission(scope string) string {
	if scope == "channels:keys:manage" {
		return PermChannelsCredentialsWrite
	}
	if IsValidPermission(scope) {
		return scope
	}
	return ""
}

// 权限常量。字符串一旦发布即冻结，不可改名。
const (
	PermEventsSubscribe          = "events:subscribe"
	PermEventsRead               = "events:read"
	PermChannelsRead             = "channels:read"
	PermChannelsManage           = "channels:manage"
	PermChannelsOperate          = "channels:operate"
	PermChannelsCredentialsRead  = "channels:credentials:read"
	PermChannelsCredentialsWrite = "channels:credentials:write"
	PermDownstreamRead           = "downstream:read"
	PermDownstreamManage         = "downstream:manage"
	PermBindingsManage           = "bindings:manage"
	PermRatesRead                = "rates:read"
	PermHealthRead               = "health:read"
	PermHealthManage             = "health:manage"
	PermHealthOperate            = "health:operate"
	PermStrategyRead             = "strategy:read"
	PermStrategyManage           = "strategy:manage"
	PermStrategyExecute          = "strategy:execute"
	PermNotificationsRead        = "notifications:read"
	PermNotificationsManage      = "notifications:manage"
	PermCaptchaRead              = "captcha:read"
	PermCaptchaManage            = "captcha:manage"
	PermMarginsRead              = "margins:read"
	PermMarginsOperate           = "margins:operate"
	PermDashboardRead            = "dashboard:read"
	PermLogsRead                 = "logs:read"
	PermSettingsRead             = "settings:read"
	PermSettingsManage           = "settings:manage"
	PermUsersRead                = "users:read"
	PermUsersManage              = "users:manage"
	PermRolesRead                = "roles:read"
	PermRolesManage              = "roles:manage"
	PermAuditRead                = "audit:read"
	PermExternalClientsRead      = "external_clients:read"
	PermExternalClientsManage    = "external_clients:manage"
)

// PermissionDefinition 描述一个权限点，供 GET /api/permissions 渲染权限矩阵。
type PermissionDefinition struct {
	Perm        string `json:"perm"`
	Name        string `json:"name"`
	Description string `json:"description"`
	HighRisk    bool   `json:"high_risk"`
}

// PermissionGroup 按模块分组的权限目录。
type PermissionGroup struct {
	Key         string                 `json:"key"`
	Name        string                 `json:"name"`
	Permissions []PermissionDefinition `json:"permissions"`
}

// HighRisk 是需要 step-up 再认证的权限集合。对应"写"端点在 Guard 中标记 Elevated。
var HighRisk = map[string]struct{}{
	PermUsersManage:              {},
	PermRolesManage:              {},
	PermSettingsManage:           {},
	PermChannelsCredentialsWrite: {},
	PermExternalClientsManage:    {},
}

// catalog 是全部 34 个权限的分组目录。新增权限必须同时更新 implications 与
// TestCatalogMatchesAllPermissions（测试会强制目录、常量、蕴含三处同步）。
var catalog = []PermissionGroup{
	{
		Key:  "dashboard",
		Name: "仪表盘",
		Permissions: []PermissionDefinition{
			{Perm: PermDashboardRead, Name: "仪表盘只读", Description: "读取仪表盘汇总和趋势"},
		},
	},
	{
		Key:  "channels",
		Name: "上游渠道",
		Permissions: []PermissionDefinition{
			{Perm: PermChannelsRead, Name: "渠道只读", Description: "读取渠道配置、状态、余额历史"},
			{Perm: PermChannelsManage, Name: "渠道管理", Description: "创建、修改、删除和启停渠道，清空登录信息"},
			{Perm: PermChannelsOperate, Name: "渠道操作", Description: "测试登录、同步、刷新余额倍率、兑换、充值和订阅"},
			{Perm: PermChannelsCredentialsRead, Name: "渠道凭据只读", Description: "读取上游 API Key 元数据"},
			{Perm: PermChannelsCredentialsWrite, Name: "渠道凭据管理", Description: "创建、修改、删除或一次性揭示上游 API Key"},
		},
	},
	{
		Key:  "rates",
		Name: "倍率",
		Permissions: []PermissionDefinition{
			{Perm: PermRatesRead, Name: "倍率只读", Description: "读取倍率分组和倍率变化历史"},
		},
	},
	{
		Key:  "downstream",
		Name: "下游与绑定",
		Permissions: []PermissionDefinition{
			{Perm: PermDownstreamRead, Name: "下游只读", Description: "读取下游实例和渠道绑定信息"},
			{Perm: PermDownstreamManage, Name: "下游管理", Description: "修改或删除下游配置"},
			{Perm: PermBindingsManage, Name: "绑定管理", Description: "创建、修改和删除上下游渠道绑定与倍率覆盖"},
		},
	},
	{
		Key:  "health",
		Name: "渠道健康",
		Permissions: []PermissionDefinition{
			{Perm: PermHealthRead, Name: "健康只读", Description: "读取渠道健康概览、趋势和探测消费"},
			{Perm: PermHealthManage, Name: "健康管理", Description: "查询上游探测来源，管理健康监控目标、设置和探测计划"},
			{Perm: PermHealthOperate, Name: "健康操作", Description: "立即执行健康采集和探测用量采集"},
		},
	},
	{
		Key:  "margins",
		Name: "毛利",
		Permissions: []PermissionDefinition{
			{Perm: PermMarginsRead, Name: "毛利只读", Description: "读取毛利汇总、趋势和明细"},
			{Perm: PermMarginsOperate, Name: "毛利操作", Description: "刷新或清算毛利数据"},
		},
	},
	{
		Key:  "strategy",
		Name: "策略",
		Permissions: []PermissionDefinition{
			{Perm: PermStrategyRead, Name: "策略只读", Description: "读取策略、计划和执行记录"},
			{Perm: PermStrategyManage, Name: "策略管理", Description: "修改策略并审批或拒绝计划"},
			{Perm: PermStrategyExecute, Name: "策略执行", Description: "执行策略计划或单个动作（直接改动下游路由和价格）"},
		},
	},
	{
		Key:  "notifications",
		Name: "通知",
		Permissions: []PermissionDefinition{
			{Perm: PermNotificationsRead, Name: "通知只读", Description: "读取通知日志和渠道元数据"},
			{Perm: PermNotificationsManage, Name: "通知管理", Description: "管理通知渠道并执行测试"},
		},
	},
	{
		Key:  "captcha",
		Name: "验证码",
		Permissions: []PermissionDefinition{
			{Perm: PermCaptchaRead, Name: "验证码只读", Description: "读取验证码服务配置和余额"},
			{Perm: PermCaptchaManage, Name: "验证码管理", Description: "管理验证码服务配置和余额刷新"},
		},
	},
	{
		Key:  "logs",
		Name: "日志与公告",
		Permissions: []PermissionDefinition{
			{Perm: PermLogsRead, Name: "日志只读", Description: "读取监控日志和上游公告"},
		},
	},
	{
		Key:  "events",
		Name: "事件",
		Permissions: []PermissionDefinition{
			{Perm: PermEventsRead, Name: "事件只读", Description: "读取事件列表与详情"},
			{Perm: PermEventsSubscribe, Name: "事件订阅", Description: "通过 SSE 订阅事件流"},
		},
	},
	{
		Key:  "settings",
		Name: "系统设置",
		Permissions: []PermissionDefinition{
			{Perm: PermSettingsRead, Name: "设置只读", Description: "读取脱敏后的运行设置"},
			{Perm: PermSettingsManage, Name: "设置管理", Description: "修改运行设置、应用配置与代理测试"},
		},
	},
	{
		Key:  "users",
		Name: "用户",
		Permissions: []PermissionDefinition{
			{Perm: PermUsersRead, Name: "用户只读", Description: "读取用户列表与详情"},
			{Perm: PermUsersManage, Name: "用户管理", Description: "创建、修改、删除用户，重置密码，强制下线"},
		},
	},
	{
		Key:  "roles",
		Name: "角色",
		Permissions: []PermissionDefinition{
			{Perm: PermRolesRead, Name: "角色只读", Description: "读取角色列表与权限目录"},
			{Perm: PermRolesManage, Name: "角色管理", Description: "创建、修改和删除自定义角色"},
		},
	},
	{
		Key:  "audit",
		Name: "审计",
		Permissions: []PermissionDefinition{
			{Perm: PermAuditRead, Name: "审计只读", Description: "读取安全审计日志"},
		},
	},
	{
		Key:  "external_clients",
		Name: "外部 API 凭据",
		Permissions: []PermissionDefinition{
			{Perm: PermExternalClientsRead, Name: "外部凭据只读", Description: "读取外部 API 客户端列表与 scope 目录"},
			{Perm: PermExternalClientsManage, Name: "外部凭据管理", Description: "创建、修改、撤销和轮换外部 API 客户端"},
		},
	},
}

// Catalog 返回分组权限目录（副本）。
func Catalog() []PermissionGroup {
	out := make([]PermissionGroup, len(catalog))
	copy(out, catalog)
	return out
}

// AllPermissions 返回目录中的全部权限字符串。
func AllPermissions() []string {
	var out []string
	for _, group := range catalog {
		for _, def := range group.Permissions {
			out = append(out, def.Perm)
		}
	}
	return out
}

// IsValidPermission 判断字符串是否为目录中的合法权限。
func IsValidPermission(perm string) bool {
	for _, group := range catalog {
		for _, def := range group.Permissions {
			if def.Perm == perm {
				return true
			}
		}
	}
	return false
}
