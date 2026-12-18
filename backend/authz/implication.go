package authz

import "slices"

// implications 是显式蕴含关系：拥有键权限即自动拥有值列表中的权限。
//
// 存在的原因：外部 API 客户端已按旧粒度授权（例如只有 captcha:manage）。
// 当管理端把 GET /api/captcha-configs 判定为更细的 captcha:read 时，
// 蕴含关系保证已有授权不被破坏（manage ⇒ read）。所有授权判定一律基于
// Expand 之后的集合。
var implications = map[string][]string{
	PermChannelsManage:           {PermChannelsRead},
	PermChannelsOperate:          {PermChannelsRead},
	PermChannelsCredentialsWrite: {PermChannelsCredentialsRead},
	PermDownstreamManage:         {PermDownstreamRead},
	PermBindingsManage:           {PermDownstreamRead},
	PermHealthManage:             {PermHealthRead},
	PermHealthOperate:            {PermHealthRead},
	PermStrategyManage:           {PermStrategyRead},
	PermStrategyExecute:          {PermStrategyRead},
	PermMarginsOperate:           {PermMarginsRead},
	PermNotificationsManage:      {PermNotificationsRead},
	PermCaptchaManage:            {PermCaptchaRead},
	PermSettingsManage:            {PermSettingsRead},
	PermUsersManage:              {PermUsersRead},
	PermRolesManage:               {PermRolesRead},
	PermExternalClientsManage:    {PermExternalClientsRead},
}

// Implications 返回蕴含关系表（副本），供 GET /api/permissions 渲染。
func Implications() map[string][]string {
	out := make(map[string][]string, len(implications))
	for k, v := range implications {
		out[k] = append([]string(nil), v...)
	}
	return out
}

// Expand 计算权限集合的蕴含闭包：返回输入集合加上所有被蕴含的权限。
// 输入顺序保留，新增权限追加在后面；结果去重。
func Expand(perms []string) []string {
	seen := make(map[string]struct{}, len(perms))
	out := make([]string, 0, len(perms))
	// BFS 展开：implications 无环（TestImplicationsAcyclic 强制），队列安全。
	queue := append([]string(nil), perms...)
	for len(queue) > 0 {
		current := queue[0]
		queue = queue[1:]
		if _, ok := seen[current]; ok {
			continue
		}
		if !IsValidPermission(current) {
			// 未知权限原样保留：目录演进期间数据库里可能存有已废弃的权限，
			// 不应让它悄悄消失（管理员能在界面上看到并手动清理）。
			seen[current] = struct{}{}
			out = append(out, current)
			continue
		}
		seen[current] = struct{}{}
		out = append(out, current)
		queue = append(queue, implications[current]...)
	}
	return out
}

// ImpliedBy 返回 perm 的直接蕴含来源（用于界面灰显"由 X 隐含"）。
func ImpliedBy(perm string) []string {
	var out []string
	for source, targets := range implications {
		if slices.Contains(targets, perm) {
			out = append(out, source)
		}
	}
	return out
}
