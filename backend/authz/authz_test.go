package authz

import (
	"net/http"
	"testing"

	"github.com/bejix/upstream-ops/backend/externalapi"
)

func TestExpandIncludesImplications(t *testing.T) {
	got := Expand([]string{PermChannelsManage})
	assertContains(t, got, PermChannelsManage)
	assertContains(t, got, PermChannelsRead)               // manage ⇒ read
	assertNotContains(t, got, PermChannelsCredentialsRead) // manage 不蕴含凭据权限

	got = Expand([]string{PermCaptchaManage})
	assertContains(t, got, PermCaptchaRead)

	// 传递展开：execute ⇒ read
	got = Expand([]string{PermStrategyExecute})
	assertContains(t, got, PermStrategyRead)
	assertNotContains(t, got, PermStrategyManage)
}

func TestExpandDeduplicates(t *testing.T) {
	got := Expand([]string{PermChannelsManage, PermChannelsRead, PermChannelsRead})
	count := 0
	for _, p := range got {
		if p == PermChannelsRead {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("channels:read appears %d times in %v", count, got)
	}
}

func TestExpandPreservesUnknownPermissions(t *testing.T) {
	got := Expand([]string{"legacy:removed"})
	assertContains(t, got, "legacy:removed")
}

func TestImplicationsAcyclic(t *testing.T) {
	// 逐个权限做 DFS，发现回边即失败。
	visiting := map[string]bool{}
	visited := map[string]bool{}
	var visit func(string)
	visit = func(node string) {
		if visited[node] {
			return
		}
		if visiting[node] {
			t.Fatalf("implications 存在环: %s", node)
		}
		visiting[node] = true
		for _, next := range implications[node] {
			visit(next)
		}
		visiting[node] = false
		visited[node] = true
	}
	for source := range implications {
		visit(source)
	}
}

func TestImplicationTargetsExist(t *testing.T) {
	for source, targets := range implications {
		if !IsValidPermission(source) {
			t.Errorf("蕴含来源不在目录中: %s", source)
		}
		for _, target := range targets {
			if !IsValidPermission(target) {
				t.Errorf("蕴含目标不在目录中: %s ⇒ %s", source, target)
			}
		}
	}
}

func TestCatalogMatchesAllPermissions(t *testing.T) {
	all := AllPermissions()
	seen := map[string]int{}
	for _, p := range all {
		seen[p]++
		if seen[p] > 1 {
			t.Errorf("目录中权限重复: %s", p)
		}
	}
	if len(all) != 34 {
		t.Errorf("目录权限数量 = %d, 期望 34（若有意增删请同步更新本测试与文档）", len(all))
	}
	for _, p := range all {
		if !IsValidPermission(p) {
			t.Errorf("AllPermissions 含非法项: %s", p)
		}
	}
}

// Every external scope must map to a real capability on the native role wire.
func TestExternalScopesCoveredByAuthz(t *testing.T) {
	for _, scope := range externalapi.SupportedScopes() {
		if !IsValidPermission(ExternalScopePermission(scope)) {
			t.Errorf("外部 API scope %q 不在 authz 目录中；请对齐词汇", scope)
		}
	}
	machine := externalapi.ScopeChannelsKeysManage
	if ExternalScopePermission(machine) != PermChannelsCredentialsWrite || IsValidPermission(machine) {
		t.Fatal("外部密钥管理必须由管理端凭据权限约束，并与原生角色权限分开")
	}
	assertNotContains(t, Expand([]string{PermChannelsCredentialsWrite, PermExternalClientsManage}), machine)
	assertNotContains(t, externalapi.DefaultScopes(), machine)
	if ExternalScopePermission("unknown") != "" {
		t.Fatal("未知 scope 不得映射到有效权限")
	}
}

func TestPrincipalCan(t *testing.T) {
	super := &Principal{IsSuperAdmin: true}
	if !super.Can(PermSettingsManage) || !super.Can("anything:unknown") {
		t.Fatal("超管应短路放行")
	}
	user := &Principal{Permissions: Expand([]string{PermChannelsOperate})}
	if !user.Can(PermChannelsRead) {
		t.Fatal("operate 应蕴含 read")
	}
	if user.Can(PermChannelsManage) {
		t.Fatal("operate 不应蕴含 manage")
	}
	var nilPrincipal *Principal
	if nilPrincipal.Can(PermChannelsRead) {
		t.Fatal("nil 主体不应有任何权限")
	}
}

func TestMatchRule(t *testing.T) {
	// 运行时 Guard 拿到的是 gin 的 FullPath() 模板（:param 形式），不是实际路径。
	if rule := MatchRule(http.MethodPost, "/api/channels/:id/api-keys/:key_id/reveal"); rule == nil {
		t.Fatal("参数化路径应匹配声明")
	} else {
		if rule.Perm != PermChannelsCredentialsWrite || !rule.Elevated {
			t.Fatalf("reveal 规则错误: %+v", rule)
		}
	}
	if rule := MatchRule(http.MethodGet, "/api/channels/:id"); rule == nil || rule.Perm != PermChannelsRead {
		t.Fatalf("渠道详情规则错误: %+v", rule)
	}
	if rule := MatchRule(http.MethodDelete, "/api/not/a/route"); rule != nil {
		t.Fatalf("未声明路由不应匹配: %+v", rule)
	}
}

func assertContains(t *testing.T, values []string, target string) {
	t.Helper()
	for _, v := range values {
		if v == target {
			return
		}
	}
	t.Fatalf("%v 不包含 %q", values, target)
}

func assertNotContains(t *testing.T, values []string, target string) {
	t.Helper()
	for _, v := range values {
		if v == target {
			t.Fatalf("%v 不应包含 %q", values, target)
		}
	}
}
