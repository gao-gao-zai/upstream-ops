package api

import (
	"github.com/bejix/upstream-ops/backend/egress"
)

// versionEgressGuard 版本检查（GitHub release）出站守卫。
// 目标是硬编码的 GitHub API，守卫主要拦截异常网络环境下的重定向劫持。
var versionEgressGuard = egress.NewGuard()

// AllowPrivateEgressForTest 测试辅助：放行内网出站（httptest 绑定 127.0.0.1）。
func AllowPrivateEgressForTest() func() {
	versionEgressGuard.AllowPrivate = true
	return func() { versionEgressGuard.AllowPrivate = false }
}
