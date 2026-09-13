package downstream

import (
	"github.com/bejix/upstream-ops/backend/egress"
)

// egressGuard 下游 API 出站守卫。
// 下游 SiteURL 已有 normalizeSiteURL 做写入校验，这里补连接层防护
// （重定向到内网、DNS rebinding）。
var egressGuard = egress.NewGuard()

// AllowPrivateEgressForTest 测试辅助：放行内网出站（httptest 绑定 127.0.0.1）。
func AllowPrivateEgressForTest() func() {
	egressGuard.AllowPrivate = true
	return func() { egressGuard.AllowPrivate = false }
}
