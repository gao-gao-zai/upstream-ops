package notify

import (
	"github.com/bejix/upstream-ops/backend/egress"
)

// egressGuard 通知渠道出站的统一守卫。
// 各 provider 的 resty client 构造时经 ApplyToResty 接入；
// Dispatcher.SetProxy 前经 ExemptProxyHost 豁免代理主机。
var egressGuard = egress.NewGuard()

// EgressGuard 暴露守卫实例（测试用）。
func EgressGuard() *egress.Guard { return egressGuard }

// AllowPrivateEgressForTest 测试辅助：放行内网出站（httptest 绑定 127.0.0.1）。
func AllowPrivateEgressForTest() func() {
	egressGuard.AllowPrivate = true
	return func() { egressGuard.AllowPrivate = false }
}
