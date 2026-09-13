package captcha

import (
	"github.com/bejix/upstream-ops/backend/egress"
)

// egressGuard 验证码渠道出站的统一守卫。
// 打码平台的 endpoint 可由管理员自定义（captchaInput.Endpoint），
// 属于可控出站地址，必须经过守卫。
// FlareSolverr 默认端点 http://flaresolverr:8191 已在 NewGuard 预置豁免。
var egressGuard = egress.NewGuard()

// EgressGuard 暴露守卫实例（测试用）。
func EgressGuard() *egress.Guard { return egressGuard }

// AllowPrivateEgressForTest 测试辅助：放行内网出站（httptest 绑定 127.0.0.1）。
func AllowPrivateEgressForTest() func() {
	egressGuard.AllowPrivate = true
	return func() { egressGuard.AllowPrivate = false }
}
