package captcha

import (
	"os"
	"testing"
)

// TestMain 放行内网出站：本包测试依赖 httptest 服务器（绑定 127.0.0.1）
// 作为打码/FlareSolverr 端点。生产守卫行为（AllowPrivate=false 下的拦截、
// 重定向、代理场景）由 backend/egress 包自身的测试覆盖。
func TestMain(m *testing.M) {
	restore := AllowPrivateEgressForTest()
	code := m.Run()
	restore()
	os.Exit(code)
}
