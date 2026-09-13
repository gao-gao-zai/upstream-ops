package downstream

import (
	"os"
	"testing"
)

// TestMain 放行内网出站：本包测试依赖 httptest 服务器（绑定 127.0.0.1）
// 作为下游端点。生产守卫行为由 backend/egress 包自身的测试覆盖。
func TestMain(m *testing.M) {
	restore := AllowPrivateEgressForTest()
	code := m.Run()
	restore()
	os.Exit(code)
}
