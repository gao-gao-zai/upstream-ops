package monitor

import (
	"os"
	"testing"

	notifyegress "github.com/bejix/upstream-ops/backend/notify"
)

// TestMain 放行内网出站：本包测试依赖 httptest 服务器（绑定 127.0.0.1）
// 作为上游渠道与 webhook 目标。webhook 走 notify 包的出站守卫，
// 生产守卫行为由 backend/egress 包自身的测试覆盖。
func TestMain(m *testing.M) {
	restore := notifyegress.AllowPrivateEgressForTest()
	code := m.Run()
	restore()
	os.Exit(code)
}
