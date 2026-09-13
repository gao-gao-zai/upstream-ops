package api

import (
	"os"
	"testing"

	notifyegress "github.com/bejix/upstream-ops/backend/notify"
)

// TestMain 放行内网出站：本包测试大量依赖 httptest 服务器（绑定 127.0.0.1）
// 作为上游渠道、webhook 等出站目标。生产守卫行为（AllowPrivate=false 下的
// 拦截、重定向、代理场景）由 backend/egress 包自身的测试覆盖。
func TestMain(m *testing.M) {
	restoreVersion := AllowPrivateEgressForTest()
	restoreNotify := notifyegress.AllowPrivateEgressForTest()
	code := m.Run()
	restoreVersion()
	restoreNotify()
	os.Exit(code)
}
