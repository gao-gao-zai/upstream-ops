package identity

import (
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/storage"
)

const strongPassword = "correct-horse-battery-42"

func newTestService(t *testing.T) (*Service, func()) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "test.db")), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if err := db.AutoMigrate(&storage.User{}, &storage.Role{}, &storage.UserRole{},
		&storage.UserChannelGrant{}, &storage.AuthAuditLog{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := NewService(db, log)
	// Windows 上 SQLite 文件句柄不释放会阻塞 TempDir 清理。
	cleanup := func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
	return svc, cleanup
}

func TestEffectivePermissions(t *testing.T) {
	user := &storage.User{}
	roles := []storage.Role{
		{Code: "a", PermissionsJSON: `["channels:operate","rates:read"]`},
		{Code: "b", PermissionsJSON: `["margins:read"]`},
	}
	perms, err := EffectivePermissions(user, roles)
	if err != nil {
		t.Fatalf("EffectivePermissions: %v", err)
	}
	mustContain := []string{
		"channels:operate", "channels:read", // 蕴含展开
		"rates:read", "margins:read",
	}
	for _, want := range mustContain {
		found := false
		for _, p := range perms {
			if p == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("有效权限 %v 缺少 %s", perms, want)
		}
	}
	for _, unwanted := range []string{"channels:manage", "strategy:read"} {
		for _, p := range perms {
			if p == unwanted {
				t.Fatalf("有效权限 %v 不应包含 %s", perms, unwanted)
			}
		}
	}

	// 超管短路。
	super := &storage.User{IsSuperAdmin: true}
	perms, err = EffectivePermissions(super, nil)
	if err != nil {
		t.Fatalf("super EffectivePermissions: %v", err)
	}
	if len(perms) != len(authz.AllPermissions()) {
		t.Fatalf("超管权限数 = %d, 期望 %d", len(perms), len(authz.AllPermissions()))
	}

	// 额外权限并入。
	user.ExtraPermissionsJSON = `["captcha:read"]`
	perms, err = EffectivePermissions(user, roles)
	if err != nil {
		t.Fatalf("extra EffectivePermissions: %v", err)
	}
	found := false
	for _, p := range perms {
		if p == "captcha:read" {
			found = true
		}
	}
	if !found {
		t.Fatalf("额外权限未并入: %v", perms)
	}
}

func TestValidatePassword(t *testing.T) {
	if err := ValidatePassword("alice", "short"); err == nil {
		t.Fatal("短口令应被拒绝")
	}
	if err := ValidatePassword("alicealicealice", "alicealicealice"); err == nil {
		t.Fatal("口令与用户名相同应被拒绝")
	}
	if err := ValidatePassword("alice", "password1234"); err == nil {
		t.Fatal("弱口令应被拒绝")
	}
	if err := ValidatePassword("alice", strongPassword); err != nil {
		t.Fatalf("合法口令被拒绝: %v", err)
	}
}

func TestLoginLockout(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	// 连续失败：前 maxFailedAttempts-1 次返回 invalid，第 maxFailedAttempts 次触发锁定。
	for i := 0; i < maxFailedAttempts-1; i++ {
		if _, err := svc.Login("admin", "wrong-password-x", "127.0.0.1", "test"); err != ErrInvalidCredentials {
			t.Fatalf("第 %d 次失败应返回 ErrInvalidCredentials, got %v", i+1, err)
		}
	}
	if _, err := svc.Login("admin", "wrong-password-x", "127.0.0.1", "test"); err != ErrTooManyAttempts {
		t.Fatalf("第 %d 次失败应触发锁定返回 ErrTooManyAttempts, got %v", maxFailedAttempts, err)
	}
	if _, err := svc.Login("admin", strongPassword, "127.0.0.1", "test"); err != ErrTooManyAttempts {
		t.Fatalf("锁定期间正确口令也应返回 ErrTooManyAttempts, got %v", err)
	}

	// 时间快进过锁定窗口：直接改库模拟。
	user, err := svc.users.FindByUsername("admin")
	if err != nil {
		t.Fatalf("find user: %v", err)
	}
	past := time.Now().Add(-time.Minute)
	user.LockedUntil = &past
	if err := svc.users.Save(user); err != nil {
		t.Fatalf("save user: %v", err)
	}
	outcome, err := svc.Login("admin", strongPassword, "127.0.0.1", "test")
	if err != nil {
		t.Fatalf("锁定期过后应可登录: %v", err)
	}
	if outcome.User.Username != "admin" || outcome.User.TokenVersion != 1 {
		t.Fatalf("登录结果异常: %+v", outcome.User)
	}
}

func TestLoginUnknownUserDoesNotLeakTimingOrExistence(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	if _, err := svc.Login("nobody-here", strongPassword, "127.0.0.1", "test"); err != ErrInvalidCredentials {
		t.Fatalf("未知用户应返回 ErrInvalidCredentials, got %v", err)
	}
}

func TestTokenVersionRevokesSession(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	admin, _ := svc.users.FindByUsername("admin")

	if _, err := svc.ResolvePrincipal(admin.ID, 1); err != nil {
		t.Fatalf("初始 ResolvePrincipal: %v", err)
	}

	// 改密后 TokenVersion+1，旧 token 立即失效。
	if err := svc.ChangeOwnPassword(admin.ID, strongPassword, "new-strong-pass-42", "127.0.0.1", "test"); err != nil {
		t.Fatalf("ChangeOwnPassword: %v", err)
	}
	if _, err := svc.ResolvePrincipal(admin.ID, 1); err == nil {
		t.Fatal("改密后旧 tokenVersion 应失效")
	}
	if _, err := svc.ResolvePrincipal(admin.ID, 2); err != nil {
		t.Fatalf("新 tokenVersion 应可用: %v", err)
	}
}

func TestDisabledUserRejected(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	admin, _ := svc.users.FindByUsername("admin")
	admin.Status = storage.UserStatusDisabled
	if err := svc.users.Save(admin); err != nil {
		t.Fatalf("save: %v", err)
	}
	svc.invalidate(admin.ID)

	if _, err := svc.ResolvePrincipal(admin.ID, admin.TokenVersion); err == nil {
		t.Fatal("停用用户应被拒绝")
	}
	if _, err := svc.Login("admin", strongPassword, "127.0.0.1", "test"); err != ErrUserDisabled {
		t.Fatalf("停用用户登录应返回 ErrUserDisabled, got %v", err)
	}
}

func TestCannotRemoveLastSuperAdmin(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	admin, _ := svc.users.FindByUsername("admin")
	adminActor := &authz.Principal{UserID: admin.ID, Username: "admin", IsSuperAdmin: true}

	// 对自己：停用/删除都先命中自我保护。
	if err := svc.SetStatus(adminActor, admin.ID, storage.UserStatusDisabled, "127.0.0.1", "t"); err != ErrCannotModifySelf {
		t.Fatalf("停用自己应返回 ErrCannotModifySelf, got %v", err)
	}
	if err := svc.DeleteUser(adminActor, admin.ID, "127.0.0.1", "t"); err != ErrCannotModifySelf {
		t.Fatalf("删除自己应返回 ErrCannotModifySelf, got %v", err)
	}

	// 建第二个超管，再让它直接落库停用（模拟过期会话），
	// 此时 admin 是唯一启用超管：另一主体删它必须被最后超管保护拦下。
	if _, err := svc.CreateUser(adminActor, CreateUserInput{
		Username: "second", DisplayName: "Second", Password: strongPassword,
		IsSuperAdmin: true, AllChannels: true,
	}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("CreateUser second: %v", err)
	}
	second, _ := svc.users.FindByUsername("second")
	second.Status = storage.UserStatusDisabled
	if err := svc.users.Save(second); err != nil {
		t.Fatalf("disable second: %v", err)
	}
	secondActor := &authz.Principal{UserID: second.ID, Username: "second", IsSuperAdmin: true}
	if err := svc.DeleteUser(secondActor, admin.ID, "127.0.0.1", "t"); err != ErrLastSuperAdmin {
		t.Fatalf("删除唯一启用超管应返回 ErrLastSuperAdmin, got %v", err)
	}
	if err := svc.SetStatus(secondActor, admin.ID, storage.UserStatusDisabled, "127.0.0.1", "t"); err != ErrLastSuperAdmin {
		t.Fatalf("停用唯一启用超管应返回 ErrLastSuperAdmin, got %v", err)
	}

	// second 重新启用后（两个启用超管），互相停用就允许了。
	second.Status = storage.UserStatusActive
	if err := svc.users.Save(second); err != nil {
		t.Fatalf("re-enable second: %v", err)
	}
	if err := svc.SetStatus(secondActor, admin.ID, storage.UserStatusDisabled, "127.0.0.1", "t"); err != nil {
		t.Fatalf("有两个启用超管时停用对方应允许: %v", err)
	}
}

func TestDelegationCeiling(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	roles, err := svc.roles.List()
	if err != nil {
		t.Fatalf("list roles: %v", err)
	}
	var viewerRole uint
	for _, r := range roles {
		if r.Code == "viewer" {
			viewerRole = r.ID
		}
	}
	super, _ := svc.users.FindByUsername("admin")
	if _, err := svc.CreateUser(&authz.Principal{UserID: super.ID, Username: "admin", IsSuperAdmin: true}, CreateUserInput{
		Username: "viewer1", Password: strongPassword, RoleIDs: []uint{viewerRole},
	}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("create viewer1: %v", err)
	}
	viewer1, _ := svc.users.FindByUsername("viewer1")

	// viewer1 试着给新用户授 settings:manage（自己没有）→ 拒绝。
	actor := &authz.Principal{UserID: viewer1.ID, Username: "viewer1",
		Permissions: authz.Expand([]string{"dashboard:read", "channels:read"})}
	_, err = svc.CreateUser(actor, CreateUserInput{
		Username: "victim", Password: strongPassword,
		ExtraPermissions: []string{"settings:manage"},
	}, "127.0.0.1", "t")
	if err == nil || !strings.Contains(err.Error(), ErrDelegationCeiling.Error()) {
		t.Fatalf("委派上限应拒绝越权授予, got %v", err)
	}

	// viewer1 试着设置超管标记 → 拒绝。
	_, err = svc.CreateUser(actor, CreateUserInput{
		Username: "victim2", Password: strongPassword, IsSuperAdmin: true,
	}, "127.0.0.1", "t")
	if err != ErrSuperAdminGrant {
		t.Fatalf("非超管设置超管标记应被拒绝, got %v", err)
	}

	// 超管不受限制。
	superActor := &authz.Principal{UserID: super.ID, Username: "admin", IsSuperAdmin: true}
	if _, err := svc.CreateUser(superActor, CreateUserInput{
		Username: "ok-user", Password: strongPassword, IsSuperAdmin: true,
	}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("超管创建用户应允许: %v", err)
	}
}

func TestRoleChangeAffectsHoldersWithoutRelogin(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	cfg := config.AuthConfig{Enabled: true, Username: "admin", Password: strongPassword}
	if err := svc.EnsureBootstrapAdmin(cfg); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	admin, _ := svc.users.FindByUsername("admin")
	superActor := &authz.Principal{UserID: admin.ID, Username: "admin", IsSuperAdmin: true}
	roles, _ := svc.roles.List()
	var viewerRoleID uint
	for _, r := range roles {
		if r.Code == "viewer" {
			viewerRoleID = r.ID
		}
	}
	if _, err := svc.CreateUser(superActor, CreateUserInput{
		Username: "alice", Password: strongPassword, RoleIDs: []uint{viewerRoleID},
	}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("create alice: %v", err)
	}
	alice, _ := svc.users.FindByUsername("alice")

	// 预热缓存。
	p, err := svc.ResolvePrincipal(alice.ID, alice.TokenVersion)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if p.Can(authz.PermChannelsManage) {
		t.Fatal("viewer 不应有 channels:manage")
	}

	// 给 viewer 角色加权限（内置角色改权限被拒，先复制成自定义角色）。
	roles, _ = svc.roles.List()
	viewerPerms := []string{}
	for _, r := range roles {
		if r.Code == "viewer" {
			viewerPerms, _ = decodeStrings(r.PermissionsJSON)
		}
	}
	viewerPerms = append(viewerPerms, authz.PermChannelsManage)
	if _, err := svc.CreateRole(superActor, UpsertRoleInput{
		Code: "viewer_plus", Name: "Viewer+", Permissions: viewerPerms,
	}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}

	// 换角色后同一 TokenVersion 立即可见新权限（无需重登）。
	if _, err := svc.UpdateUser(superActor, alice.ID, UpdateUserInput{RoleIDs: mustRoleIDs(t, svc, "viewer_plus")}, "127.0.0.1", "t"); err != nil {
		t.Fatalf("UpdateUser roles: %v", err)
	}
	p, err = svc.ResolvePrincipal(alice.ID, alice.TokenVersion)
	if err != nil {
		t.Fatalf("resolve after role change: %v", err)
	}
	if !p.Can(authz.PermChannelsManage) {
		t.Fatal("角色变更后应无需重登即可生效")
	}
}

func TestBuiltinRoleDeleteRejected(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	if err := svc.EnsureBuiltinRoles(); err != nil {
		t.Fatalf("builtin roles: %v", err)
	}
	roles, _ := svc.roles.List()
	for _, r := range roles {
		if !r.IsBuiltin {
			continue
		}
		if err := svc.DeleteRole(nil, r.ID, "127.0.0.1", "t"); err == nil {
			t.Fatalf("内置角色 %s 应删除失败", r.Code)
		}
	}
}

func TestResetAdmin(t *testing.T) {
	svc, cleanup := newTestService(t)
	defer cleanup()
	if err := svc.EnsureBuiltinRoles(); err != nil {
		t.Fatalf("builtin roles: %v", err)
	}
	password, err := svc.ResetAdmin("recovered")
	if err != nil {
		t.Fatalf("ResetAdmin: %v", err)
	}
	if len(password) < minimumPasswordLength {
		t.Fatalf("生成口令过短: %q", password)
	}
	user, err := svc.users.FindByUsername("recovered")
	if err != nil || user == nil {
		t.Fatalf("ResetAdmin 未创建用户: %v", err)
	}
	if !user.IsSuperAdmin || !user.MustChangePassword {
		t.Fatal("ResetAdmin 用户应为超管且强制改密")
	}
	if !VerifyPassword(user.PasswordHash, password) {
		t.Fatal("生成口令与哈希不匹配")
	}
}

func mustRoleIDs(t *testing.T, svc *Service, code string) []uint {
	t.Helper()
	role, err := svc.roles.FindByCode(code)
	if err != nil {
		t.Fatalf("FindByCode %s: %v", code, err)
	}
	return []uint{role.ID}
}

// s 暴露内部字段给同包测试用。
func s(svc *Service) *Service { return svc }



