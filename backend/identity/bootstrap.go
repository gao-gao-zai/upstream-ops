package identity

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"

	"gorm.io/gorm"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/config"
	"github.com/bejix/upstream-ops/backend/storage"
)

// BuiltinRole 内置角色定义。
type BuiltinRole struct {
	Code        string
	Name        string
	Description string
	Permissions []string
}

// BuiltinRoles 内置角色。Code 一旦发布不可更改（写入数据库，界面按 code 判定）。
//
// 权限矩阵与 docs/多用户与权限设计.md 第 11 节一致：
//   - super_admin：全部权限（运行时由 IsSuperAdmin 短路，此处仍写入全集，
//     供"复制为自定义角色"时有个完整模板）
//   - ops_manager：全部业务权限 + 用户管理 + 审计；无 strategy:execute、
//     settings:manage、roles:manage
//   - ops_operator：读运维面 + channels:operate + health:manage/operate；
//     无凭据、无 manage、无毛利
//   - finance：余额/毛利视角 + margins:operate
//   - viewer：只读观察
var BuiltinRoles = []BuiltinRole{
	{
		Code:        "super_admin",
		Name:        "超级管理员",
		Description: "拥有全部权限，包括用户、角色、设置与策略执行",
		Permissions: authz.AllPermissions(),
	},
	{
		Code: "ops_manager",
		Name: "运维主管",
		Description: "全部业务权限与用户管理；不含策略执行与系统设置修改",
		Permissions: []string{
			authz.PermDashboardRead,
			authz.PermChannelsRead, authz.PermChannelsManage, authz.PermChannelsOperate,
			authz.PermChannelsCredentialsRead, authz.PermChannelsCredentialsWrite,
			authz.PermRatesRead,
			authz.PermDownstreamRead, authz.PermDownstreamManage, authz.PermBindingsManage,
			authz.PermHealthRead, authz.PermHealthManage, authz.PermHealthOperate,
			authz.PermMarginsRead, authz.PermMarginsOperate,
			authz.PermStrategyRead, authz.PermStrategyManage,
			authz.PermNotificationsRead, authz.PermNotificationsManage,
			authz.PermCaptchaRead, authz.PermCaptchaManage,
			authz.PermLogsRead, authz.PermEventsRead, authz.PermEventsSubscribe,
			authz.PermSettingsRead,
			authz.PermExternalClientsRead, authz.PermExternalClientsManage,
			authz.PermUsersRead, authz.PermUsersManage,
			authz.PermAuditRead,
		},
	},
	{
		Code: "ops_operator",
		Name: "运维值班",
		Description: "值班处置：同步、测试登录、兑换充值订阅、健康采集；不能改配置、拿不到凭据",
		Permissions: []string{
			authz.PermDashboardRead,
			authz.PermChannelsRead, authz.PermChannelsOperate,
			authz.PermRatesRead,
			authz.PermDownstreamRead,
			authz.PermHealthRead, authz.PermHealthManage, authz.PermHealthOperate,
			authz.PermStrategyRead,
			authz.PermNotificationsRead,
			authz.PermCaptchaRead,
			authz.PermLogsRead, authz.PermEventsRead, authz.PermEventsSubscribe,
		},
	},
	{
		Code: "finance",
		Name: "财务",
		Description: "余额与毛利视角，可手工触发清算对账；无运维写权限",
		Permissions: []string{
			authz.PermDashboardRead,
			authz.PermChannelsRead,
			authz.PermRatesRead,
			authz.PermDownstreamRead,
			authz.PermMarginsRead, authz.PermMarginsOperate,
		},
	},
	{
		Code: "viewer",
		Name: "只读",
		Description: "只读观察全部监控面；无任何写权限",
		Permissions: []string{
			authz.PermDashboardRead,
			authz.PermChannelsRead,
			authz.PermRatesRead,
			authz.PermDownstreamRead,
			authz.PermMarginsRead,
			authz.PermHealthRead,
			authz.PermStrategyRead,
			authz.PermLogsRead, authz.PermEventsRead, authz.PermEventsSubscribe,
		},
	},
}

func init() {
	if err := validateBuiltinRoles(); err != nil {
		panic("内置角色权限目录不合法: " + err.Error())
	}
}

// validateBuiltinRoles 启动即校验内置角色引用的权限都存在。
func validateBuiltinRoles() error {
	for _, role := range BuiltinRoles {
		for _, perm := range role.Permissions {
			if !authz.IsValidPermission(perm) {
				return fmt.Errorf("角色 %s 引用未知权限 %s", role.Code, perm)
			}
		}
	}
	return nil
}

// EnsureBuiltinRoles 幂等地把内置角色写进数据库。
// 已存在（按 code）则对齐名称/描述/权限集——内置角色升级时随版本更新。
func (s *Service) EnsureBuiltinRoles() error {
	for _, builtin := range BuiltinRoles {
		existing, err := s.roles.FindByCode(builtin.Code)
		if err != nil && err != gorm.ErrRecordNotFound {
			return err
		}
		if existing == nil {
			role := &storage.Role{
				Code:            builtin.Code,
				Name:            builtin.Name,
				Description:     builtin.Description,
				PermissionsJSON: encodeStrings(builtin.Permissions),
				IsBuiltin:       true,
			}
			if err := s.roles.Create(role); err != nil {
				return err
			}
			continue
		}
		existing.Name = builtin.Name
		existing.Description = builtin.Description
		existing.PermissionsJSON = encodeStrings(builtin.Permissions)
		existing.IsBuiltin = true
		if err := s.roles.Save(existing); err != nil {
			return err
		}
	}
	return nil
}

// EnsureBootstrapAdmin 保证系统始终至少有一个可登录的超级管理员。幂等：
// users 表非空时只做健康检查，不改动任何数据。
//
// 优先级：config 的 auth.username/password（旧部署升级的无感迁移路径）；
// 未配置则生成随机口令并打印（仅一次），强制首次登录改密。
// AUTH_ENABLED=false 时同样执行——账号在库里，与开关无关，之后开启鉴权
// 时不会出现"无人能登录"。
func (s *Service) EnsureBootstrapAdmin(cfg config.AuthConfig) error {
	if err := s.EnsureBuiltinRoles(); err != nil {
		return err
	}

	count, err := s.users.Count()
	if err != nil {
		return err
	}
	if count > 0 {
		admins, err := s.users.CountActiveSuperAdmins()
		if err != nil {
			return err
		}
		if admins == 0 && s.log != nil {
			s.log.Error("当前没有任何启用的超级管理员；请执行 --reset-admin 恢复访问")
		}
		return nil
	}

	username := strings.TrimSpace(cfg.Username)
	password := cfg.Password
	mustChange := false
	if username == "" || password == "" {
		username = "admin"
		generated, err := GenerateStrongPassword()
		if err != nil {
			return err
		}
		password = generated
		mustChange = true
		if s.log != nil {
			s.log.Warn("未配置管理员凭据，已生成随机口令（仅本次打印，请立即保存）",
				"username", username, "password", generated)
		}
	}
	if _, err := s.CreateUser(nil, CreateUserInput{
		Username:           username,
		DisplayName:        "引导超级管理员",
		Password:           password,
		IsSuperAdmin:       true,
		MustChangePassword: mustChange,
		AllChannels:        true,
	}, "system", "bootstrap"); err != nil {
		return err
	}
	if s.log != nil {
		s.log.Info("已创建引导超级管理员，建议改用个人账号并停用该账号", "username", username)
	}
	return nil
}

// ResetAdmin CLI 逃生口：重置/创建超级管理员并返回一次性口令。
// 不校验口令策略（管理员自己选的口令不好时让他自己改），但要过长度下限。
func (s *Service) ResetAdmin(username string) (string, error) {
	if err := ValidateUsername(username); err != nil {
		return "", err
	}
	password, err := GenerateStrongPassword()
	if err != nil {
		return "", err
	}
	hash, err := HashPassword(password)
	if err != nil {
		return "", err
	}
	user, err := s.users.FindByUsername(username)
	if err != nil && err != gorm.ErrRecordNotFound {
		return "", err
	}
	if user == nil {
		user = &storage.User{
			Username:             username,
			DisplayName:          "超级管理员",
			PasswordHash:         hash,
			Status:               storage.UserStatusActive,
			IsSuperAdmin:         true,
			AllChannels:          true,
			MustChangePassword:   true,
		}
		if err := s.users.Create(user); err != nil {
			return "", err
		}
		s.Audit(nil, username, "user.created", "user", fmt.Sprint(user.ID), "success", "cli", "--reset-admin", nil)
		return password, nil
	}
	user.PasswordHash = hash
	user.Status = storage.UserStatusActive
	user.IsSuperAdmin = true
	user.AllChannels = true
	user.TokenVersion++
	user.MustChangePassword = true
	if err := s.users.Save(user); err != nil {
		return "", err
	}
	s.invalidate(user.ID)
	s.Audit(&user.ID, user.Username, "password.reset", "user", fmt.Sprint(user.ID), "success", "cli", "--reset-admin", nil)
	return password, nil
}

// GenerateStrongPassword 生成 20 位强口令（base64 字符集去掉易混淆字符由用户自理）。
func GenerateStrongPassword() (string, error) {
	raw := make([]byte, 15)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}
