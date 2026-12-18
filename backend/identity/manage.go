package identity

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/storage"
)

// ---------- 用户管理 ----------

// CreateUserInput 创建用户的输入。
type CreateUserInput struct {
	Username           string
	DisplayName        string
	Email              string
	Password           string
	RoleIDs            []uint
	ExtraPermissions   []string
	IsSuperAdmin       bool
	MustChangePassword bool
	AllChannels        bool
}

// UpdateUserInput 更新用户的可编辑字段（指针字段 nil 表示不变）。
type UpdateUserInput struct {
	DisplayName      *string
	Email            *string
	RoleIDs          []uint
	ExtraPermissions []string
	AllChannels      *bool
}

var (
	ErrUsernameTaken     = errors.New("用户名已存在")
	ErrUsernameInvalid   = errors.New("用户名不合法")
	ErrRoleNotFound      = errors.New("角色不存在")
	ErrPermissionUnknown = errors.New("权限不存在")
	ErrDelegationCeiling = errors.New("不能授予自己未拥有的权限")
	ErrCannotModifySelf  = errors.New("不能对自己执行该操作")
	ErrLastSuperAdmin    = errors.New("不能停用或删除最后一个启用的超级管理员")
	ErrSuperAdminGrant   = errors.New("只有超级管理员可以设置超级管理员标记")
	ErrRoleInUse         = errors.New("角色正在被用户使用")
	ErrRoleCodeTaken     = errors.New("角色代码已存在")
	ErrUserHasRoles      = errors.New("用户不持有任何角色")
)

// ListUsers 列出用户（附带角色）。
func (s *Service) ListUsers(actor *authz.Principal) ([]UserView, error) {
	users, err := s.users.List("", "")
	if err != nil {
		return nil, err
	}
	out := make([]UserView, 0, len(users))
	for i := range users {
		view, err := s.userView(&users[i])
		if err != nil {
			return nil, err
		}
		out = append(out, *view)
	}
	return out, nil
}

// UserView 是对外暴露的用户视图（绝不含口令哈希）。
type UserView struct {
	ID                 uint       `json:"id"`
	Username           string     `json:"username"`
	DisplayName        string     `json:"display_name"`
	Email              string     `json:"email,omitempty"`
	Status             string     `json:"status"`
	IsSuperAdmin       bool       `json:"is_super_admin"`
	AllChannels        bool       `json:"all_channels"`
	MustChangePassword bool       `json:"must_change_password"`
	ExtraPermissions   []string   `json:"extra_permissions"`
	Roles              []RoleView `json:"roles"`
	PermissionsVersion uint       `json:"permissions_version"`
	LastLoginAt        *time.Time `json:"last_login_at,omitempty"`
	LastLoginIP        string     `json:"last_login_ip,omitempty"`
	LockedUntil        *time.Time `json:"locked_until,omitempty"`
	CreatedByID        *uint      `json:"created_by_id,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}

// RoleView 是对外暴露的角色视图。
type RoleView struct {
	ID          uint   `json:"id"`
	Code        string `json:"code"`
	Name        string `json:"name"`
	Description string `json:"description"`
	IsBuiltin   bool   `json:"is_builtin"`
}

func (s *Service) userView(user *storage.User) (*UserView, error) {
	roles, err := s.userRoles.RolesOf(user.ID)
	if err != nil {
		return nil, err
	}
	extra, err := decodeStrings(user.ExtraPermissionsJSON)
	if err != nil {
		return nil, err
	}
	view := &UserView{
		ID:                 user.ID,
		Username:           user.Username,
		DisplayName:        user.DisplayName,
		Email:              user.Email,
		Status:             string(user.Status),
		IsSuperAdmin:       user.IsSuperAdmin,
		AllChannels:        user.AllChannels,
		MustChangePassword: user.MustChangePassword,
		ExtraPermissions:   extra,
		Roles:              make([]RoleView, 0, len(roles)),
		PermissionsVersion: user.PermissionsVersion,
		LastLoginAt:        user.LastLoginAt,
		LastLoginIP:        user.LastLoginIP,
		LockedUntil:        user.LockedUntil,
		CreatedByID:        user.CreatedByID,
		CreatedAt:          user.CreatedAt,
		UpdatedAt:          user.UpdatedAt,
	}
	for _, role := range roles {
		view.Roles = append(view.Roles, RoleView{
			ID: role.ID, Code: role.Code, Name: role.Name,
			Description: role.Description, IsBuiltin: role.IsBuiltin,
		})
	}
	return view, nil
}

// GetUser 取单个用户视图。
func (s *Service) GetUser(id uint) (*UserView, error) {
	user, err := s.users.Find(id)
	if err != nil {
		return nil, err
	}
	return s.userView(user)
}

// CreateUser 创建用户。校验顺序：用户名 → 口令 → 角色 → 委派上限 → 唯一性。
func (s *Service) CreateUser(actor *authz.Principal, input CreateUserInput, ip, userAgent string) (*UserView, error) {
	username := strings.TrimSpace(input.Username)
	if err := ValidateUsername(username); err != nil {
		return nil, err
	}
	if err := ValidatePassword(username, input.Password); err != nil {
		return nil, err
	}
	roles, err := s.roles.FindByIDs(input.RoleIDs)
	if err != nil {
		return nil, err
	}
	if len(roles) != len(input.RoleIDs) {
		return nil, ErrRoleNotFound
	}
	if err := s.validateGrant(actor, input.ExtraPermissions, input.IsSuperAdmin); err != nil {
		return nil, err
	}

	existing, err := s.users.FindByUsername(username)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, ErrUsernameTaken
	}

	hash, err := HashPassword(input.Password)
	if err != nil {
		return nil, err
	}
	user := &storage.User{
		Username:             username,
		DisplayName:          strings.TrimSpace(input.DisplayName),
		Email:                strings.TrimSpace(input.Email),
		PasswordHash:         hash,
		Status:               storage.UserStatusActive,
		IsSuperAdmin:         input.IsSuperAdmin,
		ExtraPermissionsJSON: encodeStrings(input.ExtraPermissions),
		AllChannels:          input.AllChannels,
		MustChangePassword:   input.MustChangePassword,
		CreatedByID:          actorID(actor),
	}
	if err := s.users.Create(user); err != nil {
		return nil, err
	}
	if len(input.RoleIDs) > 0 {
		if err := s.userRoles.Replace(user.ID, input.RoleIDs, actorID(actor)); err != nil {
			return nil, err
		}
	}
	s.AuditPrincipal(actor, "user.created", "user", fmt.Sprint(user.ID), "success", ip, userAgent, map[string]any{
		"username": username, "roles": input.RoleIDs, "is_super_admin": input.IsSuperAdmin,
	})
	return s.userView(user)
}

// UpdateUser 更新用户资料 / 角色 / 额外权限。角色或权限变更会 bump
// PermissionsVersion 并失效缓存（在线用户立即生效，无需重登）。
func (s *Service) UpdateUser(actor *authz.Principal, id uint, input UpdateUserInput, ip, userAgent string) (*UserView, error) {
	if actor != nil && actor.UserID == id {
		// 自己改自己走自助通道（改密、改显示名），管理通道拒绝以免绕过委派上限。
		return nil, ErrCannotModifySelf
	}
	user, err := s.users.Find(id)
	if err != nil {
		return nil, err
	}

	changed := false
	if input.DisplayName != nil {
		user.DisplayName = strings.TrimSpace(*input.DisplayName)
		changed = true
	}
	if input.Email != nil {
		user.Email = strings.TrimSpace(*input.Email)
		changed = true
	}
	if input.AllChannels != nil {
		user.AllChannels = *input.AllChannels
		changed = true
	}

	permChanged := false
	if input.RoleIDs != nil {
		roles, err := s.roles.FindByIDs(input.RoleIDs)
		if err != nil {
			return nil, err
		}
		if len(roles) != len(input.RoleIDs) {
			return nil, ErrRoleNotFound
		}
		if err := s.userRoles.Replace(id, input.RoleIDs, actorID(actor)); err != nil {
			return nil, err
		}
		permChanged = true
	}
	if input.ExtraPermissions != nil {
		if err := s.validateGrant(actor, input.ExtraPermissions, false); err != nil {
			return nil, err
		}
		user.ExtraPermissionsJSON = encodeStrings(input.ExtraPermissions)
		permChanged = true
	}

	if permChanged {
		user.PermissionsVersion++
		changed = true
	}
	if changed {
		if err := s.users.Save(user); err != nil {
			return nil, err
		}
	}
	if permChanged {
		s.invalidate(id)
	}

	s.AuditPrincipal(actor, "user.updated", "user", fmt.Sprint(id), "success", ip, userAgent, map[string]any{
		"roles": input.RoleIDs, "extra_permissions": input.ExtraPermissions,
	})
	return s.userView(user)
}

// DeleteUser 删除用户。保护：不能删自己；不能删最后一个启用超管。
func (s *Service) DeleteUser(actor *authz.Principal, id uint, ip, userAgent string) error {
	if actor != nil && actor.UserID == id {
		return ErrCannotModifySelf
	}
	user, err := s.users.Find(id)
	if err != nil {
		return err
	}
	if user.IsSuperAdmin && user.Status == storage.UserStatusActive {
		if err := s.ensureNotLastSuperAdmin(s.users, id); err != nil {
			return err
		}
	}
	if err := s.users.Delete(id); err != nil {
		return err
	}
	s.AuditPrincipal(actor, "user.deleted", "user", fmt.Sprint(id), "success", ip, userAgent, map[string]any{"username": user.Username})
	s.invalidate(id)
	return nil
}

// SetStatus 启用/停用。停用超管前做最后超管保护。
func (s *Service) SetStatus(actor *authz.Principal, id uint, status storage.UserStatus, ip, userAgent string) error {
	if actor != nil && actor.UserID == id {
		return ErrCannotModifySelf
	}
	user, err := s.users.Find(id)
	if err != nil {
		return err
	}
	if user.IsSuperAdmin && status == storage.UserStatusDisabled {
		if err := s.ensureNotLastSuperAdmin(s.users, id); err != nil {
			return err
		}
	}
	user.Status = status
	if status == storage.UserStatusDisabled {
		// 停用即强制下线。
		user.TokenVersion++
	}
	if err := s.users.Save(user); err != nil {
		return err
	}
	action := "user.disabled"
	if status == storage.UserStatusActive {
		action = "user.enabled"
	}
	s.AuditPrincipal(actor, action, "user", fmt.Sprint(id), "success", ip, userAgent, nil)
	s.invalidate(id)
	return nil
}

// ResetPassword 管理员重置口令。返回一次性新口令（服务端生成，不接收明文）。
func (s *Service) ResetPassword(actor *authz.Principal, id uint, ip, userAgent string) (string, error) {
	user, err := s.users.Find(id)
	if err != nil {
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
	user.PasswordHash = hash
	user.TokenVersion++
	user.MustChangePassword = true
	if err := s.users.Save(user); err != nil {
		return "", err
	}
	s.AuditPrincipal(actor, "password.reset", "user", fmt.Sprint(id), "success", ip, userAgent, map[string]any{"username": user.Username})
	s.invalidate(id)
	return password, nil
}

func (s *Service) ensureNotLastSuperAdmin(users *storage.Users, excluding uint) error {
	// 精确判断：除 excluding 外还有没有其他启用的超管。
	list, err := users.List("", "")
	if err != nil {
		return err
	}
	for _, u := range list {
		if u.ID != excluding && u.IsSuperAdmin && u.Status == storage.UserStatusActive {
			return nil
		}
	}
	return ErrLastSuperAdmin
}

// validateGrant 委派上限：非超管不能授予自己没有的权限，不能设置超管标记。
//
// actor == nil 表示系统操作（引导超级管理员、CLI 逃生口），不受委派上限约束。
// HTTP 路径上的调用方必须传入认证后的 Principal（鉴权关闭时是匿名超管）。
func (s *Service) validateGrant(actor *authz.Principal, perms []string, targetIsSuper bool) error {
	if actor == nil {
		return nil
	}
	if targetIsSuper && !actor.IsSuperAdmin {
		return ErrSuperAdminGrant
	}
	if actor.IsSuperAdmin {
		return nil
	}
	for _, p := range perms {
		if !actor.Can(p) {
			return fmt.Errorf("%w: %s", ErrDelegationCeiling, p)
		}
	}
	return nil
}

// ---------- 角色管理 ----------

// RoleDetail 是角色详情（含权限列表）。
type RoleDetail struct {
	ID          uint      `json:"id"`
	Code        string    `json:"code"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Permissions []string  `json:"permissions"`
	IsBuiltin   bool      `json:"is_builtin"`
	UserCount   int64     `json:"user_count"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// ListRoles 列出角色。
func (s *Service) ListRoles() ([]RoleDetail, error) {
	roles, err := s.roles.List()
	if err != nil {
		return nil, err
	}
	out := make([]RoleDetail, 0, len(roles))
	for _, role := range roles {
		perms, err := decodeStrings(role.PermissionsJSON)
		if err != nil {
			return nil, fmt.Errorf("角色 %s 权限解析失败: %w", role.Code, err)
		}
		count, err := s.roles.CountUsersByRole(role.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, RoleDetail{
			ID: role.ID, Code: role.Code, Name: role.Name, Description: role.Description,
			Permissions: perms, IsBuiltin: role.IsBuiltin, UserCount: count,
			CreatedAt: role.CreatedAt, UpdatedAt: role.UpdatedAt,
		})
	}
	return out, nil
}

// GetRole 取角色详情。
func (s *Service) GetRole(id uint) (*RoleDetail, error) {
	role, err := s.roles.Find(id)
	if err != nil {
		return nil, err
	}
	perms, err := decodeStrings(role.PermissionsJSON)
	if err != nil {
		return nil, err
	}
	count, err := s.roles.CountUsersByRole(role.ID)
	if err != nil {
		return nil, err
	}
	return &RoleDetail{
		ID: role.ID, Code: role.Code, Name: role.Name, Description: role.Description,
		Permissions: perms, IsBuiltin: role.IsBuiltin, UserCount: count,
		CreatedAt: role.CreatedAt, UpdatedAt: role.UpdatedAt,
	}, nil
}

// UpsertRoleInput 创建/更新角色。
type UpsertRoleInput struct {
	Code        string
	Name        string
	Description string
	Permissions []string
}

// CreateRole 创建自定义角色。非超管受委派上限约束。
func (s *Service) CreateRole(actor *authz.Principal, input UpsertRoleInput, ip, userAgent string) (*RoleDetail, error) {
	code := strings.TrimSpace(input.Code)
	if code == "" || len(code) > 64 {
		return nil, errors.New("角色代码必填，长度 1-64")
	}
	if err := s.validateGrant(actor, input.Permissions, false); err != nil {
		return nil, err
	}
	if _, err := s.roles.FindByCode(code); err == nil {
		return nil, ErrRoleCodeTaken
	}
	role := &storage.Role{
		Code:            code,
		Name:            strings.TrimSpace(input.Name),
		Description:     strings.TrimSpace(input.Description),
		PermissionsJSON: encodeStrings(input.Permissions),
		IsBuiltin:       false,
	}
	if err := s.roles.Create(role); err != nil {
		return nil, err
	}
	s.AuditPrincipal(actor, "role.created", "role", fmt.Sprint(role.ID), "success", ip, userAgent, map[string]any{"code": code})
	return s.GetRole(role.ID)
}

// UpdateRole 更新角色。内置角色只允许改名称/描述，权限集锁定。
// 权限变更后失效所有持有者的缓存。
func (s *Service) UpdateRole(actor *authz.Principal, id uint, input UpsertRoleInput, ip, userAgent string) (*RoleDetail, error) {
	role, err := s.roles.Find(id)
	if err != nil {
		return nil, err
	}
	if role.IsBuiltin {
		// 内置角色：只允许改展示文案，权限与代码锁定。
		role.Name = strings.TrimSpace(input.Name)
		role.Description = strings.TrimSpace(input.Description)
		if len(input.Permissions) > 0 {
			return nil, errors.New("内置角色权限不可修改；请复制为自定义角色")
		}
		if err := s.roles.Save(role); err != nil {
			return nil, err
		}
		s.AuditPrincipal(actor, "role.updated", "role", fmt.Sprint(id), "success", ip, userAgent, nil)
		return s.GetRole(id)
	}

	if err := s.validateGrant(actor, input.Permissions, false); err != nil {
		return nil, err
	}
	perms := input.Permissions
	if perms == nil {
		perms, _ = decodeStrings(role.PermissionsJSON)
	}
	role.Name = strings.TrimSpace(input.Name)
	role.Description = strings.TrimSpace(input.Description)
	role.PermissionsJSON = encodeStrings(perms)
	if err := s.roles.Save(role); err != nil {
		return nil, err
	}
	// 角色权限变了：所有持有者缓存失效 + 这些用户的 PermissionsVersion bump。
	if err := s.bumpPermVersionOfRoleHolders(id); err != nil {
		return nil, err
	}
	s.invalidateRoleHolders(id)
	s.AuditPrincipal(actor, "role.updated", "role", fmt.Sprint(id), "success", ip, userAgent, map[string]any{"permissions": perms})
	return s.GetRole(id)
}

// DeleteRole 删除自定义角色（内置拒绝；被引用拒绝）。
func (s *Service) DeleteRole(actor *authz.Principal, id uint, ip, userAgent string) error {
	count, err := s.roles.CountUsersByRole(id)
	if err != nil {
		return err
	}
	if count > 0 {
		return fmt.Errorf("%w（%d 个用户）", ErrRoleInUse, count)
	}
	if err := s.roles.Delete(id); err != nil {
		return err
	}
	s.AuditPrincipal(actor, "role.deleted", "role", fmt.Sprint(id), "success", ip, userAgent, nil)
	return nil
}

// bumpPermVersionOfRoleHolders 角色权限变更后，所有持有者的 PermissionsVersion+1，
// 让前端能通过 /auth/me 感知到权限变化。
func (s *Service) bumpPermVersionOfRoleHolders(roleID uint) error {
	ids, err := s.userRoles.UsersOfRole(roleID)
	if err != nil {
		return err
	}
	for _, id := range ids {
		user, err := s.users.Find(id)
		if err != nil {
			continue
		}
		user.PermissionsVersion++
		if err := s.users.Save(user); err != nil {
			return err
		}
	}
	return nil
}

// ---------- 审计查询 ----------

// ListAuditLogs 分页查询审计日志（api 层做权限判定）。
func (s *Service) ListAuditLogs(filter storage.AuditFilter) ([]storage.AuthAuditLog, int64, error) {
	return s.audits.ListPage(filter)
}

// ---------- 工具 ----------

func actorID(p *authz.Principal) *uint {
	if p == nil || p.NativeProvider != "" {
		return nil
	}
	id := p.UserID
	return &id
}

func actorUserID(p *authz.Principal) *uint { return actorID(p) }

func actorUsername(p *authz.Principal) string {
	if p == nil {
		return "system"
	}
	return p.Username
}

func encodeStrings(values []string) string {
	if len(values) == 0 {
		return "[]"
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	// json.Marshal 错误在 string 输入下不可能发生，忽略。
	raw, _ := json.Marshal(out)
	return string(raw)
}

// 确保编译期接口满足（未来引入 gorm 以外后端时显式化）。
var _ = gorm.ErrRecordNotFound
