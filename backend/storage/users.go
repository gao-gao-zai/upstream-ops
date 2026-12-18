package storage

import (
	"errors"
	"strings"
	"time"

	"gorm.io/gorm"
)

// UserStatus 用户状态。
type UserStatus string

const (
	UserStatusActive   UserStatus = "active"
	UserStatusDisabled UserStatus = "disabled"
)

// ParseUserStatus 解析状态字符串，非法值回退 active。
func ParseUserStatus(value string) UserStatus {
	switch UserStatus(strings.TrimSpace(value)) {
	case UserStatusDisabled:
		return UserStatusDisabled
	default:
		return UserStatusActive
	}
}

// User 后台用户。
//
//   - PasswordHash 只存 bcrypt 摘要（$2a$12$...），任何接口不得返回。
//   - TokenVersion 每次改密 / 停用 / 强制下线 +1，使已签发 token 立即失效。
//   - PermissionsVersion 每次角色或权限变更 +1，前端据此感知权限视图刷新。
//   - AllChannels=true 时忽略 user_channel_grants 白名单（P1 数据范围）。
type User struct {
	ID           uint       `gorm:"primaryKey" json:"id"`
	Username     string     `gorm:"size:64;not null;uniqueIndex" json:"username"`
	DisplayName  string     `gorm:"size:128;not null;default:''" json:"display_name"`
	Email        string     `gorm:"size:256;not null;default:''" json:"email,omitempty"`
	PasswordHash string     `gorm:"size:128;not null" json:"-"`
	Status       UserStatus `gorm:"size:16;not null;default:'active';index" json:"status"`
	IsSuperAdmin bool       `gorm:"not null;default:false;index" json:"is_super_admin"`

	TokenVersion       uint `gorm:"not null;default:1" json:"-"`
	PermissionsVersion uint `gorm:"not null;default:1" json:"permissions_version"`

	ExtraPermissionsJSON string `gorm:"type:text;not null" json:"-"`

	AllChannels bool `gorm:"not null;default:false" json:"all_channels"`

	MustChangePassword bool       `gorm:"not null;default:false" json:"must_change_password"`
	LastLoginAt        *time.Time `json:"last_login_at,omitempty"`
	LastLoginIP        string     `gorm:"size:64;not null;default:''" json:"last_login_ip,omitempty"`

	FailedAttempts int        `gorm:"not null;default:0" json:"-"`
	LockedUntil    *time.Time `gorm:"index" json:"-"`

	CreatedByID *uint     `gorm:"index" json:"created_by_id,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func (User) TableName() string { return "users" }

// Role 角色 = 命名的权限集合。内置角色 IsBuiltin=true，不可删除、不可改权限；
// 需要微调时复制为自定义角色再改。
type Role struct {
	ID              uint   `gorm:"primaryKey" json:"id"`
	Code            string `gorm:"size:64;not null;uniqueIndex" json:"code"`
	Name            string `gorm:"size:128;not null" json:"name"`
	Description     string `gorm:"size:512;not null;default:''" json:"description"`
	PermissionsJSON string `gorm:"type:text;not null" json:"-"`
	IsBuiltin       bool   `gorm:"not null;default:false;index" json:"is_builtin"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

func (Role) TableName() string { return "roles" }

// UserRole 用户与角色的多对多关联。
type UserRole struct {
	UserID    uint      `gorm:"primaryKey" json:"user_id"`
	RoleID    uint      `gorm:"primaryKey" json:"role_id"`
	GrantedBy *uint     `gorm:"index" json:"granted_by,omitempty"`
	GrantedAt time.Time `json:"granted_at"`
}

func (UserRole) TableName() string { return "user_roles" }

// UserChannelGrant 用户可见的渠道白名单（P1 数据范围）。
// AllChannels=true 的用户不写入此表。
type UserChannelGrant struct {
	UserID    uint      `gorm:"primaryKey" json:"user_id"`
	ChannelID uint      `gorm:"primaryKey;index" json:"channel_id"`
	GrantedBy *uint     `json:"granted_by,omitempty"`
	GrantedAt time.Time `json:"granted_at"`
}

func (UserChannelGrant) TableName() string { return "user_channel_grants" }

// AuthAuditLog 安全相关操作的审计记录。只追加，无更新/删除接口；按保留策略清理。
type AuthAuditLog struct {
	ID            uint      `gorm:"primaryKey" json:"id"`
	ActorUserID   *uint     `gorm:"index" json:"actor_user_id,omitempty"`
	ActorUsername string    `gorm:"size:64;not null;default:'';index" json:"actor_username"`
	Action        string    `gorm:"size:64;not null;index" json:"action"`
	TargetType    string    `gorm:"size:32;not null;default:''" json:"target_type,omitempty"`
	TargetID      string    `gorm:"size:64;not null;default:''" json:"target_id,omitempty"`
	Result        string    `gorm:"size:16;not null;index" json:"result"`
	IP            string    `gorm:"size:64;not null;default:''" json:"ip,omitempty"`
	UserAgent     string    `gorm:"size:512;not null;default:''" json:"user_agent,omitempty"`
	DetailJSON    string    `gorm:"type:text;not null" json:"-"`
	CreatedAt     time.Time `gorm:"not null;index" json:"created_at"`
}

func (AuthAuditLog) TableName() string { return "auth_audit_logs" }

// Users 用户仓储。
type Users struct{ db *gorm.DB }

func NewUsers(db *gorm.DB) *Users { return &Users{db: db} }

func (r *Users) List(search, status string) ([]User, error) {
	query := r.db.Order("id ASC")
	if value := strings.TrimSpace(search); value != "" {
		like := "%" + value + "%"
		query = query.Where("username LIKE ? OR display_name LIKE ? OR email LIKE ?", like, like, like)
	}
	if value := strings.TrimSpace(status); value != "" {
		query = query.Where("status = ?", value)
	}
	var list []User
	if err := query.Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *Users) Find(id uint) (*User, error) {
	var item User
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

// FindByUsername 大小写不敏感查用户名。
func (r *Users) FindByUsername(username string) (*User, error) {
	var item User
	err := r.db.First(&item, "LOWER(username) = LOWER(?)", strings.TrimSpace(username)).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Users) Create(item *User) error {
	return r.db.Create(item).Error
}

func (r *Users) Save(item *User) error {
	return r.db.Save(item).Error
}

func (r *Users) Delete(id uint) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("user_id = ?", id).Delete(&UserRole{}).Error; err != nil {
			return err
		}
		if err := tx.Where("user_id = ?", id).Delete(&UserChannelGrant{}).Error; err != nil {
			return err
		}
		return tx.Delete(&User{}, id).Error
	})
}

// CountActiveSuperAdmins 统计启用中的超级管理员数量（最后超管保护）。
func (r *Users) CountActiveSuperAdmins() (int64, error) {
	var n int64
	err := r.db.Model(&User{}).
		Where("is_super_admin = ? AND status = ?", true, UserStatusActive).
		Count(&n).Error
	return n, err
}

func (r *Users) Count() (int64, error) {
	var n int64
	if err := r.db.Model(&User{}).Count(&n).Error; err != nil {
		return 0, err
	}
	return n, nil
}

// Roles 角色仓储。
type Roles struct{ db *gorm.DB }

func NewRoles(db *gorm.DB) *Roles { return &Roles{db: db} }

func (r *Roles) List() ([]Role, error) {
	var list []Role
	if err := r.db.Order("id ASC").Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *Roles) Find(id uint) (*Role, error) {
	var item Role
	if err := r.db.First(&item, id).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Roles) FindByIDs(ids []uint) ([]Role, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var list []Role
	if err := r.db.Where("id IN ?", ids).Find(&list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

func (r *Roles) FindByCode(code string) (*Role, error) {
	var item Role
	if err := r.db.First(&item, "code = ?", strings.TrimSpace(code)).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func (r *Roles) Create(item *Role) error {
	return r.db.Create(item).Error
}

func (r *Roles) Save(item *Role) error {
	return r.db.Save(item).Error
}

// Delete 删除角色前先解除所有用户关联，拒绝删除内置角色。
func (r *Roles) Delete(id uint) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		var item Role
		if err := tx.First(&item, id).Error; err != nil {
			return err
		}
		if item.IsBuiltin {
			return errors.New("内置角色不可删除；请复制为自定义角色后修改")
		}
		if err := tx.Where("role_id = ?", id).Delete(&UserRole{}).Error; err != nil {
			return err
		}
		return tx.Delete(&Role{}, id).Error
	})
}

// CountUsersByRole 统计角色被多少用户使用。
func (r *Roles) CountUsersByRole(roleID uint) (int64, error) {
	var n int64
	err := r.db.Model(&UserRole{}).Where("role_id = ?", roleID).Count(&n).Error
	return n, err
}

// UserRoles 用户-角色关联仓储。
type UserRoles struct{ db *gorm.DB }

func NewUserRoles(db *gorm.DB) *UserRoles { return &UserRoles{db: db} }

// RolesOf 取用户的全部角色（含权限 JSON）。
func (r *UserRoles) RolesOf(userID uint) ([]Role, error) {
	var list []Role
	err := r.db.
		Joins("JOIN user_roles ON user_roles.role_id = roles.id").
		Where("user_roles.user_id = ?", userID).
		Find(&list).Error
	return list, err
}

// UsersOfRole 取持有某角色的全部用户 ID（角色权限变更时批量失效缓存）。
func (r *UserRoles) UsersOfRole(roleID uint) ([]uint, error) {
	var list []uint
	if err := r.db.Model(&UserRole{}).Where("role_id = ?", roleID).Pluck("user_id", &list).Error; err != nil {
		return nil, err
	}
	return list, nil
}

// Replace 事务内整体替换用户的角色集合。
func (r *UserRoles) Replace(userID uint, roleIDs []uint, grantedBy *uint) error {
	return r.db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("user_id = ?", userID).Delete(&UserRole{}).Error; err != nil {
			return err
		}
		if len(roleIDs) == 0 {
			return nil
		}
		now := time.Now()
		for _, roleID := range roleIDs {
			item := UserRole{UserID: userID, RoleID: roleID, GrantedBy: grantedBy, GrantedAt: now}
			if err := tx.Create(&item).Error; err != nil {
				return err
			}
		}
		return nil
	})
}

// AuthAuditLogs 审计日志仓储。
type AuthAuditLogs struct{ db *gorm.DB }

func NewAuthAuditLogs(db *gorm.DB) *AuthAuditLogs { return &AuthAuditLogs{db: db} }

func (r *AuthAuditLogs) Append(item *AuthAuditLog) error {
	if item.CreatedAt.IsZero() {
		item.CreatedAt = time.Now()
	}
	return r.db.Create(item).Error
}

// AuditFilter 审计日志查询条件。
type AuditFilter struct {
	Action  string
	Actor   string
	Result  string
	Start   *time.Time
	End     *time.Time
	Page    int
	PageSize int
}

// ListPage 分页查询审计日志。
func (r *AuthAuditLogs) ListPage(filter AuditFilter) ([]AuthAuditLog, int64, error) {
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.PageSize <= 0 || filter.PageSize > 200 {
		filter.PageSize = 50
	}
	query := r.db.Model(&AuthAuditLog{})
	if value := strings.TrimSpace(filter.Action); value != "" {
		query = query.Where("action = ?", value)
	}
	if value := strings.TrimSpace(filter.Actor); value != "" {
		query = query.Where("actor_username = ?", value)
	}
	if value := strings.TrimSpace(filter.Result); value != "" {
		query = query.Where("result = ?", value)
	}
	if filter.Start != nil {
		query = query.Where("created_at >= ?", *filter.Start)
	}
	if filter.End != nil {
		query = query.Where("created_at <= ?", *filter.End)
	}
	var total int64
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	var list []AuthAuditLog
	if err := query.Order("id DESC").
		Offset((filter.Page - 1) * filter.PageSize).
		Limit(filter.PageSize).
		Find(&list).Error; err != nil {
		return nil, 0, err
	}
	return list, total, nil
}

// DeleteBefore 按保留策略清理。
func (r *AuthAuditLogs) DeleteBefore(cutoff time.Time) (int64, error) {
	res := r.db.Where("created_at < ?", cutoff).Delete(&AuthAuditLog{})
	return res.RowsAffected, res.Error
}
