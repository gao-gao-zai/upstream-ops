// Package identity 是"谁能做什么"的唯一裁决点：用户、角色、权限解析、
// 口令哈希、登录、会话撤销与安全审计全部收敛在此。
//
// 依赖方向：identity → storage / authz / auth。反向不依赖 api / runtimeconfig，
// 保证它可以被任意装配方使用。
package identity

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
	"gorm.io/gorm"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/storage"
)

const (
	minimumPasswordLength = 12
	bcryptCost            = 12
	// 登录失败锁定：连续失败达到阈值后锁定（状态落库，重启仍生效，
	// 修复审计 MEDIUM-002"仅存进程内"的问题）。
	maxFailedAttempts = 5
	lockoutDuration   = 5 * time.Minute
)

var (
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrTooManyAttempts    = errors.New("too many login attempts")
	ErrUserDisabled       = errors.New("account is disabled")
	ErrUserLocked         = errors.New("account is locked")
)

// usernamePattern 用户名规则。
var usernamePattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{3,64}$`)

// weakPasswords 弱口令黑名单（小写比较）。
var weakPasswords = map[string]struct{}{
	"password": {}, "password123": {}, "password1234": {},
	"123456789012": {}, "12345678901": {}, "qwertyuiop12": {},
	"adminadminadmin": {}, "admin12345678": {}, "aaaaaaaaaaaa": {},
	"letmeinletmein": {}, "welcome123456": {}, "upstreamops123": {},
	"aaaaaaaaaaaa1": {}, "p@ssw0rdp@ssw0rd": {},
}

// dummyBcryptHash 对不存在用户做假比较，拉平时间侧信道。
// 是 "dummy-password-12" 的合法 bcrypt 摘要（cost 12 无所谓，仅耗时可比）。
var dummyBcryptHash = "$2a$12$C6UzMDM.H6dfI/f/IKcEe.WT8FiFbBoZg0d/8mFyjO1SsCjBAYJ1O"

func decodeStrings(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return []string{}, nil
	}
	var values []string
	if err := json.Unmarshal([]byte(trimmed), &values); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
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
	return out, nil
}

// Service 用户与权限服务。
type Service struct {
	users     *storage.Users
	roles     *storage.Roles
	userRoles *storage.UserRoles
	audits    *storage.AuthAuditLogs
	log       *slog.Logger

	// 进程内 Principal 快照缓存：读路径免查库（SQLite MaxOpenConns=4），
	// 写路径同步失效 + 60s 兜底 TTL。
	mu    sync.RWMutex
	cache map[uint]*cachedPrincipal
}

type cachedPrincipal struct {
	principal *authz.Principal
	tokenVer  uint
	permVer   uint
	expiresAt time.Time
}

// NewService 构造服务。db 必须已完成 AutoMigrate（含 users/roles/user_roles/
// user_channel_grants/auth_audit_logs 五张表）。
func NewService(db *gorm.DB, log *slog.Logger) *Service {
	return &Service{
		users:     storage.NewUsers(db),
		roles:     storage.NewRoles(db),
		userRoles: storage.NewUserRoles(db),
		audits:    storage.NewAuthAuditLogs(db),
		log:       log,
		cache:     make(map[uint]*cachedPrincipal),
	}
}

// ---------- 口令 ----------

// HashPassword 计算 bcrypt 摘要。
func HashPassword(password string) (string, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcryptCost)
	if err != nil {
		return "", err
	}
	return string(hash), nil
}

// VerifyPassword 恒定时间比较。
func VerifyPassword(hash, password string) bool {
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

// ValidatePassword 口令策略：长度 + 弱口令表 + 不得与用户名相同。
func ValidatePassword(username, password string) error {
	if len(password) < minimumPasswordLength {
		return fmt.Errorf("口令长度至少 %d 位", minimumPasswordLength)
	}
	if strings.EqualFold(password, username) {
		return errors.New("口令不得与用户名相同")
	}
	if _, weak := weakPasswords[strings.ToLower(password)]; weak {
		return errors.New("口令过于常见，请更换")
	}
	return nil
}

// ValidateUsername 用户名规则。
func ValidateUsername(username string) error {
	if !usernamePattern.MatchString(username) {
		return errors.New("用户名仅允许字母、数字、点、下划线、连字符，长度 3-64")
	}
	return nil
}

// ---------- 登录 ----------

// LoginOutcome 是一次成功登录的结果。
type LoginOutcome struct {
	User *storage.User
}

// Login 校验账号密码。失败会累计锁定计数并写审计。
// 错误语义（前端与审计按此分流）：
//   - ErrInvalidCredentials 用户不存在或密码错（不区分，防枚举）
//   - ErrTooManyAttempts    锁定中（含正确密码也被拒）
//   - ErrUserDisabled       已停用
func (s *Service) Login(username, password, sourceIP, userAgent string) (*LoginOutcome, error) {
	username = strings.TrimSpace(username)
	now := time.Now()

	user, err := s.users.FindByUsername(username)
	if err != nil {
		return nil, err
	}
	if user == nil {
		// 对不存在用户做一次假哈希比较，拉平时间侧信道。
		_ = bcrypt.CompareHashAndPassword([]byte(dummyBcryptHash), []byte(password))
		s.Audit(nil, username, "login.failed", "", "", "failed", sourceIP, userAgent, map[string]any{"reason": "unknown_user"})
		return nil, ErrInvalidCredentials
	}

	if user.LockedUntil != nil && now.Before(*user.LockedUntil) {
		s.Audit(&user.ID, user.Username, "login.locked", "user", fmt.Sprint(user.ID), "denied", sourceIP, userAgent, nil)
		return nil, ErrTooManyAttempts
	}

	if !VerifyPassword(user.PasswordHash, password) {
		user.FailedAttempts++
		if user.FailedAttempts >= maxFailedAttempts {
			locked := now.Add(lockoutDuration)
			user.LockedUntil = &locked
			user.FailedAttempts = 0
		}
		if err := s.users.Save(user); err != nil {
			s.log.Error("更新登录失败计数失败", "err", err)
		}
		s.Audit(&user.ID, user.Username, "login.failed", "user", fmt.Sprint(user.ID), "failed", sourceIP, userAgent, map[string]any{"attempts": user.FailedAttempts})
		if user.LockedUntil != nil {
			return nil, ErrTooManyAttempts
		}
		return nil, ErrInvalidCredentials
	}

	// 口令正确。停用账号即使密码对也拒绝。
	if user.Status != storage.UserStatusActive {
		s.Audit(&user.ID, user.Username, "login.failed", "user", fmt.Sprint(user.ID), "denied", sourceIP, userAgent, map[string]any{"reason": "disabled"})
		return nil, ErrUserDisabled
	}

	user.FailedAttempts = 0
	user.LockedUntil = nil
	user.LastLoginAt = &now
	user.LastLoginIP = sourceIP
	if err := s.users.Save(user); err != nil {
		return nil, err
	}
	s.Audit(&user.ID, user.Username, "login.succeeded", "user", fmt.Sprint(user.ID), "success", sourceIP, userAgent, nil)
	s.invalidate(user.ID)
	return &LoginOutcome{User: user}, nil
}

// ChangeOwnPassword 用户自助改密（需旧口令）。成功后 TokenVersion+1 全端下线。
func (s *Service) ChangeOwnPassword(userID uint, oldPassword, newPassword, ip, userAgent string) error {
	user, err := s.users.Find(userID)
	if err != nil {
		return err
	}
	if !VerifyPassword(user.PasswordHash, oldPassword) {
		s.Audit(&userID, user.Username, "password.changed", "user", fmt.Sprint(userID), "failed", ip, userAgent, map[string]any{"reason": "wrong_old_password"})
		return ErrInvalidCredentials
	}
	if err := ValidatePassword(user.Username, newPassword); err != nil {
		return err
	}
	hash, err := HashPassword(newPassword)
	if err != nil {
		return err
	}
	user.PasswordHash = hash
	user.TokenVersion++
	user.MustChangePassword = false
	if err := s.users.Save(user); err != nil {
		return err
	}
	s.Audit(&userID, user.Username, "password.changed", "user", fmt.Sprint(userID), "success", ip, userAgent, nil)
	s.invalidate(userID)
	return nil
}

// VerifyPasswordForUser 校验指定用户的口令（step-up 再认证用）。
func (s *Service) VerifyPasswordForUser(userID uint, password string) (bool, error) {
	user, err := s.users.Find(userID)
	if err != nil {
		return false, err
	}
	return VerifyPassword(user.PasswordHash, password), nil
}

// UserForResign 取用户当前的签名要素（改密/提权后重签 token 用）。
func (s *Service) UserForResign(userID uint) (*storage.User, error) {
	return s.users.Find(userID)
}

// ---------- Principal 解析 ----------

// ResolvePrincipal 从缓存/数据库装配 Principal。tokenVersion 不匹配（改密/停用/
// 强制下线后）返回 ErrInvalidCredentials 语义的错误，中间件据此 401。
func (s *Service) ResolvePrincipal(userID uint, tokenVersion uint) (*authz.Principal, error) {
	s.mu.RLock()
	cached, ok := s.cache[userID]
	s.mu.RUnlock()
	if ok && cached.tokenVer == tokenVersion && time.Now().Before(cached.expiresAt) {
		return cached.principal, nil
	}

	user, err := s.users.Find(userID)
	if err != nil {
		return nil, err
	}
	if user.TokenVersion != tokenVersion {
		return nil, ErrInvalidCredentials
	}
	if user.Status != storage.UserStatusActive {
		return nil, ErrUserDisabled
	}
	roles, err := s.userRoles.RolesOf(userID)
	if err != nil {
		return nil, err
	}
	permissions, err := EffectivePermissions(user, roles)
	if err != nil {
		return nil, err
	}
	grants, err := s.channelGrantIDs(userID)
	if err != nil {
		return nil, err
	}

	principal := &authz.Principal{
		UserID:             user.ID,
		Username:           user.Username,
		DisplayName:        user.DisplayName,
		IsSuperAdmin:       user.IsSuperAdmin,
		Permissions:        permissions,
		PermissionsVersion: user.PermissionsVersion,
		TokenVersion:       user.TokenVersion,
		AllChannels:        user.AllChannels || user.IsSuperAdmin,
		ChannelIDs:         grants,
	}

	s.mu.Lock()
	s.cache[userID] = &cachedPrincipal{
		principal: principal,
		tokenVer:  tokenVersion,
		permVer:   user.PermissionsVersion,
		expiresAt: time.Now().Add(cacheTTL),
	}
	s.mu.Unlock()
	return principal, nil
}

func (s *Service) channelGrantIDs(userID uint) ([]uint, error) {
	// P1 才真正写入 user_channel_grants；这里先返回空，避免引入 Channels 仓储依赖。
	// 数据范围功能接入时补上。
	_ = userID
	return nil, nil
}

// EffectivePermissions 计算用户的有效权限（角色并集 + 直接授予 + 蕴含展开）。
func EffectivePermissions(user *storage.User, roles []storage.Role) ([]string, error) {
	if user.IsSuperAdmin {
		return authz.AllPermissions(), nil
	}
	set := map[string]struct{}{}
	for _, role := range roles {
		perms, err := decodeStrings(role.PermissionsJSON)
		if err != nil {
			return nil, fmt.Errorf("角色 %s 权限解析失败: %w", role.Code, err)
		}
		for _, p := range perms {
			set[p] = struct{}{}
		}
	}
	extra, err := decodeStrings(user.ExtraPermissionsJSON)
	if err != nil {
		return nil, fmt.Errorf("用户额外权限解析失败: %w", err)
	}
	for _, p := range extra {
		set[p] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	return authz.Expand(out), nil
}

// ---------- 缓存失效 ----------

const cacheTTL = 60 * time.Second

func (s *Service) invalidate(userID uint) {
	s.mu.Lock()
	delete(s.cache, userID)
	s.mu.Unlock()
}

// invalidateRoleHolders 失效所有持有某角色的用户（角色权限被改时）。
func (s *Service) invalidateRoleHolders(roleID uint) {
	ids, err := s.userRoles.UsersOfRole(roleID)
	if err != nil {
		s.log.Error("查询角色持有者失败", "role_id", roleID, "err", err)
		s.mu.Lock()
		s.cache = make(map[uint]*cachedPrincipal) // 兜底：全清
		s.mu.Unlock()
		return
	}
	s.mu.Lock()
	for _, id := range ids {
		delete(s.cache, id)
	}
	s.mu.Unlock()
}

// RevokeSessions 强制下线：TokenVersion+1。
func (s *Service) RevokeSessions(actor *authz.Principal, targetID uint, ip, userAgent string) error {
	user, err := s.users.Find(targetID)
	if err != nil {
		return err
	}
	user.TokenVersion++
	if err := s.users.Save(user); err != nil {
		return err
	}
	s.AuditPrincipal(actor, "user.sessions_revoked", "user", fmt.Sprint(targetID), "success", ip, userAgent, map[string]any{"target": user.Username})
	s.invalidate(targetID)
	return nil
}

// ---------- 审计 ----------

// AuditPrincipal records the actor's provider without mapping a native subject
// into the worker's legacy user references. The caller's detail is never changed.
func (s *Service) AuditPrincipal(actor *authz.Principal, action, targetType, targetID, result, ip, userAgent string, detail map[string]any) {
	copied := make(map[string]any, len(detail)+2)
	maps.Copy(copied, detail)
	if actor != nil && actor.NativeProvider == "newapi" {
		copied["actor_provider"] = "newapi"
		copied["actor_subject_id"] = actor.NativeUserID
		s.Audit(nil, actor.Username, action, targetType, targetID, result, ip, userAgent, copied)
		return
	}
	s.Audit(actorUserID(actor), actorUsername(actor), action, targetType, targetID, result, ip, userAgent, copied)
}

// Audit 写审计日志。失败只记日志不阻断业务（审计不可用不应导致管理功能瘫痪，
// 但要在日志里留下痕迹）。
func (s *Service) Audit(actorUserID *uint, actorUsername, action, targetType, targetID, result, ip, userAgent string, detail map[string]any) {
	if s.audits == nil {
		return
	}
	detailJSON := "{}"
	if len(detail) > 0 {
		if raw, err := json.Marshal(detail); err == nil {
			detailJSON = string(raw)
		}
	}
	item := &storage.AuthAuditLog{
		ActorUserID:   actorUserID,
		ActorUsername: actorUsername,
		Action:        action,
		TargetType:    targetType,
		TargetID:      targetID,
		Result:        result,
		IP:            ip,
		UserAgent:     truncate(userAgent, 512),
		DetailJSON:    detailJSON,
	}
	if err := s.audits.Append(item); err != nil {
		s.log.Error("写审计日志失败", "action", action, "err", err)
	}
}

func truncate(value string, max int) string {
	if len(value) <= max {
		return value
	}
	return value[:max]
}
