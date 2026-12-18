package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

// registerUsers 用户管理路由（全部要求 users:read / users:manage，
// 创建/改密/停启/删除/强制下线是高危，还需 step-up 再认证）。
func registerUsers(g *gin.RouterGroup, d *Deps) {
	us := g.Group("/users")
	us.GET("", func(c *gin.Context) { listUsers(c, d) })
	us.POST("", func(c *gin.Context) { createUser(c, d) })
	us.GET("/:id", func(c *gin.Context) { getUser(c, d) })
	us.PUT("/:id", func(c *gin.Context) { updateUser(c, d) })
	us.DELETE("/:id", func(c *gin.Context) { deleteUser(c, d) })
	us.POST("/:id/status", func(c *gin.Context) { setUserStatus(c, d) })
	us.POST("/:id/reset-password", func(c *gin.Context) { resetUserPassword(c, d) })
	us.POST("/:id/revoke-sessions", func(c *gin.Context) { revokeUserSessions(c, d) })
}

func identityFrom(c *gin.Context, d *Deps) (*identity.Service, bool) {
	svc := d.Runtime.CurrentIdentity()
	if svc == nil {
		fail(c, http.StatusInternalServerError, errors.New("identity service unavailable"))
		return nil, false
	}
	return svc, true
}

func listUsers(c *gin.Context, d *Deps) {
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	view, err := svc.ListUsers(authz.MustPrincipal(c))
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": view})
}

type createUserBody struct {
	Username           string   `json:"username" binding:"required"`
	DisplayName        string   `json:"display_name"`
	Email              string   `json:"email"`
	Password           string   `json:"password" binding:"required"`
	RoleIDs            []uint   `json:"role_ids"`
	ExtraPermissions   []string `json:"extra_permissions"`
	IsSuperAdmin       bool     `json:"is_super_admin"`
	MustChangePassword bool     `json:"must_change_password"`
	AllChannels        bool     `json:"all_channels"`
}

func createUser(c *gin.Context, d *Deps) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32<<10)
	var in createUserBody
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	view, err := svc.CreateUser(authz.MustPrincipal(c), identity.CreateUserInput{
		Username:           in.Username,
		DisplayName:        in.DisplayName,
		Email:              in.Email,
		Password:           in.Password,
		RoleIDs:            in.RoleIDs,
		ExtraPermissions:   in.ExtraPermissions,
		IsSuperAdmin:       in.IsSuperAdmin,
		MustChangePassword: in.MustChangePassword,
		AllChannels:        in.AllChannels,
	}, loginSource(c), c.GetHeader("User-Agent"))
	if err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.user.created", "用户已创建", map[string]any{
		"username": in.Username,
	}))
	c.JSON(http.StatusCreated, gin.H{"data": view})
}

func getUser(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	view, err := svc.GetUser(uint(id))
	if err != nil {
		fail(c, http.StatusNotFound, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": view})
}

type updateUserBody struct {
	DisplayName      *string  `json:"display_name"`
	Email           *string  `json:"email"`
	RoleIDs          []uint   `json:"role_ids"`
	ExtraPermissions []string `json:"extra_permissions"`
	AllChannels      *bool    `json:"all_channels"`
}

func updateUser(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32<<10)
	var in updateUserBody
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	view, err := svc.UpdateUser(authz.MustPrincipal(c), uint(id), identity.UpdateUserInput{
		DisplayName:      in.DisplayName,
		Email:           in.Email,
		RoleIDs:          in.RoleIDs,
		ExtraPermissions: in.ExtraPermissions,
		AllChannels:      in.AllChannels,
	}, loginSource(c), c.GetHeader("User-Agent"))
	if err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.user.updated", "用户资料或角色已更新", map[string]any{
		"user_id": id,
	}))
	c.JSON(http.StatusOK, gin.H{"data": view})
}

func deleteUser(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	if err := svc.DeleteUser(authz.MustPrincipal(c), uint(id), loginSource(c), c.GetHeader("User-Agent")); err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.user.deleted", "用户已删除", map[string]any{
		"user_id": id,
	}))
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

type setUserStatusBody struct {
	Status string `json:"status" binding:"required"`
}

func setUserStatus(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	var in setUserStatusBody
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	status := storage.ParseUserStatus(in.Status)
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	if err := svc.SetStatus(authz.MustPrincipal(c), uint(id), status, loginSource(c), c.GetHeader("User-Agent")); err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.user.status_changed", "用户状态已变更", map[string]any{
		"user_id": id, "status": string(status),
	}))
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func resetUserPassword(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	password, err := svc.ResetPassword(authz.MustPrincipal(c), uint(id), loginSource(c), c.GetHeader("User-Agent"))
	if err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.password.reset", "管理员重置了用户口令", map[string]any{
		"user_id": id,
	}))
	// 一次性返回明文：服务端不再保存，界面上让管理员复制交给用户。
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"password": password, "must_change_password": true}})
}

func revokeUserSessions(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	if err := svc.RevokeSessions(authz.MustPrincipal(c), uint(id), loginSource(c), c.GetHeader("User-Agent")); err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.user.sessions_revoked", "已强制用户下线", map[string]any{
		"user_id": id,
	}))
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// respondIdentityError 把 identity 领域错误映射到 HTTP 语义。
func respondIdentityError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, identity.ErrUsernameTaken),
		errors.Is(err, identity.ErrRoleCodeTaken),
		errors.Is(err, identity.ErrRoleInUse):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "conflict"})
	case errors.Is(err, identity.ErrUsernameInvalid),
		errors.Is(err, identity.ErrRoleNotFound),
		errors.Is(err, identity.ErrPermissionUnknown),
		errors.Is(err, identity.ErrUserHasRoles):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, identity.ErrCannotModifySelf),
		errors.Is(err, identity.ErrLastSuperAdmin),
		errors.Is(err, identity.ErrDelegationCeiling),
		errors.Is(err, identity.ErrSuperAdminGrant):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error(), "code": "forbidden"})
	default:
		// 口令策略等校验错误带中文说明，直接 400。
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	}
}

func securityEvent(eventType, summary string, data map[string]any) eventbus.Event {
	return eventbus.Event{
		Type:       eventType,
		Source:     "security",
		Visibility: eventbus.VisibilityAdmin,
		Summary:    summary,
		Data:       data,
	}
}
