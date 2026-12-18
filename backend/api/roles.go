package api

import (
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/identity"
	"github.com/gin-gonic/gin"
)

// registerRoles 角色管理与权限目录。
//
//   - GET  /api/permissions  权限目录（分组 + 蕴含关系 + 高危标记），
//     任何登录用户可见——前端要靠它渲染"我能申请什么"，不是秘密。
//   - 其余按 roles:manage 授权（authz.Rules 声明）。
func registerRoles(g *gin.RouterGroup, d *Deps) {
	g.GET("/permissions", func(c *gin.Context) { listPermissionCatalog(c) })

	rs := g.Group("/roles")
	rs.GET("", func(c *gin.Context) { listRoles(c, d) })
	rs.POST("", func(c *gin.Context) { createRole(c, d) })
	rs.GET("/:id", func(c *gin.Context) { getRole(c, d) })
	rs.PUT("/:id", func(c *gin.Context) { updateRole(c, d) })
	rs.DELETE("/:id", func(c *gin.Context) { deleteRole(c, d) })
}

// listPermissionCatalog 返回完整权限目录。内置角色列表一并给出，
// 前端可把内置角色显示为"复制为自定义"的模板。
func listPermissionCatalog(c *gin.Context) {
	groups := authz.Catalog()
	builtinViews := make([]gin.H, 0, len(identity.BuiltinRoles))
	for _, role := range identity.BuiltinRoles {
		builtinViews = append(builtinViews, gin.H{
			"code":        role.Code,
			"name":        role.Name,
			"description": role.Description,
			"permissions": role.Permissions,
		})
	}
	c.JSON(http.StatusOK, gin.H{
		"data": gin.H{
			"groups":         groups,
			"implications":   authz.Implications(),
			"builtin_roles":  builtinViews,
			"total":           len(authz.AllPermissions()),
		},
	})
}

func listRoles(c *gin.Context, d *Deps) {
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	roles, err := svc.ListRoles()
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": roles})
}

func getRole(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid role id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	role, err := svc.GetRole(uint(id))
	if err != nil {
		fail(c, http.StatusNotFound, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": role})
}

type upsertRoleBody struct {
	Code        string   `json:"code"`
	Name        string   `json:"name" binding:"required"`
	Description string   `json:"description"`
	Permissions []string `json:"permissions"`
}

func createRole(c *gin.Context, d *Deps) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32<<10)
	var in upsertRoleBody
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	role, err := svc.CreateRole(authz.MustPrincipal(c), identity.UpsertRoleInput{
		Code:        in.Code,
		Name:        in.Name,
		Description: in.Description,
		Permissions: in.Permissions,
	}, loginSource(c), c.GetHeader("User-Agent"))
	if err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.role.created", "自定义角色已创建", map[string]any{
		"code": in.Code,
	}))
	c.JSON(http.StatusCreated, gin.H{"data": role})
}

func updateRole(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid role id"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, 32<<10)
	var in upsertRoleBody
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	role, err := svc.UpdateRole(authz.MustPrincipal(c), uint(id), identity.UpsertRoleInput{
		Code:        in.Code,
		Name:        in.Name,
		Description: in.Description,
		Permissions: in.Permissions,
	}, loginSource(c), c.GetHeader("User-Agent"))
	if err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.role.updated", "角色已更新", map[string]any{
		"role_id": id,
	}))
	c.JSON(http.StatusOK, gin.H{"data": role})
}

func deleteRole(c *gin.Context, d *Deps) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid role id"})
		return
	}
	svc, ok := identityFrom(c, d)
	if !ok {
		return
	}
	if err := svc.DeleteRole(authz.MustPrincipal(c), uint(id), loginSource(c), c.GetHeader("User-Agent")); err != nil {
		respondIdentityError(c, err)
		return
	}
	publishAPIEvent(c, d, securityEvent("security.role.deleted", "角色已删除", map[string]any{
		"role_id": id,
	}))
	c.JSON(http.StatusOK, gin.H{"ok": true})
}
