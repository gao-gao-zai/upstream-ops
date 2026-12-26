package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/eventbus"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type externalClientInput struct {
	Name           string     `json:"name" binding:"required"`
	Enabled        *bool      `json:"enabled"`
	Scopes         []string   `json:"scopes"`
	MaxConnections int        `json:"max_connections"`
	ExpiresAt      *time.Time `json:"expires_at"`
}

type externalClientView struct {
	ID             uint       `json:"id"`
	Name           string     `json:"name"`
	KeyID          string     `json:"key_id"`
	Enabled        bool       `json:"enabled"`
	Scopes         []string   `json:"scopes"`
	MaxConnections int        `json:"max_connections"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
	LastUsedAt     *time.Time `json:"last_used_at,omitempty"`
	RevokedAt      *time.Time `json:"revoked_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func registerExternalClients(g *gin.RouterGroup, d *Deps) {
	if d.ExternalClients == nil || d.ExternalAuth == nil {
		return
	}
	group := g.Group("/external-clients")
	group.GET("", func(c *gin.Context) { listExternalClients(c, d) })
	group.GET("/catalog", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": externalapi.DefaultCatalog().Types()})
	})
	group.GET("/scopes", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"data": externalapi.ScopeDefinitions()})
	})
	group.POST("", func(c *gin.Context) { createExternalClient(c, d) })
	group.PUT("/:id", func(c *gin.Context) { updateExternalClient(c, d) })
	group.DELETE("/:id", func(c *gin.Context) { revokeExternalClient(c, d) })
	group.POST("/:id/rotate", func(c *gin.Context) { rotateExternalClient(c, d) })
}

func listExternalClients(c *gin.Context, d *Deps) {
	items, err := d.ExternalClients.List()
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	out := make([]externalClientView, 0, len(items))
	for i := range items {
		view, viewErr := externalClientViewFor(&items[i])
		if viewErr != nil {
			fail(c, http.StatusInternalServerError, viewErr)
			return
		}
		out = append(out, view)
	}
	c.JSON(http.StatusOK, gin.H{"data": out})
}

func createExternalClient(c *gin.Context, d *Deps) {
	var in externalClientInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if !authorizeExternalKeyGrant(c, in.Scopes) {
		return
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	credential, err := d.ExternalAuth.Create(externalClientServiceInput(in, enabled))
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	view, err := externalClientViewFor(&credential.Client)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	publishAPIEvent(c, d, eventbus.Event{
		Type:          "external_api.client.created",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   stringID(credential.Client.ID),
		Summary:       "外部 API 客户端已创建",
		Data:          map[string]any{"client_id": credential.Client.ID, "name": credential.Client.Name, "key_id": credential.Client.KeyID},
	})
	c.JSON(http.StatusCreated, gin.H{"data": gin.H{
		"client":  view,
		"api_key": credential.APIKey,
	}})
}

func updateExternalClient(c *gin.Context, d *Deps) {
	id, err := uintParam(c, "id")
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	item, err := d.ExternalClients.Find(id)
	if err != nil {
		externalClientLookupFailure(c, err)
		return
	}
	var in externalClientInput
	if err := c.ShouldBindJSON(&in); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if !authorizeExternalKeyGrant(c, in.Scopes) {
		return
	}
	enabled := item.Enabled
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	if err := d.ExternalAuth.Update(item, externalClientServiceInput(in, enabled)); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	view, err := externalClientViewFor(item)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": view})
}

func revokeExternalClient(c *gin.Context, d *Deps) {
	id, err := uintParam(c, "id")
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	item, err := d.ExternalClients.Find(id)
	if err != nil {
		externalClientLookupFailure(c, err)
		return
	}
	if err := d.ExternalClients.Revoke(id, time.Now()); err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	publishAPIEvent(c, d, eventbus.Event{
		Type:          "external_api.client.revoked",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   stringID(id),
		Summary:       "外部 API 客户端已撤销",
		Data:          map[string]any{"client_id": id, "name": item.Name, "key_id": item.KeyID},
	})
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func rotateExternalClient(c *gin.Context, d *Deps) {
	id, err := uintParam(c, "id")
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	item, err := d.ExternalClients.Find(id)
	if err != nil {
		externalClientLookupFailure(c, err)
		return
	}
	permissions, err := externalapi.PermissionsFromRecord(item)
	if err != nil {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if !authorizeExternalKeyGrant(c, permissions.Scopes) {
		return
	}
	apiKey, err := d.ExternalAuth.Rotate(item)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	publishAPIEvent(c, d, eventbus.Event{
		Type:          "external_api.client.rotated",
		Source:        "external_api",
		Visibility:    eventbus.VisibilityAdmin,
		AggregateType: "external_api_client",
		AggregateID:   stringID(id),
		Summary:       "外部 API 客户端密钥已轮换",
		Data:          map[string]any{"client_id": id, "name": item.Name, "key_id": item.KeyID},
	})
	c.JSON(http.StatusOK, gin.H{"data": gin.H{"api_key": apiKey}})
}

// External credentials have global scope. A scoped WebUI administrator must
// not use client issuance or rotation to acquire broader key permissions.
func authorizeExternalKeyGrant(c *gin.Context, scopes []string) bool {
	for _, scope := range scopes {
		if strings.TrimSpace(scope) != externalapi.ScopeChannelsKeysManage {
			continue
		}
		p := authz.FromContext(c)
		required := authz.ExternalScopePermission(externalapi.ScopeChannelsKeysManage)
		if required == "" || p == nil || !p.Can(authz.PermExternalClientsManage) || !p.Can(required) || (!p.IsSuperAdmin && !p.AllChannels) {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "授予上游密钥管理权限需要全渠道范围和渠道凭据管理权限"})
			return false
		}
	}
	return true
}

func externalClientServiceInput(in externalClientInput, enabled bool) externalapi.ClientInput {
	return externalapi.ClientInput{
		Name:           in.Name,
		Enabled:        enabled,
		Scopes:         in.Scopes,
		MaxConnections: in.MaxConnections,
		ExpiresAt:      in.ExpiresAt,
	}
}

func externalClientViewFor(item *storage.ExternalAPIClient) (externalClientView, error) {
	permissions, err := externalapi.PermissionsFromRecord(item)
	if err != nil {
		return externalClientView{}, err
	}
	return externalClientView{
		ID:             item.ID,
		Name:           item.Name,
		KeyID:          item.KeyID,
		Enabled:        item.Enabled,
		Scopes:         permissions.Scopes,
		MaxConnections: item.MaxConnections,
		ExpiresAt:      item.ExpiresAt,
		LastUsedAt:     item.LastUsedAt,
		RevokedAt:      item.RevokedAt,
		CreatedAt:      item.CreatedAt,
		UpdatedAt:      item.UpdatedAt,
	}, nil
}

func externalClientLookupFailure(c *gin.Context, err error) {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		fail(c, http.StatusNotFound, errors.New("外部 API 客户端不存在"))
		return
	}
	fail(c, http.StatusInternalServerError, err)
}

func stringID(id uint) string {
	return strconv.FormatUint(uint64(id), 10)
}
