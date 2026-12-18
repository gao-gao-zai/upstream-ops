package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func registerNativeAssociation(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	type localService interface {
		NativeAssociationChoices(context.Context, int64) (*downstream.NativeAssociationView, error)
		ApplyNativeAssociation(context.Context, int64, string, []byte) (*storage.NativeAssociationResult, error)
	}
	handler := func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" || p.NativeUserID <= 0 || !p.NewAPIChannelRead || !p.Can(authz.PermBindingsManage) || !p.Can(authz.PermChannelsCredentialsRead) || (!p.IsSuperAdmin && !p.AllChannels) || (c.Request.Method == http.MethodPost && !p.NativeVerified) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		id, err := strconv.ParseInt(c.Param("channel_id"), 10, 32)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != c.Param("channel_id") || c.Request.URL.RawQuery != "" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		local, ok := d.DownstreamSvc.(localService)
		if !ok || !nativeDownstreamEnabled(d.DownstreamSvc) {
			c.AbortWithStatus(http.StatusConflict)
			return
		}
		c.Header("Cache-Control", "no-store")
		if c.Request.Method == http.MethodGet {
			if c.Request.ContentLength > 0 {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			value, err := local.NativeAssociationChoices(c.Request.Context(), id)
			if err != nil {
				fail(c, http.StatusConflict, errors.New("归属候选暂不可用，已有旧绑定或记录已变化"))
				return
			}
			c.JSON(http.StatusOK, gin.H{"data": value})
			return
		}
		if c.GetHeader("Content-Type") != "application/json" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 32768))
		if err != nil {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		result, err := local.ApplyNativeAssociation(c.Request.Context(), id, "newapi:"+strconv.FormatInt(p.NativeUserID, 10), body)
		if err != nil {
			fail(c, http.StatusConflict, errors.New("归属确认未完成，请重新读取候选；重复命令必须保留原内容"))
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	}
	g.GET("/downstream/channels/:channel_id/native-association", handler)
	g.POST("/downstream/channels/:channel_id/native-association", handler)
}
