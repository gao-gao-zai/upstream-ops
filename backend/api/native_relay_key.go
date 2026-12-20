package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/gin-gonic/gin"
)

type nativeRelayKeyService interface {
	RelayKeyControlsReady() bool
	NativeRelayKeyChoices(context.Context, int64, string) (*downstream.NativeRelayKeyView, error)
	ApplyNativeRelayKey(context.Context, string, []byte, bool, func(context.Context, uint, int64) (string, error)) (*nativedata.RelayKeyResult, error)
}

func registerNativeRelayKey(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	handler := func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" || p.NativeUserID <= 0 || !p.NewAPIChannelRead || (!p.IsSuperAdmin && !p.AllChannels) || !p.Can(authz.PermBindingsManage) || !p.Can(authz.PermChannelsCredentialsRead) || !p.Can(authz.PermChannelsCredentialsWrite) || (c.Request.Method == http.MethodPost && !p.NativeVerified) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		local, ok := d.DownstreamSvc.(nativeRelayKeyService)
		if !ok || !nativeDownstreamEnabled(d.DownstreamSvc) || !local.RelayKeyControlsReady() {
			c.AbortWithStatus(http.StatusConflict)
			return
		}
		if c.Request.URL.RawQuery != "" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		c.Header("Cache-Control", "no-store")
		actor := "newapi:" + strconv.FormatInt(p.NativeUserID, 10)
		if c.Request.Method == http.MethodGet {
			id, err := strconv.ParseInt(c.Param("channel_id"), 10, 32)
			if err != nil || id <= 0 || strconv.FormatInt(id, 10) != c.Param("channel_id") || c.Request.ContentLength > 0 {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			view, err := local.NativeRelayKeyChoices(c.Request.Context(), id, actor)
			if err != nil {
				fail(c, http.StatusConflict, errors.New("替换候选暂不可用，请重新读取"))
				return
			}
			c.JSON(http.StatusOK, gin.H{"data": view})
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
		recovery := c.FullPath() == "/api/downstream/native-key-recover"
		var reveal func(context.Context, uint, int64) (string, error)
		if !recovery && d.ChannelSvc != nil {
			reveal = d.ChannelSvc.RevealAPIKey
		}
		result, err := local.ApplyNativeRelayKey(c.Request.Context(), actor, body, recovery, reveal)
		if recovery && errors.Is(err, downstream.ErrRelayKeyReceiptNotFound) {
			c.JSON(http.StatusConflict, gin.H{"code": "RELAY_KEY_RECEIPT_NOT_FOUND", "error": downstream.ErrRelayKeyReceiptNotFound.Error()})
			return
		}
		if !recovery && errors.Is(err, downstream.ErrRelayKeyNotRegistered) {
			c.JSON(http.StatusConflict, gin.H{"code": "RELAY_KEY_COMMAND_NOT_REGISTERED", "error": "替换命令未登记，请重新读取候选后再确认"})
			return
		}
		if err != nil {
			fail(c, http.StatusConflict, errors.New("操作未确认；请保留原命令并恢复结果，候选或配置变化时需重新读取"))
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	}
	g.GET("/downstream/channels/:channel_id/native-key-control", handler)
	g.POST("/downstream/native-key-control", handler)
	g.POST("/downstream/native-key-recover", handler)
}
