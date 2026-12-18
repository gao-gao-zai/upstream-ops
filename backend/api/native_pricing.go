package api

import (
	"context"
	"io"
	"net/http"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/nativedata"
	"github.com/gin-gonic/gin"
)

type nativePricingService interface {
	GroupRatioControlsReady() bool
	ReadNativeGroupRatioControls(context.Context) (*nativedata.GroupRatioState, error)
	ApplyNativeGroupRatioControls(context.Context, []byte) (*nativedata.GroupRatioResult, error)
}

func registerNativePricing(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	g.GET("/downstream/group-ratio-control", func(c *gin.Context) { nativePricingRequest(c, d, false) })
	g.PATCH("/downstream/group-ratio-control", func(c *gin.Context) { nativePricingRequest(c, d, true) })
	g.PATCH("/downstream/group-ratio-recover", func(c *gin.Context) { nativePricingRequest(c, d, true) })
}

func nativePricingRequest(c *gin.Context, d *Deps, write bool) {
	p := authz.FromContext(c)
	if p == nil || p.NativeProvider != "newapi" || !p.IsSuperAdmin || !p.AllChannels || (write && !p.NativeVerified) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if c.Request.URL.RawQuery != "" || (write && c.GetHeader("Content-Type") != "application/json") {
		c.AbortWithStatus(400)
		return
	}
	local, ok := d.DownstreamSvc.(nativePricingService)
	if !ok || !local.GroupRatioControlsReady() {
		fail(c, 409, downstream.ErrNativeWriteNotReady)
		return
	}
	if !write {
		value, err := local.ReadNativeGroupRatioControls(c.Request.Context())
		if err != nil {
			fail(c, 503, err)
			return
		}
		c.JSON(200, gin.H{"data": value})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 65536))
	if err != nil {
		c.AbortWithStatus(400)
		return
	}
	value, err := local.ApplyNativeGroupRatioControls(c.Request.Context(), body)
	if err != nil {
		fail(c, 409, err)
		return
	}
	c.JSON(200, gin.H{"data": value})
}
