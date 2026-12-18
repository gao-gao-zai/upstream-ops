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

type nativeTemporaryPricingService interface {
	TemporaryRatioControlsReady() bool
	ApplyNativeTemporaryRatio(context.Context, []byte) (*nativedata.TemporaryRatioResult, error)
}

func registerNativeTemporaryPricing(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	for _, path := range []string{"/downstream/native-temporary-ratio", "/downstream/native-temporary-ratio-recover"} {
		g.POST(path, func(c *gin.Context) {
			p := authz.FromContext(c)
			if p == nil || p.NativeProvider != "newapi" || !p.IsSuperAdmin || !p.AllChannels || !p.NativeVerified {
				c.AbortWithStatus(http.StatusForbidden)
				return
			}
			if c.Request.URL.RawQuery != "" || c.GetHeader("Content-Type") != "application/json" {
				c.AbortWithStatus(400)
				return
			}
			local, ok := d.DownstreamSvc.(nativeTemporaryPricingService)
			if !ok || !local.TemporaryRatioControlsReady() {
				fail(c, 409, downstream.ErrNativeWriteNotReady)
				return
			}
			body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 65536))
			if err != nil {
				c.AbortWithStatus(400)
				return
			}
			value, err := local.ApplyNativeTemporaryRatio(c.Request.Context(), body)
			if err != nil {
				fail(c, 409, err)
				return
			}
			c.JSON(200, gin.H{"data": value})
		})
	}
}
