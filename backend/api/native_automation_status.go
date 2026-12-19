package api

import (
	"context"
	"net/http"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/strategy"
	"github.com/gin-gonic/gin"
)

type nativeRoutingAutomationReader interface {
	NativeAutomation(context.Context) (*strategy.NativeAutomationView, error)
}

type nativePricingAutomationReader interface {
	NativePricingAutomation(context.Context) (*strategy.NativeAutomationView, error)
}

// nativeAutomationStatusRequest exposes only effective automation flags to the
// authenticated native browser. The existing full-channel scope guard applies;
// neither legacy sessions nor external API credentials can use this endpoint.
func nativeAutomationStatusRequest(c *gin.Context, d *Deps) {
	c.Header("Cache-Control", "no-store")
	p := authz.FromContext(c)
	if p == nil || p.NativeProvider != "newapi" || p.NativeUserID <= 0 || (!p.IsSuperAdmin && !p.AllChannels) || !p.Can(authz.PermStrategyRead) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if c.Request.URL.RawQuery != "" {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	var routingEnabled, pricingEnabled *bool
	if reader, ok := d.StrategySvc.(nativeRoutingAutomationReader); ok {
		routingEnabled = effectiveNativeAutomationFlag(reader.NativeAutomation(c.Request.Context()))
	}
	if reader, ok := d.StrategySvc.(nativePricingAutomationReader); ok {
		pricingEnabled = effectiveNativeAutomationFlag(reader.NativePricingAutomation(c.Request.Context()))
	}
	// Never marshal NativeAutomationView: it includes policy and actor details.
	c.JSON(http.StatusOK, gin.H{"data": struct {
		RoutingEnabled *bool `json:"routing_enabled"`
		PricingEnabled *bool `json:"pricing_enabled"`
	}{routingEnabled, pricingEnabled}})
}

func effectiveNativeAutomationFlag(value *strategy.NativeAutomationView, err error) *bool {
	if err != nil || value == nil || !value.Available {
		return nil
	}
	enabled := value.Configured && value.Enabled
	return &enabled
}
