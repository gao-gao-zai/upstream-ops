package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/bejix/upstream-ops/backend/catfk"
	"github.com/bejix/upstream-ops/backend/channel"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

type catfkChannelService interface {
	CatfkProducts(context.Context, uint) ([]catfk.Product, error)
	CatfkProductQuote(context.Context, uint, string) (*channel.CatfkQuote, error)
	LatestCatfkOrder(context.Context, uint) (*storage.CatfkOrder, error)
	CreateCatfkOrder(context.Context, uint, channel.CatfkPurchaseInput) (*storage.CatfkOrder, error)
	CatfkOrderQR(context.Context, uint, string) (*channel.CatfkQR, error)
	PollCatfkOrder(context.Context, uint, string) (*storage.CatfkOrder, error)
	RevealCatfkCode(context.Context, uint, string) (string, error)
	ResolveCatfkOrder(context.Context, uint, string, bool) (*storage.CatfkOrder, error)
}

func registerCatfkChannels(g *gin.RouterGroup, d *Deps) {
	// GET never redeems a code: polling uses the existing authenticated,
	// CSRF-protected POST path and reviewed native channel scope checks.
	g.GET("/:id/catfk/products", catfkHandler(d, "products"))
	g.GET("/:id/catfk/quote", catfkHandler(d, "quote"))
	g.GET("/:id/catfk/order", catfkHandler(d, "latest"))
	g.POST("/:id/catfk/orders", catfkHandler(d, "create"))
	g.POST("/:id/catfk/orders/:order_id/qr", catfkHandler(d, "qr"))
	g.POST("/:id/catfk/orders/:order_id/poll", catfkHandler(d, "poll"))
	g.POST("/:id/catfk/orders/:order_id/reveal", catfkHandler(d, "reveal"))
	g.POST("/:id/catfk/orders/:order_id/resolve", catfkHandler(d, "resolve"))
}

func catfkHandler(d *Deps, operation string) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-store")
		// A non-simple header also protects standalone cookie sessions. Native
		// requests retain the host's CSRF check and signed operation assertion.
		if c.Request.Method == http.MethodPost && c.GetHeader("X-Requested-With") != "XMLHttpRequest" {
			fail(c, http.StatusForbidden, errors.New("Catfk request header required"))
			return
		}
		id, err := uintParam(c, "id")
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if _, err := d.Channels.FindByID(id); err != nil {
			fail(c, http.StatusNotFound, errors.New("channel not found"))
			return
		}
		svc, ok := d.ChannelSvc.(catfkChannelService)
		if !ok {
			fail(c, http.StatusServiceUnavailable, errors.New("Catfk integration unavailable"))
			return
		}
		ctx := c.Request.Context()
		var result any
		switch operation {
		case "products":
			result, err = svc.CatfkProducts(ctx, id)
		case "quote":
			result, err = svc.CatfkProductQuote(ctx, id, c.Query("goods_key"))
		case "latest":
			result, err = svc.LatestCatfkOrder(ctx, id)
		case "create":
			var in channel.CatfkPurchaseInput
			if err = c.ShouldBindJSON(&in); err == nil {
				result, err = svc.CreateCatfkOrder(ctx, id, in)
			}
		case "qr":
			result, err = svc.CatfkOrderQR(ctx, id, c.Param("order_id"))
		case "poll":
			result, err = svc.PollCatfkOrder(ctx, id, c.Param("order_id"))
		case "reveal":
			var code string
			code, err = svc.RevealCatfkCode(ctx, id, c.Param("order_id"))
			result = gin.H{"code": code}
		case "resolve":
			var in struct {
				Confirmed       bool `json:"confirmed"`
				ConfirmedUnpaid bool `json:"confirmed_unpaid"`
			}
			if err = c.ShouldBindJSON(&in); err == nil {
				if !in.Confirmed {
					err = errors.New("manual verification acknowledgement is required")
				} else {
					result, err = svc.ResolveCatfkOrder(ctx, id, c.Param("order_id"), in.ConfirmedUnpaid)
				}
			}
		}
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	}
}
