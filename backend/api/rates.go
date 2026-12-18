package api

import (
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

func registerRates(g *gin.RouterGroup, d *Deps) {
	g.GET("/rate-groups", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		scope, err := storage.ParseRateScope(c.Query("scope"))
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		rates, err := currentNativeRates(c.Request.Context(), d)
		if err != nil {
			fail(c, http.StatusServiceUnavailable, err)
			return
		}
		list, err := rates.ListRateGroups(scope)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": list})
	})
	g.GET("/rate-changes", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		scope, err := storage.ParseRateScope(c.Query("scope"))
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		var channelID uint
		if s := c.Query("channel_id"); s != "" {
			id, err := strconv.ParseUint(s, 10, 64)
			if err != nil {
				fail(c, http.StatusBadRequest, err)
				return
			}
			channelID = uint(id)
		}
		page, pageSize, err := parsePageQuery(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		rates, err := currentNativeRates(c.Request.Context(), d)
		if err != nil {
			fail(c, http.StatusServiceUnavailable, err)
			return
		}
		list, total, err := rates.ListChangeViewsPage(channelID, scope, page, pageSize)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		pages := 1
		if total > 0 {
			pages = int((total + int64(pageSize) - 1) / int64(pageSize))
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{
			"items":     list,
			"total":     total,
			"page":      page,
			"page_size": pageSize,
			"pages":     pages,
		}})
	})
}
