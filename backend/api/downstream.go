package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type downstreamInput struct {
	Name        string `json:"name" binding:"required"`
	SiteURL     string `json:"site_url" binding:"required"`
	UserID      string `json:"user_id" binding:"required"`
	AccessToken string `json:"access_token"`
	Enabled     bool   `json:"enabled"`
}

type downstreamOutput struct {
	storage.Downstream
	HasAccessToken bool `json:"has_access_token"`
}

func registerDownstream(g *gin.RouterGroup, d *Deps) {
	g.GET("/downstream", func(c *gin.Context) {
		item, err := d.DownstreamSvc.Get()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			c.JSON(http.StatusOK, gin.H{"data": nil})
			return
		}
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": downstreamOutput{Downstream: *item, HasAccessToken: item.AccessTokenCipher != ""}})
	})
	g.PUT("/downstream", func(c *gin.Context) {
		var input downstreamInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		item, err := d.DownstreamSvc.Save(downstream.SaveInput{
			Name: input.Name, SiteURL: input.SiteURL, UserID: input.UserID,
			AccessToken: input.AccessToken, Enabled: input.Enabled,
		})
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": downstreamOutput{Downstream: *item, HasAccessToken: true}})
	})
	g.DELETE("/downstream", func(c *gin.Context) {
		if err := d.DownstreamSvc.Delete(); err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"deleted": true}})
	})
	g.POST("/downstream/test", func(c *gin.Context) {
		result, err := d.DownstreamSvc.Test(c.Request.Context())
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	g.GET("/downstream/summary", func(c *gin.Context) {
		days, err := strconv.Atoi(c.DefaultQuery("days", "1"))
		if err != nil || days < 1 || days > 365 {
			fail(c, http.StatusBadRequest, errors.New("days 必须是 1 到 365 之间的整数"))
			return
		}
		result, err := d.DownstreamSvc.Summary(c.Request.Context(), days)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			fail(c, http.StatusNotFound, errors.New("尚未配置下游实例"))
			return
		}
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
}
