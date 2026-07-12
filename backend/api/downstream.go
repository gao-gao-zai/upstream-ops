package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type downstreamInput struct {
	Name                  string   `json:"name" binding:"required"`
	SiteURL               string   `json:"site_url" binding:"required"`
	UserID                string   `json:"user_id" binding:"required"`
	AccessToken           string   `json:"access_token"`
	Enabled               bool     `json:"enabled"`
	ExcludedUserIDs       []string `json:"excluded_user_ids"`
	ExcludePeriodConsumed bool     `json:"exclude_period_consumed"`
	ExcludeTotalBalance   bool     `json:"exclude_total_balance"`
	ExcludeTotalConsumed  bool     `json:"exclude_total_consumed"`
}

type downstreamOutput struct {
	storage.Downstream
	HasAccessToken  bool     `json:"has_access_token"`
	ExcludedUserIDs []string `json:"excluded_user_ids"`
}

func makeDownstreamOutput(item *storage.Downstream) downstreamOutput {
	return downstreamOutput{
		Downstream:      *item,
		HasAccessToken:  item.AccessTokenCipher != "",
		ExcludedUserIDs: downstream.DecodeExcludedUserIDs(item.ExcludedUserIDs),
	}
}

type downstreamKeyOption struct {
	UpstreamChannelID   uint             `json:"upstream_channel_id"`
	UpstreamChannelName string           `json:"upstream_channel_name"`
	UpstreamType        string           `json:"upstream_type"`
	Key                 connector.APIKey `json:"key"`
	BoundChannelCount   int64            `json:"bound_channel_count"`
}

type downstreamBindingInput struct {
	DownstreamChannelName string `json:"downstream_channel_name"`
	UpstreamChannelID     uint   `json:"upstream_channel_id" binding:"required"`
	UpstreamKeyID         int64  `json:"upstream_key_id" binding:"required"`
	UpstreamKeyName       string `json:"upstream_key_name"`
	UpstreamKeyStatus     string `json:"upstream_key_status"`
	UpstreamKeyGroup      string `json:"upstream_key_group"`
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
		c.JSON(http.StatusOK, gin.H{"data": makeDownstreamOutput(item)})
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
			ExcludedUserIDs: input.ExcludedUserIDs, ExcludedUserIDsSet: true,
			ExcludePeriodConsumed: input.ExcludePeriodConsumed,
			ExcludeTotalBalance:   input.ExcludeTotalBalance,
			ExcludeTotalConsumed:  input.ExcludeTotalConsumed,
		})
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": makeDownstreamOutput(item)})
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
	g.GET("/downstream/channels", func(c *gin.Context) {
		result, err := d.DownstreamSvc.ListChannels(c.Request.Context())
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	g.GET("/downstream/key-options", func(c *gin.Context) {
		channels, err := d.Channels.List()
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		var bindings []storage.DownstreamKeyBinding
		if err := d.DB.Find(&bindings).Error; err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		counts := make(map[[2]int64]int64)
		for _, binding := range bindings {
			counts[[2]int64{int64(binding.UpstreamChannelID), binding.UpstreamKeyID}]++
		}
		options := make([]downstreamKeyOption, 0)
		errorsByChannel := make(map[string]string)
		for _, upstream := range channels {
			const pageSize = 100
			for page := 1; ; page++ {
				result, listErr := d.ChannelSvc.ListAPIKeys(c.Request.Context(), upstream.ID, connector.APIKeyQuery{Page: page, PageSize: pageSize})
				if listErr != nil {
					errorsByChannel[upstream.Name] = listErr.Error()
					break
				}
				for _, key := range result.Items {
					key.Key = ""
					options = append(options, downstreamKeyOption{
						UpstreamChannelID: upstream.ID, UpstreamChannelName: upstream.Name,
						UpstreamType: string(upstream.Type), Key: key,
						BoundChannelCount: counts[[2]int64{int64(upstream.ID), key.ID}],
					})
				}
				if len(result.Items) == 0 || page >= result.Pages || int64(page*pageSize) >= result.Total {
					break
				}
			}
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"items": options, "errors": errorsByChannel}})
	})
	g.PUT("/downstream/channels/:channel_id/binding", func(c *gin.Context) {
		downstreamChannelID, err := strconv.ParseInt(c.Param("channel_id"), 10, 64)
		if err != nil || downstreamChannelID <= 0 {
			fail(c, http.StatusBadRequest, errors.New("下游渠道 ID 无效"))
			return
		}
		var input downstreamBindingInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		upstream, err := d.Channels.FindByID(input.UpstreamChannelID)
		if err != nil {
			fail(c, http.StatusBadRequest, errors.New("上游渠道不存在"))
			return
		}
		plaintext, err := d.ChannelSvc.RevealAPIKey(c.Request.Context(), upstream.ID, input.UpstreamKeyID)
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		key := connector.APIKey{
			ID:        input.UpstreamKeyID,
			Name:      input.UpstreamKeyName,
			Status:    input.UpstreamKeyStatus,
			GroupName: input.UpstreamKeyGroup,
			Group:     input.UpstreamKeyGroup,
		}
		binding, err := d.DownstreamSvc.BindChannel(c.Request.Context(), downstreamChannelID, input.DownstreamChannelName, *upstream, key, plaintext)
		if err != nil {
			var conflict *downstream.KeyBindingConflictError
			if errors.As(err, &conflict) {
				c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "data": conflict.Binding})
				return
			}
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": binding})
	})
	g.DELETE("/downstream/channels/:channel_id/binding", func(c *gin.Context) {
		downstreamChannelID, err := strconv.ParseInt(c.Param("channel_id"), 10, 64)
		if err != nil || downstreamChannelID <= 0 {
			fail(c, http.StatusBadRequest, errors.New("下游渠道 ID 无效"))
			return
		}
		if err := d.DownstreamSvc.UnbindChannel(c.Request.Context(), downstreamChannelID); err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"deleted": true}})
	})
}
