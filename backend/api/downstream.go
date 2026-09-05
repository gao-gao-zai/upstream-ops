package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

var downstreamKeyOptionsChannelTimeout = 10 * time.Second

const downstreamKeyOptionsCacheTTL = 15 * time.Second

type downstreamKeyOptionsCache struct {
	mu        sync.Mutex
	expiresAt time.Time
	payload   any
}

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
	ExcludeMargin         bool     `json:"exclude_margin"`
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
}

type downstreamRatioOverrideInput struct {
	Ratio        *float64 `json:"ratio"`
	Mode         string   `json:"mode"`
	CurrentRatio float64  `json:"current_ratio"`
}

type temporaryGroupRatioInput struct {
	Ratio           float64    `json:"ratio"`
	MarginThreshold *float64   `json:"margin_threshold"`
	ExpiresAt       *time.Time `json:"expires_at"`
}

func registerDownstream(g *gin.RouterGroup, d *Deps) {
	keyOptionsCache := &downstreamKeyOptionsCache{}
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
			ExcludeMargin:         input.ExcludeMargin,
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
	g.GET("/downstream/temporary-group-ratios", func(c *gin.Context) {
		result, err := d.DownstreamSvc.ListTemporaryGroupRatios()
		if errors.Is(err, gorm.ErrRecordNotFound) {
			result = []storage.TemporaryGroupRatio{}
			err = nil
		}
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	g.PUT("/downstream/groups/:group/temporary-ratio", func(c *gin.Context) {
		var input temporaryGroupRatioInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		result, err := d.DownstreamSvc.ApplyTemporaryGroupRatio(c.Request.Context(), c.Param("group"), downstream.TemporaryGroupRatioInput{
			Ratio: input.Ratio, MarginThreshold: input.MarginThreshold, ExpiresAt: input.ExpiresAt,
		})
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	g.DELETE("/downstream/groups/:group/temporary-ratio", func(c *gin.Context) {
		result, err := d.DownstreamSvc.CancelTemporaryGroupRatio(c.Request.Context(), c.Param("group"))
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	g.GET("/downstream/key-options", func(c *gin.Context) {
		keyOptionsCache.mu.Lock()
		defer keyOptionsCache.mu.Unlock()
		if keyOptionsCache.payload != nil && time.Now().Before(keyOptionsCache.expiresAt) {
			c.JSON(http.StatusOK, keyOptionsCache.payload)
			return
		}
		channels, err := d.Channels.List()
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		var bindings []storage.DownstreamKeyBinding
		bindingQuery := d.DB
		if d.DownstreamSvc != nil {
			if item, getErr := d.DownstreamSvc.Get(); getErr == nil {
				bindingQuery = bindingQuery.Where("downstream_id = ?", item.ID)
			} else if !errors.Is(getErr, gorm.ErrRecordNotFound) {
				fail(c, http.StatusInternalServerError, getErr)
				return
			}
		}
		if err := bindingQuery.Find(&bindings).Error; err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		counts := make(map[[2]int64]int64)
		for _, binding := range bindings {
			counts[[2]int64{int64(binding.UpstreamChannelID), binding.UpstreamKeyID}]++
		}
		var probeOnlyPlans []storage.HealthProbePlan
		if err := d.DB.
			Select("upstream_channel_id", "upstream_key_id").
			Where("probe_only = ?", true).
			Find(&probeOnlyPlans).Error; err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		probeOnlyKeys := make(map[[2]int64]struct{}, len(probeOnlyPlans))
		for _, plan := range probeOnlyPlans {
			probeOnlyKeys[[2]int64{int64(plan.UpstreamChannelID), plan.UpstreamKeyID}] = struct{}{}
		}
		options := make([]downstreamKeyOption, 0)
		errorsByChannel := make(map[string]string)
		for _, upstream := range channels {
			const pageSize = 100
			channelCtx, cancel := context.WithTimeout(c.Request.Context(), downstreamKeyOptionsChannelTimeout)
			for page := 1; ; page++ {
				result, listErr := d.ChannelSvc.ListAPIKeys(channelCtx, upstream.ID, connector.APIKeyQuery{Page: page, PageSize: pageSize})
				if listErr != nil {
					errorsByChannel[upstream.Name] = listErr.Error()
					break
				}
				metadata := make([]storage.KeyBindingMetadata, 0, len(result.Items))
				for _, key := range result.Items {
					group := strings.TrimSpace(key.GroupName)
					if group == "" {
						group = strings.TrimSpace(key.Group)
					}
					metadata = append(metadata, storage.KeyBindingMetadata{
						KeyID: key.ID, KeyName: key.Name, KeyStatus: key.Status,
						GroupID: key.GroupID, GroupName: group, GroupDescription: key.GroupDescription, GroupRatio: key.GroupRatio,
					})
					keyRef := [2]int64{int64(upstream.ID), key.ID}
					if _, probeOnly := probeOnlyKeys[keyRef]; probeOnly {
						continue
					}
					key.Key = ""
					options = append(options, downstreamKeyOption{
						UpstreamChannelID: upstream.ID, UpstreamChannelName: upstream.Name,
						UpstreamType: string(upstream.Type), Key: key,
						BoundChannelCount: counts[keyRef],
					})
				}
				if d.Rates != nil {
					if syncErr := d.Rates.SyncKeyBindingMetadata(upstream.ID, metadata); syncErr != nil {
						errorsByChannel[upstream.Name] = syncErr.Error()
						break
					}
				}
				if len(result.Items) == 0 || page >= result.Pages || int64(page*pageSize) >= result.Total {
					break
				}
			}
			cancel()
		}
		payload := gin.H{"data": gin.H{"items": options, "errors": errorsByChannel}}
		keyOptionsCache.payload = payload
		keyOptionsCache.expiresAt = time.Now().Add(downstreamKeyOptionsCacheTTL)
		c.JSON(http.StatusOK, payload)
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
		key, err := d.ChannelSvc.FindAPIKey(c.Request.Context(), upstream.ID, input.UpstreamKeyID)
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		if d.DB != nil {
			var probePlan storage.HealthProbePlan
			err := d.DB.Where("probe_only = ? AND upstream_channel_id = ? AND upstream_key_id = ?", true, upstream.ID, input.UpstreamKeyID).
				First(&probePlan).Error
			if err == nil {
				fail(c, http.StatusBadRequest, errors.New("该 API Key 已配置为专用探测 Key，不能绑定业务渠道"))
				return
			}
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				fail(c, http.StatusInternalServerError, err)
				return
			}
		}
		plaintext, err := d.ChannelSvc.RevealAPIKey(c.Request.Context(), upstream.ID, input.UpstreamKeyID)
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		binding, err := d.DownstreamSvc.BindChannel(c.Request.Context(), downstreamChannelID, input.DownstreamChannelName, *upstream, *key, plaintext)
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
	g.PUT("/downstream/channels/:channel_id/ratio-override", func(c *gin.Context) {
		downstreamChannelID, err := strconv.ParseInt(c.Param("channel_id"), 10, 64)
		if err != nil || downstreamChannelID <= 0 {
			fail(c, http.StatusBadRequest, errors.New("下游渠道 ID 无效"))
			return
		}
		var input downstreamRatioOverrideInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		binding, err := d.DownstreamSvc.SetBindingRatioOverride(downstreamChannelID, input.Ratio, input.Mode, input.CurrentRatio)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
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
