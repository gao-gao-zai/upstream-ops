package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/externalapi"
	"github.com/bejix/upstream-ops/backend/nativedata"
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
	HasAccessToken                       bool     `json:"has_access_token"`
	NativeDataEnabled                    bool     `json:"native_data_enabled"`
	NativeAssociationConfirmationAllowed bool     `json:"native_association_confirmation_allowed"`
	NativeKeyControlAllowed              bool     `json:"native_key_control_allowed"`
	LocalWritesReady                     bool     `json:"local_writes_ready"`
	ChannelControlsReady                 bool     `json:"channel_controls_ready"`
	TemporaryRatioControlsReady          bool     `json:"temporary_ratio_controls_ready"`
	GroupRatioControlsReady              bool     `json:"group_ratio_controls_ready"`
	ExcludedUserIDs                      []string `json:"excluded_user_ids"`
}

func makeDownstreamOutput(item *storage.Downstream, native ...bool) downstreamOutput {
	local := len(native) > 0 && native[0]
	return downstreamOutput{
		Downstream:        *item,
		HasAccessToken:    item.AccessTokenCipher != "",
		NativeDataEnabled: local, LocalWritesReady: !local,
		ExcludedUserIDs: downstream.DecodeExcludedUserIDs(item.ExcludedUserIDs),
	}
}

func nativeDownstreamEnabled(service downstreamService) bool {
	capability, ok := service.(interface{ NativeDataEnabled() bool })
	return ok && capability.NativeDataEnabled()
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

type orphanBindingService interface {
	ListOrphanBindings(context.Context) ([]downstream.OrphanBinding, error)
	UnbindChannelWithVersion(context.Context, int64, string, string) (*downstream.BindingCleanupResult, error)
}

func orphanBindingReadAllowed(c *gin.Context) bool {
	if p := authz.FromContext(c); p != nil {
		return p.Can(authz.PermBindingsManage) && (p.IsSuperAdmin || p.AllChannels) && (p.NativeProvider != "newapi" || p.NewAPIChannelRead)
	}
	client, ok := c.Get(externalAuthorizedClientKey)
	if !ok {
		return false
	}
	authorized, ok := client.(*externalapi.AuthorizedClient)
	return ok && authorized != nil && externalapi.HasScope(authorized.Permissions, externalapi.ScopeBindingsManage)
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
	registerNativePricing(g, d)
	registerNativeTemporaryPricing(g, d)
	registerNativeChannelContext(g, d)
	registerNativeAssociation(g, d)
	registerNativeRelayKey(g, d)
	keyOptionsCache := &downstreamKeyOptionsCache{}
	type localController interface {
		ReadNativeChannelControls(context.Context) ([]nativedata.ControlChannel, error)
		ApplyNativeChannelControls(context.Context, []byte) (*nativedata.ControlResult, error)
		ChannelControlsReady() bool
	}
	g.GET("/downstream/control", func(c *gin.Context) {
		local, ok := d.DownstreamSvc.(localController)
		if !ok || !local.ChannelControlsReady() {
			fail(c, http.StatusConflict, downstream.ErrNativeWriteNotReady)
			return
		}
		items, err := local.ReadNativeChannelControls(c.Request.Context())
		if err != nil {
			fail(c, http.StatusServiceUnavailable, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": items})
	})
	g.PATCH("/downstream/control", func(c *gin.Context) {
		p := authz.FromContext(c)
		if p == nil || p.NativeProvider != "newapi" || !p.NativeVerified {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		local, ok := d.DownstreamSvc.(localController)
		if !ok || !local.ChannelControlsReady() {
			fail(c, http.StatusConflict, downstream.ErrNativeWriteNotReady)
			return
		}
		if c.Request.URL.RawQuery != "" || c.GetHeader("Content-Type") != "application/json" {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 65536))
		if err != nil {
			fail(c, http.StatusBadRequest, errors.New("本地控制请求超出限制"))
			return
		}
		result, err := local.ApplyNativeChannelControls(c.Request.Context(), body)
		if err != nil {
			fail(c, http.StatusConflict, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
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
		output := makeDownstreamOutput(item, nativeDownstreamEnabled(d.DownstreamSvc))
		p := authz.FromContext(c)
		output.NativeAssociationConfirmationAllowed = output.NativeDataEnabled && p != nil && p.NativeProvider == "newapi" && p.NewAPIChannelRead && (p.IsSuperAdmin || p.AllChannels) && p.Can(authz.PermBindingsManage) && p.Can(authz.PermChannelsCredentialsRead)
		if local, ok := d.DownstreamSvc.(nativeRelayKeyService); ok {
			output.NativeKeyControlAllowed = output.NativeAssociationConfirmationAllowed && p.Can(authz.PermChannelsCredentialsWrite) && local.RelayKeyControlsReady()
		}
		if local, ok := d.DownstreamSvc.(localController); ok {
			output.ChannelControlsReady = local.ChannelControlsReady()
		}
		if local, ok := d.DownstreamSvc.(nativePricingService); ok {
			output.GroupRatioControlsReady = local.GroupRatioControlsReady()
		}
		if local, ok := d.DownstreamSvc.(nativeTemporaryPricingService); ok {
			output.TemporaryRatioControlsReady = local.TemporaryRatioControlsReady()
		}
		c.JSON(http.StatusOK, gin.H{"data": output})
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
		c.JSON(http.StatusOK, gin.H{"data": makeDownstreamOutput(item, nativeDownstreamEnabled(d.DownstreamSvc))})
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
		p := authz.FromContext(c)
		if p != nil && p.NativeProvider == "newapi" && !p.IsSuperAdmin && !p.AllChannels && !nativeDownstreamEnabled(d.DownstreamSvc) {
			nativeScopeRequired(c)
			return
		}
		result, err := d.DownstreamSvc.ListChannels(c.Request.Context())
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		if p != nil && p.NativeProvider == "newapi" && !p.IsSuperAdmin && !p.AllChannels {
			visible := make([]downstream.RemoteChannel, 0)
			for _, item := range result {
				if item.ID <= 0 || item.ID > 2147483647 || !slices.Contains(p.NewAPIChannelIDs, int(item.ID)) {
					continue
				}
				visible = append(visible, nativeVisibleDownstreamChannel(item, p))
			}
			result = visible
		}
		if c.Query("include_orphans") == "true" {
			payload := gin.H{"items": result}
			if service, ok := d.DownstreamSvc.(orphanBindingService); ok && orphanBindingReadAllowed(c) {
				orphans, err := service.ListOrphanBindings(c.Request.Context())
				if err != nil {
					fail(c, http.StatusBadGateway, err)
					return
				}
				payload["orphan_bindings"] = orphans
			}
			c.JSON(http.StatusOK, gin.H{"data": payload})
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
					reserved, reserveErr := storage.NewHealth(d.DB).IsProbeKeyReserved(upstream.ID, key.ID)
					if reserveErr != nil {
						cancel()
						fail(c, http.StatusInternalServerError, reserveErr)
						return
					}
					if reserved {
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
		if nativeDownstreamEnabled(d.DownstreamSvc) {
			fail(c, http.StatusConflict, downstream.ErrNativeWriteNotReady)
			return
		}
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
			reserved, err := storage.NewHealth(d.DB).IsProbeKeyReserved(upstream.ID, input.UpstreamKeyID)
			if err != nil {
				fail(c, http.StatusInternalServerError, err)
				return
			}
			if reserved {
				fail(c, http.StatusBadRequest, errors.New("该 API Key 已配置为专用探测 Key，不能绑定业务渠道"))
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
		if service, ok := d.DownstreamSvc.(orphanBindingService); ok {
			p := authz.FromContext(c)
			if p != nil && p.NativeProvider == "newapi" && (!p.Can(authz.PermBindingsManage) || (!p.IsSuperAdmin && !p.AllChannels) || !p.NewAPIChannelRead || !p.NativeVerified) {
				fail(c, http.StatusForbidden, errors.New("清理孤立绑定需要完整渠道读取、绑定管理权限和安全验证"))
				return
			}
			var input struct {
				ExpectedVersion string `json:"expected_version"`
			}
			if c.Request.Body != nil && c.Request.ContentLength != 0 {
				decoder := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 4096))
				decoder.DisallowUnknownFields()
				if decoder.Decode(&input) != nil || decoder.Decode(&struct{}{}) != io.EOF {
					fail(c, http.StatusBadRequest, errors.New("清理确认参数无效"))
					return
				}
			}
			if input.ExpectedVersion != "" && !orphanBindingReadAllowed(c) {
				fail(c, http.StatusForbidden, errors.New("清理孤立绑定需要完整渠道范围和绑定管理权限"))
				return
			}
			actor := "system"
			if p != nil {
				actor = p.Username
			} else if client, ok := c.Get(externalAuthorizedClientKey); ok {
				if authorized, ok := client.(*externalapi.AuthorizedClient); ok && authorized != nil && authorized.Client != nil {
					actor = "external-api:" + strconv.FormatUint(uint64(authorized.Client.ID), 10)
				}
			}
			result, err := service.UnbindChannelWithVersion(c.Request.Context(), downstreamChannelID, input.ExpectedVersion, actor)
			if err != nil {
				status := http.StatusBadGateway
				if errors.Is(err, storage.ErrKeyBindingChanged) || errors.Is(err, downstream.ErrNativeWriteNotReady) {
					status = http.StatusConflict
				}
				fail(c, status, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"data": result})
			return
		}
		if err := d.DownstreamSvc.UnbindChannel(c.Request.Context(), downstreamChannelID); err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"deleted": true}})
	})
}
