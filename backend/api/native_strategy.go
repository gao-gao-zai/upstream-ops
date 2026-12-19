package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/strategy"
	"github.com/gin-gonic/gin"
)

type nativeStrategyService interface {
	PrepareNativeExecution(context.Context, uint, uint, string) (*strategy.NativeStrategyCommand, error)
	PrepareNativeOverride(context.Context, uint, uint, string) (*strategy.NativeStrategyCommand, error)
	ExecuteNative(context.Context, uint, uint, string, []byte, bool) (*strategy.ExecutionDetail, error)
	ExecuteNativeOverride(context.Context, uint, uint, string, []byte, bool) (*strategy.ExecutionDetail, error)
}

type nativeAutomationService interface {
	NativeAutomation(context.Context) (*strategy.NativeAutomationView, error)
	ConfigureNativeAutomation(context.Context, []byte) (*strategy.NativeAutomationView, error)
}

type nativePricingAutomationService interface {
	NativePricingAutomation(context.Context) (*strategy.NativeAutomationView, error)
	ConfigureNativePricingAutomation(context.Context, []byte) (*strategy.NativeAutomationView, error)
}

func nativeAutomationRequest(c *gin.Context, d *Deps, write bool, pricingMode ...bool) {
	pricing := len(pricingMode) == 1 && pricingMode[0]
	p := authz.FromContext(c)
	if p == nil || p.NativeProvider != "newapi" || !p.NewAPIChannelRead || (!p.IsSuperAdmin && !p.AllChannels) || (write && !p.NativeVerified) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	local, ok := d.StrategySvc.(nativeAutomationService)
	if !ok {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	if pricing && write && (!p.IsSuperAdmin || !p.Can(authz.PermDownstreamManage) || !p.Can(authz.PermStrategyExecute)) {
		c.AbortWithStatus(403)
		return
	}
	read, configure := local.NativeAutomation, local.ConfigureNativeAutomation
	if pricing {
		priced, ok := d.StrategySvc.(nativePricingAutomationService)
		if !ok {
			c.AbortWithStatus(404)
			return
		}
		read, configure = priced.NativePricingAutomation, priced.ConfigureNativePricingAutomation
	}
	if c.Request.URL.RawQuery != "" {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	if !write {
		value, err := read(c.Request.Context())
		if err != nil {
			fail(c, 503, err)
			return
		}
		nativeAutomationForPrincipal(c, value, pricing)
		c.JSON(200, gin.H{"data": value})
		return
	}
	if c.GetHeader("Content-Type") != "application/json" {
		c.AbortWithStatus(400)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 32768))
	if err != nil {
		fail(c, 400, errors.New("自动路由授权内容无效"))
		return
	}
	value, err := configure(c.Request.Context(), body)
	if err != nil {
		fail(c, 409, err)
		return
	}
	nativeAutomationForPrincipal(c, value, pricing)
	c.JSON(200, gin.H{"data": value})
}

func nativeAutomationForPrincipal(c *gin.Context, value *strategy.NativeAutomationView, pricingMode ...bool) {
	if value == nil {
		return
	}
	p := authz.FromContext(c)
	value.CanAuthorize = p != nil && p.NativeProvider == "newapi" && p.NewAPIChannelRead && (p.IsSuperAdmin || p.AllChannels) && p.Can(authz.PermStrategyManage) && p.Can(authz.PermStrategyExecute)
	if len(pricingMode) == 1 && pricingMode[0] {
		value.CanAuthorize = value.CanAuthorize && p.IsSuperAdmin && p.Can(authz.PermDownstreamManage)
	}
}

func registerNativeStrategy(g *gin.RouterGroup, d *Deps) {
	if g.BasePath() != "/api" {
		return
	}
	g.GET("/strategy/automation-status", func(c *gin.Context) { nativeAutomationStatusRequest(c, d) })
	g.GET("/strategy/native-pricing-automation", func(c *gin.Context) { nativeAutomationRequest(c, d, false, true) })
	g.POST("/strategy/native-pricing-automation", func(c *gin.Context) { nativeAutomationRequest(c, d, true, true) })
	g.GET("/strategy/native-automation", func(c *gin.Context) { nativeAutomationRequest(c, d, false) })
	g.POST("/strategy/native-automation", func(c *gin.Context) { nativeAutomationRequest(c, d, true) })
	g.GET("/strategy/plans/:id/native-command", func(c *gin.Context) { nativeStrategyRequest(c, d, false, false) })
	g.GET("/strategy/plans/:id/native-override-command", func(c *gin.Context) { nativeStrategyRequest(c, d, false, false) })
	g.POST("/strategy/plans/:id/native-override-execute", func(c *gin.Context) { nativeStrategyRequest(c, d, true, false) })
	g.POST("/strategy/plans/:id/native-override-recover", func(c *gin.Context) { nativeStrategyRequest(c, d, true, true) })
	g.POST("/strategy/plans/:id/native-pricing-override-execute", func(c *gin.Context) { nativeStrategyRequest(c, d, true, false) })
	g.POST("/strategy/plans/:id/native-pricing-override-recover", func(c *gin.Context) { nativeStrategyRequest(c, d, true, true) })
	g.POST("/strategy/plans/:id/native-execute", func(c *gin.Context) { nativeStrategyRequest(c, d, true, false) })
	g.POST("/strategy/plans/:id/native-recover", func(c *gin.Context) { nativeStrategyRequest(c, d, true, true) })
	g.POST("/strategy/plans/:id/native-pricing-execute", func(c *gin.Context) { nativeStrategyRequest(c, d, true, false) })
	g.POST("/strategy/plans/:id/native-pricing-recover", func(c *gin.Context) { nativeStrategyRequest(c, d, true, true) })
}

func nativeStrategyRequest(c *gin.Context, d *Deps, write, recovery bool) {
	p := authz.FromContext(c)
	if p == nil || p.NativeProvider != "newapi" || !p.NewAPIChannelRead || (write && !p.NativeVerified) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	local, ok := d.StrategySvc.(nativeStrategyService)
	if !ok {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	id, valid := strategyID(c)
	if !valid {
		return
	}
	if strconv.FormatUint(uint64(id), 10) != c.Param("id") {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	// Query parameters are included in the host's operation proof. Only one
	// optional, canonical action ID is accepted, never actor or override flags.
	query, err := url.ParseQuery(c.Request.URL.RawQuery)
	if err != nil {
		fail(c, http.StatusBadRequest, errors.New("策略命令查询无效"))
		return
	}
	var actionID uint64
	if len(query) > 0 {
		values, exists := query["action_id"]
		if len(query) != 1 || !exists || len(values) != 1 {
			err = errors.New("策略命令查询无效")
		} else {
			actionID, err = strconv.ParseUint(values[0], 10, 64)
			if err == nil && (actionID == 0 || strconv.FormatUint(actionID, 10) != values[0]) {
				err = errors.New("动作 ID 无效")
			}
		}
	}
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	override := strings.Contains(c.FullPath(), "override")
	if override && actionID == 0 {
		fail(c, http.StatusBadRequest, errors.New("人工覆盖必须选择一个策略组"))
		return
	}
	if !write {
		prepare := local.PrepareNativeExecution
		if override {
			prepare = local.PrepareNativeOverride
		}
		value, err := prepare(c.Request.Context(), id, uint(actionID), sessionActor(c))
		if err != nil {
			fail(c, http.StatusConflict, err)
			return
		}
		if value.Pricing && (!p.IsSuperAdmin || !p.Can(authz.PermDownstreamManage)) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		if nativeScopedPrincipal(c) != nil && !nativeRoutingScopeAllows(p.NewAPIChannelIDs, value.Body) {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "完整联动策略组包含未授权渠道或全局收费调整"})
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
		return
	}
	if c.GetHeader("Content-Type") != "application/json" {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, 65536))
	if err != nil {
		fail(c, http.StatusBadRequest, errors.New("策略命令过大或无法读取"))
		return
	}
	var command struct {
		GroupRatios any `json:"group_ratios"`
	}
	hostBody := body
	if override {
		var envelope struct {
			Command json.RawMessage `json:"command"`
		}
		if json.Unmarshal(body, &envelope) != nil || envelope.Command == nil {
			c.AbortWithStatus(400)
			return
		}
		hostBody = envelope.Command
	}
	if json.Unmarshal(hostBody, &command) != nil {
		c.AbortWithStatus(400)
		return
	}
	pricing := strings.Contains(c.FullPath(), "/native-pricing-")
	if pricing != (command.GroupRatios != nil) || (pricing && (!p.IsSuperAdmin || !p.Can(authz.PermDownstreamManage))) {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if nativeScopedPrincipal(c) != nil && !nativeRoutingScopeAllows(p.NewAPIChannelIDs, string(hostBody)) {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "完整联动策略组包含未授权渠道或全局收费调整"})
		return
	}
	execute := local.ExecuteNative
	if override {
		execute = local.ExecuteNativeOverride
	}
	value, err := execute(c.Request.Context(), id, uint(actionID), sessionActor(c), body, recovery)
	if err != nil {
		fail(c, http.StatusConflict, err)
		return
	}
	if nativeScopedPrincipal(c) != nil && value != nil {
		copy := *value
		copy.ErrorMessage = ""
		// A recovered receipt can belong to a shared plan. Its steps are
		// available only through the independently scoped execution reader.
		copy.Steps = nil
		value = &copy
	}
	c.JSON(http.StatusOK, gin.H{"data": value})
}
