package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/authz"
	strategyservice "github.com/bejix/upstream-ops/backend/strategy"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func registerStrategy(g *gin.RouterGroup, d *Deps) {
	if d.StrategySvc == nil {
		return
	}
	registerNativeStrategy(g, d)
	g.GET("/strategy/overview", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		value, err := d.StrategySvc.Overview()
		if value != nil {
			nativeAutomationForPrincipal(c, value.NativeAutomation)
			nativeAutomationForPrincipal(c, value.NativePricingAutomation, true)
			p := authz.FromContext(c)
			value.NativePricingAllowed = value.NativePricingReady && p != nil && p.NativeProvider == "newapi" && p.IsSuperAdmin && p.Can(authz.PermStrategyExecute) && p.Can(authz.PermDownstreamManage)
		}
		strategyResponse(c, value, err)
	})
	g.GET("/strategy/policy", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		value, err := d.StrategySvc.Policy()
		strategyResponse(c, value, err)
	})
	g.PUT("/strategy/policy", func(c *gin.Context) {
		var input strategyservice.PolicyUpdate
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		value, err := d.StrategySvc.UpdatePolicy(input)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
	})
	g.POST("/strategy/evaluate", func(c *gin.Context) {
		value, err := d.StrategySvc.Evaluate(c.Request.Context(), "manual")
		if err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
	})
	g.GET("/strategy/plans", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
		value, err := d.StrategySvc.ListPlans(limit)
		strategyResponse(c, value, err)
	})
	g.GET("/strategy/plans/:id", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		id, ok := strategyID(c)
		if !ok {
			return
		}
		value, err := d.StrategySvc.Plan(id)
		strategyResponse(c, value, err)
	})
	g.POST("/strategy/plans/:id/approve", func(c *gin.Context) {
		id, ok := strategyID(c)
		if !ok {
			return
		}
		var input struct {
			Actor string `json:"actor"`
		}
		_ = c.ShouldBindJSON(&input)
		// Actor 一律取会话身份；body 里的 actor 仅作兼容忽略，防伪造。
		value, err := d.StrategySvc.Approve(id, sessionActor(c))
		strategyResponse(c, value, err)
	})
	g.POST("/strategy/plans/:id/reject", func(c *gin.Context) {
		id, ok := strategyID(c)
		if !ok {
			return
		}
		var input struct {
			Reason string `json:"reason"`
		}
		_ = c.ShouldBindJSON(&input)
		if err := d.StrategySvc.Reject(id, strings.TrimSpace(input.Reason)); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"rejected": true}})
	})
	g.POST("/strategy/plans/:id/execute", func(c *gin.Context) {
		id, ok := strategyID(c)
		if !ok {
			return
		}
		var input struct {
			Actor string `json:"actor"`
		}
		_ = c.ShouldBindJSON(&input)
		value, err := d.StrategySvc.Execute(c.Request.Context(), id, sessionActor(c))
		if err != nil {
			fail(c, http.StatusConflict, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
	})
	g.POST("/strategy/plans/:id/actions/:action_id/execute", func(c *gin.Context) {
		id, ok := strategyID(c)
		if !ok {
			return
		}
		actionValue, err := strconv.ParseUint(c.Param("action_id"), 10, 64)
		if err != nil || actionValue == 0 {
			fail(c, http.StatusBadRequest, errors.New("动作 ID 无效"))
			return
		}
		var input struct {
			Actor string `json:"actor"`
		}
		_ = c.ShouldBindJSON(&input)
		value, err := d.StrategySvc.ExecuteAction(c.Request.Context(), id, uint(actionValue), sessionActor(c))
		if err != nil {
			fail(c, http.StatusConflict, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
	})
	g.POST("/strategy/plans/:id/actions/:action_id/confirm-execute", func(c *gin.Context) {
		id, ok := strategyID(c)
		if !ok {
			return
		}
		actionValue, err := strconv.ParseUint(c.Param("action_id"), 10, 64)
		if err != nil || actionValue == 0 {
			fail(c, http.StatusBadRequest, errors.New("动作 ID 无效"))
			return
		}
		var input struct {
			Actor  string `json:"actor"`
			Reason string `json:"reason"`
		}
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		value, err := d.StrategySvc.ConfirmAndExecuteAction(
			c.Request.Context(),
			id,
			uint(actionValue),
			sessionActor(c),
			strings.TrimSpace(input.Reason),
		)
		if err != nil {
			fail(c, http.StatusConflict, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": value})
	})
	g.GET("/strategy/executions", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))
		value, err := d.StrategySvc.ListExecutions(limit)
		strategyResponse(c, value, err)
	})
	g.GET("/strategy/executions/:id", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		id, ok := strategyID(c)
		if !ok {
			return
		}
		value, err := d.StrategySvc.Execution(id)
		strategyResponse(c, value, err)
	})
}

func strategyID(c *gin.Context) (uint, bool) {
	value, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || value == 0 {
		fail(c, http.StatusBadRequest, errors.New("ID 无效"))
		return 0, false
	}
	return uint(value), true
}

// sessionActor 从已认证 Principal 派生操作人。策略执行审计依赖它，
// 绝不能信任请求体里的 actor 字段（可伪造）。鉴权关闭时是匿名超管
// （"anonymous"），与旧行为一致。
func sessionActor(c *gin.Context) string {
	if principal := authz.FromContext(c); principal != nil {
		return principal.Username
	}
	return "anonymous"
}

func strategyResponse(c *gin.Context, value any, err error) {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		fail(c, http.StatusNotFound, errors.New("记录不存在"))
		return
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": value})
}
