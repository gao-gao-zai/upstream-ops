package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/bejix/upstream-ops/backend/authz"
	"github.com/bejix/upstream-ops/backend/downstream"
	"github.com/bejix/upstream-ops/backend/eventbus"
	healthservice "github.com/bejix/upstream-ops/backend/health"
	marginservice "github.com/bejix/upstream-ops/backend/margin"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const nativeReadDepsKey = "native.read.deps"
const nativeReadScopeKey = "native.read.scope"

func currentNativeInventory(ctx context.Context, d *Deps) (*downstream.NativeInventory, error) {
	source, ok := d.DownstreamSvc.(interface {
		NativeInventory(context.Context) (*downstream.NativeInventory, error)
	})
	if !ok {
		return nil, nil
	}
	return source.NativeInventory(ctx)
}

func currentNativeRates(ctx context.Context, d *Deps) (*storage.Rates, error) {
	inventory, err := currentNativeInventory(ctx, d)
	if err != nil {
		return nil, err
	}
	if inventory == nil {
		return d.Rates, nil
	}
	ids := make([]int64, 0, len(inventory.Channels))
	for _, channel := range inventory.Channels {
		ids = append(ids, channel.ID)
	}
	return d.Rates.WithCurrentChannels(inventory.DownstreamID, ids), nil
}

func nativeReadDeps(c *gin.Context, original *Deps) *Deps {
	if value, ok := c.Get(nativeReadDepsKey); ok {
		return value.(*Deps)
	}
	return original
}

// Clones only readers for the current request. Background collectors and
// write handlers continue to use the original dependencies and permissions.
func nativeScopedReads(d *Deps) gin.HandlerFunc {
	return func(c *gin.Context) {
		p := nativeScopedPrincipal(c)
		path := c.FullPath()
		if p == nil || c.Request.Method != http.MethodGet || strings.HasSuffix(path, "/native-command") || !(strings.HasPrefix(path, "/api/health/") || strings.HasPrefix(path, "/api/dashboard/") || strings.HasPrefix(path, "/api/downstream/margins/") || strings.HasPrefix(path, "/api/events") || strings.HasPrefix(path, "/api/strategy/") || path == "/api/rate-groups" || path == "/api/rate-changes") {
			c.Next()
			return
		}
		c.Header("Cache-Control", "no-store")
		if d.DB == nil {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "渠道范围暂不可用"})
			return
		}
		scope := storage.NativeReadScope{UpstreamIDs: p.ChannelIDs}
		var down storage.Downstream
		var downstreamID uint
		if source, ok := d.DownstreamSvc.(interface{ NativeDownstreamID() uint }); ok {
			downstreamID = source.NativeDownstreamID()
		}
		err := gorm.ErrRecordNotFound
		if downstreamID != 0 {
			err = d.DB.WithContext(c.Request.Context()).First(&down, downstreamID).Error
		}
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "渠道范围暂不可用"})
			return
		}
		if err == nil && p.NewAPIChannelRead {
			scope.DownstreamID = down.ID
			for _, id := range p.NewAPIChannelIDs {
				scope.GatewayIDs = append(scope.GatewayIDs, int64(id))
			}
		}
		copy := *d
		if strings.HasPrefix(path, "/api/health/channels/") {
			id, err := strconv.ParseUint(c.Param("id"), 10, 32)
			if err != nil || id == 0 {
				c.AbortWithStatus(http.StatusBadRequest)
				return
			}
			_, err = storage.NewHealth(d.DB.WithContext(c.Request.Context())).WithNativeReadScope(scope).FindTarget(uint(id))
			if errors.Is(err, gorm.ErrRecordNotFound) {
				c.AbortWithStatusJSON(404, gin.H{"error": "健康目标不存在"})
				return
			}
			if err != nil {
				c.AbortWithStatusJSON(503, gin.H{"error": "健康目标暂不可用"})
				return
			}
		}
		if d.StrategySvc != nil {
			copy.StrategySvc = &nativeStrategyReader{strategyService: d.StrategySvc, db: d.DB.WithContext(c.Request.Context()), scope: scope}
		}
		if d.Rates != nil {
			copy.Rates = d.Rates.WithNativeReadScope(scope)
		}
		if reader, ok := d.HealthSvc.(interface {
			ReadScoped(storage.NativeReadScope) *healthservice.Service
		}); ok {
			copy.HealthSvc = reader.ReadScoped(scope)
		} else if strings.HasPrefix(path, "/api/health/") {
			nativeScopeRequired(c)
			return
		}
		if reader, ok := d.MarginSvc.(interface {
			ReadScoped(storage.NativeReadScope) *marginservice.Service
		}); ok {
			copy.MarginSvc = reader.ReadScoped(scope)
		} else if strings.HasPrefix(path, "/api/downstream/margins/") {
			nativeScopeRequired(c)
			return
		}
		c.Set(nativeReadScopeKey, scope)
		c.Set(nativeReadDepsKey, &copy)
		c.Next()
	}
}

func nativeEventChannelAllowed(p *authz.Principal, aggregateType, aggregateID string) bool {
	if p == nil || p.NativeProvider != "newapi" || p.IsSuperAdmin || p.AllChannels {
		return true
	}
	switch aggregateType {
	case "channel":
		for _, id := range p.ChannelIDs {
			if aggregateID == strconv.FormatUint(uint64(id), 10) {
				return true
			}
		}
	case "downstream_channel":
		if !p.NewAPIChannelRead {
			return false
		}
		for _, id := range p.NewAPIChannelIDs {
			if aggregateID == strconv.Itoa(id) {
				return true
			}
		}
	}
	return false
}

func nativeEventVisible(c *gin.Context, event eventbus.Event) bool {
	p := nativeScopedPrincipal(c)
	if p == nil {
		return true
	}
	if !nativeEventChannelAllowed(p, event.AggregateType, event.AggregateID) {
		return false
	}
	if event.AggregateType == "channel" {
		return true
	}
	value, exists := c.Get(nativeReadScopeKey)
	if !exists || event.Type != "health.channel.state_changed" || event.Source != "health" {
		return false
	}
	scope := value.(storage.NativeReadScope)
	down := fmt.Sprint(event.Data["downstream_id"])
	upstream := fmt.Sprint(event.Data["upstream_channel_id"])
	if scope.DownstreamID == 0 || down != strconv.FormatUint(uint64(scope.DownstreamID), 10) {
		return false
	}
	if upstream == "0" {
		return true
	}
	for _, id := range scope.UpstreamIDs {
		if upstream == strconv.FormatUint(uint64(id), 10) {
			return true
		}
	}
	return false
}
