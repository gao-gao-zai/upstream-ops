package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

const managedHealthContextKey = "health.managed"

// ManagedHealthHandler is served exclusively on a private, owner-only Unix
// socket. NewAPI authenticates its users and projects their permitted groups.
// Never mount this handler on the administrative or external HTTP servers.
func ManagedHealthHandler(d *Deps) http.Handler {
	r := gin.New()
	r.Use(gin.Recovery(), func(c *gin.Context) {
		if c.FullPath() == "/v1/agent/:operation/:id" && c.Request.Method == http.MethodPost {
			c.Next()
			return
		}
		if c.Request.Method != http.MethodGet {
			c.AbortWithStatus(http.StatusNotFound)
			return
		}
		switch c.FullPath() {
		case "/v1/health/overview", "/v1/health/channels/:id/trend",
			"/v1/health/channels/:id/observations", "/v1/health/channels/:id/transitions":
			c.Set(managedHealthContextKey, true)
			c.Next()
		default:
			c.AbortWithStatus(http.StatusNotFound)
		}
	})
	// Reuse the original response contracts. The default-deny guard excludes
	// every write, settings/sync endpoint and future route from this listener.
	registerHealth(r.Group("/v1"), d)
	registerAgentOps(r, d)
	return r
}

// This projection is only reachable through the private listener. Its namespace
// comes from AttachNative's verified downstream identity, never request input.
func managedHealthOpsOverview(c *gin.Context, d *Deps, start, end time.Time) {
	if managed, _ := c.Get(managedHealthContextKey); managed != true || c.Query("projection") != "ops_channels_v1" {
		c.AbortWithStatus(http.StatusNotFound)
		return
	}
	source, ok := d.DownstreamSvc.(interface {
		NativeDownstreamID() uint
		NativeDataEnabled() bool
	})
	if !ok || !source.NativeDataEnabled() || source.NativeDownstreamID() == 0 {
		fail(c, http.StatusServiceUnavailable, errors.New("managed native health namespace unavailable"))
		return
	}
	channelIDs := make([]int64, 0)
	for raw := range strings.SplitSeq(c.Query("channel_ids"), ",") {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || slices.Contains(channelIDs, id) || len(channelIDs) >= 2000 {
			fail(c, http.StatusBadRequest, errors.New("invalid managed health channel IDs"))
			return
		}
		channelIDs = append(channelIDs, id)
	}
	if end.Sub(start) > 24*time.Hour {
		fail(c, http.StatusBadRequest, errors.New("managed health window exceeds 24 hours"))
		return
	}
	scope := storage.NativeReadScope{DownstreamID: source.NativeDownstreamID(), GatewayIDs: channelIDs}
	if raw := c.Query("all_upstreams"); raw != "" {
		all, err := strconv.ParseBool(raw)
		if err != nil {
			fail(c, http.StatusBadRequest, errors.New("invalid managed health account scope"))
			return
		}
		scope.AllUpstreams = all
	}
	if raw := c.Query("upstream_ids"); raw != "" {
		for value := range strings.SplitSeq(raw, ",") {
			id, err := strconv.ParseUint(value, 10, 32)
			if err != nil || id == 0 || slices.Contains(scope.UpstreamIDs, uint(id)) || len(scope.UpstreamIDs) >= 2000 {
				fail(c, http.StatusBadRequest, errors.New("invalid managed health account IDs"))
				return
			}
			scope.UpstreamIDs = append(scope.UpstreamIDs, uint(id))
		}
	}
	reader, ok := d.HealthSvc.(interface {
		OpsChannels(context.Context, storage.NativeReadScope, time.Time, time.Time) (*health.OpsChannelsOverview, error)
	})
	if !ok {
		fail(c, http.StatusServiceUnavailable, errors.New("managed health projection unavailable"))
		return
	}
	result, err := reader.OpsChannels(c.Request.Context(), scope, start, end)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	channels := make([]gin.H, 0, len(channelIDs))
	for _, channel := range result.Channels {
		if channel.Target.DownstreamID == source.NativeDownstreamID() && slices.Contains(channelIDs, channel.Target.DownstreamChannelID) {
			channels = append(channels, gin.H{
				"target": gin.H{
					"id": channel.Target.ID, "downstream_id": channel.Target.DownstreamID, "downstream_channel_id": channel.Target.DownstreamChannelID,
					"upstream_channel_id": channel.Target.UpstreamChannelID, "retired_at": channel.Target.RetiredAt,
					"last_collected_at": channel.Target.LastCollectedAt, "stale_after_seconds": channel.Target.StaleAfterSeconds,
				},
				"state": channel.State, "state_available": scope.AllUpstreams, "observed_at": channel.ObservedAt,
				"metrics":         gin.H{"downstream_count": channel.Metrics.DownstreamCount, "upstream_count": channel.Metrics.UpstreamCount},
				"request_metrics": channel.RequestMetrics, "missing_from_inventory": channel.MissingFromInventory,
			})
		}
	}
	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{"data": gin.H{
		"schema_version": 1, "source": "managed_native", "downstream_id": source.NativeDownstreamID(),
		"start": start, "end": end, "channels": channels, "scan_capped": result.ScanCapped,
	}})
}
