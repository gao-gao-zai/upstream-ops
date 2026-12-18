package api

import (
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
)

const (
	dashboardSummaryCacheTTL = 3 * time.Second
	dashboardTrendCacheTTL   = 10 * time.Second
	maxDashboardTrendDays    = 365
)

type dashboardSummaryCache struct {
	mu        sync.Mutex
	expiresAt time.Time
	payload   any
}

type dashboardTrendCacheEntry struct {
	expiresAt time.Time
	payload   any
}

type dashboardTrendCache struct {
	mu      sync.RWMutex
	entries map[int]dashboardTrendCacheEntry
}

// registerDashboard 提供首页所需聚合视图。
func registerDashboard(g *gin.RouterGroup, d *Deps) {
	summaryCache := &dashboardSummaryCache{}
	trendCache := &dashboardTrendCache{entries: make(map[int]dashboardTrendCacheEntry)}
	g.GET("/dashboard/summary", func(c *gin.Context) { dashboardSummary(c, d, summaryCache) })
	g.GET("/dashboard/balance-trend", func(c *gin.Context) { dashboardBalanceTrend(c, trendCache, d) })
	g.GET("/dashboard/cost-trend", func(c *gin.Context) { dashboardCostTrend(c, trendCache, d) })
}

type dashboardLowest struct {
	ChannelID uint     `json:"channel_id"`
	Name      string   `json:"name"`
	Balance   *float64 `json:"balance"`
}

type dashboardChannelStat struct {
	ID             uint     `json:"id"`
	Name           string   `json:"name"`
	Type           string   `json:"type"`
	MonitorEnabled bool     `json:"monitor_enabled"`
	LastBalance    *float64 `json:"last_balance,omitempty"`
	TodayCost      *float64 `json:"today_cost,omitempty"`
	TotalCost      *float64 `json:"total_cost,omitempty"`
	LastError      string   `json:"last_error,omitempty"`
}

func dashboardSummary(c *gin.Context, d *Deps, cache *dashboardSummaryCache) {
	d = nativeReadDeps(c, d)
	if nativeScopedPrincipal(c) != nil {
		cache = &dashboardSummaryCache{}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()

	if cache.payload != nil && time.Now().Before(cache.expiresAt) {
		c.JSON(http.StatusOK, cache.payload)
		return
	}

	var channels []storage.Channel
	var err error
	if p := nativeScopedPrincipal(c); p != nil {
		channels, _, err = d.Channels.ListScopedPage(p.ChannelIDs, 1, -1)
	} else {
		channels, err = d.Channels.List()
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	stats := make([]dashboardChannelStat, 0, len(channels))
	var totalBalance float64
	var todayTotalCost float64
	var totalCost float64
	var lowest *dashboardLowest
	var activeCount, failedCount int

	for _, ch := range channels {
		stat := dashboardChannelStat{
			ID:             ch.ID,
			Name:           ch.Name,
			Type:           string(ch.Type),
			MonitorEnabled: ch.MonitorEnabled,
			LastBalance:    ch.LastBalance,
			TodayCost:      ch.TodayCost,
			TotalCost:      ch.TotalCost,
			LastError:      ch.LastError,
		}
		stats = append(stats, stat)
		if ch.LastError != "" {
			failedCount++
		} else if ch.MonitorEnabled {
			activeCount++
		}
		if ch.LastBalance != nil {
			totalBalance += *ch.LastBalance
			if lowest == nil || (lowest.Balance == nil) || (*ch.LastBalance < *lowest.Balance) {
				bal := *ch.LastBalance
				lowest = &dashboardLowest{ChannelID: ch.ID, Name: ch.Name, Balance: &bal}
			}
		}
		if ch.TodayCost != nil {
			todayTotalCost += *ch.TodayCost
		}
		if ch.TotalCost != nil {
			totalCost += *ch.TotalCost
		}
	}

	recentChanges, err := d.Rates.ListChanges(0, 10)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}

	cache.payload = gin.H{
		"data": gin.H{
			"total_channels":      len(channels),
			"active_channels":     activeCount,
			"failed_channels":     failedCount,
			"total_balance":       totalBalance,
			"today_total_cost":    todayTotalCost,
			"total_cost":          totalCost,
			"lowest_balance":      lowest,
			"channels":            stats,
			"recent_rate_changes": recentChanges,
		},
	}
	cache.expiresAt = time.Now().Add(dashboardSummaryCacheTTL)
	c.JSON(http.StatusOK, cache.payload)
}

func dashboardBalanceTrend(c *gin.Context, cache *dashboardTrendCache, d *Deps) {
	d = nativeReadDeps(c, d)
	if nativeScopedPrincipal(c) != nil {
		cache = &dashboardTrendCache{entries: make(map[int]dashboardTrendCacheEntry)}
	}
	days, err := dashboardTrendDays(c)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if payload, ok := dashboardTrendCacheGet(cache, days, "balance"); ok {
		c.JSON(http.StatusOK, payload)
		return
	}
	trend, err := d.Rates.AggregateBalanceTrend(days)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	payload := gin.H{"data": trend}
	dashboardTrendCachePut(cache, days, "balance", payload)
	c.JSON(http.StatusOK, payload)
}

func dashboardCostTrend(c *gin.Context, cache *dashboardTrendCache, d *Deps) {
	d = nativeReadDeps(c, d)
	if nativeScopedPrincipal(c) != nil {
		cache = &dashboardTrendCache{entries: make(map[int]dashboardTrendCacheEntry)}
	}
	days, err := dashboardTrendDays(c)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if payload, ok := dashboardTrendCacheGet(cache, days, "cost"); ok {
		c.JSON(http.StatusOK, payload)
		return
	}
	trend, err := d.Rates.AggregateCostTrend(days)
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	payload := gin.H{"data": trend}
	dashboardTrendCachePut(cache, days, "cost", payload)
	c.JSON(http.StatusOK, payload)
}

func dashboardTrendDays(c *gin.Context) (int, error) {
	days, err := strconv.Atoi(c.DefaultQuery("days", "7"))
	if err != nil || days < 1 || days > maxDashboardTrendDays {
		return 0, fmt.Errorf("days 必须是 1 到 %d 之间的整数", maxDashboardTrendDays)
	}
	return days, nil
}

func dashboardTrendCacheGet(cache *dashboardTrendCache, days int, kind string) (any, bool) {
	key := days
	if kind == "cost" {
		key = -days
	}
	cache.mu.RLock()
	entry, ok := cache.entries[key]
	cache.mu.RUnlock()
	if !ok || time.Now().After(entry.expiresAt) {
		return nil, false
	}
	return entry.payload, true
}

func dashboardTrendCachePut(cache *dashboardTrendCache, days int, kind string, payload any) {
	key := days
	if kind == "cost" {
		key = -days
	}
	now := time.Now()
	cache.mu.Lock()
	for existingKey, entry := range cache.entries {
		if !now.Before(entry.expiresAt) {
			delete(cache.entries, existingKey)
		}
	}
	cache.entries[key] = dashboardTrendCacheEntry{expiresAt: now.Add(dashboardTrendCacheTTL), payload: payload}
	cache.mu.Unlock()
}
