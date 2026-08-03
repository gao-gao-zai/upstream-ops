package api

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

const healthOverviewCacheTTL = 5 * time.Second

type healthOverviewCacheEntry struct {
	expiresAt time.Time
	payload   any
}

type healthOverviewCache struct {
	mu      sync.Mutex
	entries map[string]healthOverviewCacheEntry
}

type healthTargetUpdateInput struct {
	ID                   uint    `json:"id" binding:"required"`
	Enabled              bool    `json:"enabled"`
	BackfillDelaySeconds int     `json:"backfill_delay_seconds"`
	StaleAfterSeconds    int     `json:"stale_after_seconds"`
	AvailabilityDegraded float64 `json:"availability_degraded"`
	AvailabilityOpen     float64 `json:"availability_open"`
	TTFTDegradedMS       int64   `json:"ttft_degraded_ms"`
}

type healthSettingsChannelInput struct {
	ID                  uint                           `json:"id" binding:"required"`
	Enabled             bool                           `json:"enabled"`
	Overrides           storage.HealthTargetOverrides  `json:"overrides"`
	ThresholdOverrides  *storage.HealthThresholdPolicy `json:"threshold_overrides"`
	AutoBackfillEnabled bool                           `json:"auto_backfill_enabled"`
	BackfillModel       string                         `json:"backfill_model"`
	BackfillAPIFormat   string                         `json:"backfill_api_format"`
}

type healthSettingsInput struct {
	Defaults storage.HealthSettings       `json:"defaults" binding:"required"`
	Channels []healthSettingsChannelInput `json:"channels"`
}

func prepareHealthSettings(settings *storage.HealthSettings) {
	storage.NormalizeHealthBackfillIntervals(settings)
	if settings.ProbeConcurrency == 0 {
		settings.ProbeConcurrency = storage.DefaultHealthProbeConcurrency
	}
	if settings.ProbeTimeoutSeconds == 0 {
		settings.ProbeTimeoutSeconds = storage.DefaultHealthProbeTimeout
	}
	if settings.CollectTimeoutSeconds == 0 {
		settings.CollectTimeoutSeconds = storage.DefaultHealthCollectTimeout
	}
	if settings.Thresholds.EvaluationWindowSeconds <= 0 {
		settings.Thresholds = storage.HealthThresholdPolicyFromLegacy(*settings)
	}
	storage.ApplyHealthThresholdPolicyLegacyFields(settings)
}

func validateHealthSettings(settings storage.HealthSettings, overrides storage.HealthTargetOverrides) error {
	if settings.BackfillDelaySeconds <= 0 || settings.StaleAfterSeconds <= 0 || settings.TTFTDegradedMS <= 0 {
		return errors.New("时间和 TTFT 阈值必须大于 0")
	}
	if settings.PollIntervalSeconds < 10 || settings.PollIntervalSeconds > 3600 {
		return errors.New("轮询间隔必须在 10 秒到 1 小时之间")
	}
	backfillIntervals := []int{
		settings.BackfillIntervalHealthySeconds,
		settings.BackfillIntervalDegradedSeconds,
		settings.BackfillIntervalOpenSeconds,
		settings.BackfillIntervalHalfOpenSeconds,
		settings.BackfillIntervalUnknownSeconds,
	}
	for _, interval := range backfillIntervals {
		if interval < storage.HealthBackfillIntervalMin || interval > storage.HealthBackfillIntervalMax {
			return errors.New("自动补全间隔必须在 10 秒到 1 小时之间")
		}
	}
	if settings.ProbeConcurrency < storage.HealthProbeConcurrencyMin ||
		settings.ProbeConcurrency > storage.HealthProbeConcurrencyMax {
		return errors.New("主动探测并发数必须在 1 到 10 之间")
	}
	if settings.ProbeTimeoutSeconds < storage.HealthProbeTimeoutSecondsMin ||
		settings.ProbeTimeoutSeconds > storage.HealthProbeTimeoutSecondsMax {
		return errors.New("单目标探测超时必须在 5 到 120 秒之间")
	}
	if settings.CollectTimeoutSeconds < storage.HealthCollectTimeoutSecondsMin ||
		settings.CollectTimeoutSeconds > storage.HealthCollectTimeoutSecondsMax {
		return errors.New("整轮采集超时必须在 60 到 900 秒之间")
	}
	if settings.AvailabilityDegraded <= 0 || settings.AvailabilityDegraded > 1 ||
		settings.AvailabilityOpen <= 0 || settings.AvailabilityOpen >= settings.AvailabilityDegraded {
		return errors.New("可用率阈值无效")
	}
	if err := storage.ValidateHealthThresholdPolicy(settings.Thresholds, settings.PollIntervalSeconds); err != nil {
		return err
	}
	if overrides.BackfillDelaySeconds != nil && *overrides.BackfillDelaySeconds <= 0 ||
		overrides.StaleAfterSeconds != nil && *overrides.StaleAfterSeconds <= 0 ||
		overrides.TTFTDegradedMS != nil && *overrides.TTFTDegradedMS <= 0 {
		return errors.New("渠道覆写的时间和 TTFT 阈值必须大于 0")
	}
	if overrides.PollIntervalSeconds != nil &&
		(*overrides.PollIntervalSeconds < 10 || *overrides.PollIntervalSeconds > 3600) {
		return errors.New("渠道覆写的轮询间隔必须在 10 秒到 1 小时之间")
	}
	degraded := settings.AvailabilityDegraded
	if overrides.AvailabilityDegraded != nil {
		degraded = *overrides.AvailabilityDegraded
	}
	open := settings.AvailabilityOpen
	if overrides.AvailabilityOpen != nil {
		open = *overrides.AvailabilityOpen
	}
	if degraded <= 0 || degraded > 1 || open <= 0 || open >= degraded {
		return errors.New("渠道覆写的可用率阈值无效")
	}
	return nil
}

func buildHealthSettingsUpdates(input *healthSettingsInput, targets []storage.HealthTarget) ([]storage.HealthTargetSettingsUpdate, error) {
	prepareHealthSettings(&input.Defaults)
	if err := validateHealthSettings(input.Defaults, storage.HealthTargetOverrides{}); err != nil {
		return nil, err
	}
	targetByID := make(map[uint]storage.HealthTarget, len(targets))
	for _, target := range targets {
		targetByID[target.ID] = target
	}
	updates := make([]storage.HealthTargetSettingsUpdate, 0, len(input.Channels))
	for _, channel := range input.Channels {
		if err := validateHealthSettings(input.Defaults, channel.Overrides); err != nil {
			return nil, err
		}
		target, ok := targetByID[channel.ID]
		if !ok {
			return nil, gorm.ErrRecordNotFound
		}
		thresholdOverrides := channel.ThresholdOverrides
		if thresholdOverrides == nil {
			legacyTarget := storage.HealthTarget{
				StaleAfterSecondsOverride:    channel.Overrides.StaleAfterSeconds,
				AvailabilityDegradedOverride: channel.Overrides.AvailabilityDegraded,
				AvailabilityOpenOverride:     channel.Overrides.AvailabilityOpen,
				TTFTDegradedMSOverride:       channel.Overrides.TTFTDegradedMS,
			}
			thresholdOverrides = storage.HealthThresholdPolicyOverrideFromLegacy(legacyTarget, input.Defaults.Thresholds)
		}
		if thresholdOverrides != nil {
			pollInterval := input.Defaults.PollIntervalSeconds
			if channel.Overrides.PollIntervalSeconds != nil {
				pollInterval = *channel.Overrides.PollIntervalSeconds
			}
			if err := storage.ValidateHealthThresholdPolicy(*thresholdOverrides, pollInterval); err != nil {
				return nil, storage.FormatHealthThresholdPolicyError(target.Name, err)
			}
		}
		if err := validateHealthBackfill(target, channel); err != nil {
			return nil, err
		}
		updates = append(updates, storage.HealthTargetSettingsUpdate{
			ID: channel.ID, Enabled: channel.Enabled, Overrides: channel.Overrides,
			ThresholdOverrides:  thresholdOverrides,
			AutoBackfillEnabled: channel.AutoBackfillEnabled,
			BackfillModel:       strings.TrimSpace(channel.BackfillModel),
			BackfillAPIFormat:   strings.TrimSpace(channel.BackfillAPIFormat),
		})
	}
	return updates, nil
}

func validateHealthBackfill(target storage.HealthTarget, input healthSettingsChannelInput) error {
	if !input.AutoBackfillEnabled {
		return nil
	}
	if target.UpstreamChannelID == 0 || target.UpstreamKeyID == 0 {
		return errors.New("启用自动补全前必须先绑定上游渠道和 API Key")
	}
	if strings.TrimSpace(input.BackfillModel) == "" {
		return errors.New("启用自动补全时必须填写探测模型")
	}
	if !connector.ValidHealthProbeAPIFormat(input.BackfillAPIFormat) {
		return errors.New("自动补全 API 格式无效")
	}
	return nil
}

func registerHealth(g *gin.RouterGroup, d *Deps) {
	h := g.Group("/health")
	overviewCache := &healthOverviewCache{entries: make(map[string]healthOverviewCacheEntry)}
	h.GET("/overview", func(c *gin.Context) {
		start, end, err := healthRange(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		cacheKey := healthOverviewCacheKey(c, start, end)
		overviewCache.mu.Lock()
		defer overviewCache.mu.Unlock()
		if entry, ok := overviewCache.entries[cacheKey]; ok && time.Now().Before(entry.expiresAt) {
			c.JSON(http.StatusOK, entry.payload)
			return
		}
		result, err := d.HealthSvc.Overview(start, end)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		payload := gin.H{"data": result}
		now := time.Now()
		for key, entry := range overviewCache.entries {
			if !now.Before(entry.expiresAt) {
				delete(overviewCache.entries, key)
			}
		}
		overviewCache.entries[cacheKey] = healthOverviewCacheEntry{
			expiresAt: now.Add(healthOverviewCacheTTL),
			payload:   payload,
		}
		c.JSON(http.StatusOK, payload)
	})
	h.GET("/settings", func(c *gin.Context) {
		if c.DefaultQuery("sync", "false") == "true" {
			if err := d.HealthSvc.SyncTargets(c.Request.Context()); err != nil {
				fail(c, http.StatusBadGateway, err)
				return
			}
		}
		result, err := d.HealthSvc.Settings(c.DefaultQuery("include_retired", "true") == "true")
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	h.POST("/settings/preview", func(c *gin.Context) {
		var input healthSettingsInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		targets, err := d.HealthSvc.Targets(true)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		updates, err := buildHealthSettingsUpdates(&input, targets)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		result, err := d.HealthSvc.PreviewSettings(input.Defaults, updates)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	h.PUT("/settings", func(c *gin.Context) {
		var input healthSettingsInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		targets, err := d.HealthSvc.Targets(true)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		updates, err := buildHealthSettingsUpdates(&input, targets)
		if err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		if err := d.HealthSvc.UpdateSettings(input.Defaults, updates); err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"updated": len(updates)}})
	})
	h.GET("/targets", func(c *gin.Context) {
		if c.DefaultQuery("sync", "false") == "true" {
			if err := d.HealthSvc.SyncTargets(c.Request.Context()); err != nil {
				fail(c, http.StatusBadGateway, err)
				return
			}
		}
		list, err := d.HealthSvc.Targets(c.DefaultQuery("include_retired", "true") == "true")
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": list})
	})
	h.PUT("/targets", func(c *gin.Context) {
		var input struct {
			Items []healthTargetUpdateInput `json:"items" binding:"required"`
		}
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		updates := make([]storage.HealthTargetUpdate, 0, len(input.Items))
		for _, item := range input.Items {
			if item.AvailabilityOpen < 0 || item.AvailabilityOpen > 1 ||
				item.AvailabilityDegraded < 0 || item.AvailabilityDegraded > 1 ||
				(item.AvailabilityOpen > 0 && item.AvailabilityDegraded > 0 && item.AvailabilityOpen >= item.AvailabilityDegraded) {
				fail(c, http.StatusBadRequest, errors.New("可用率阈值无效"))
				return
			}
			updates = append(updates, storage.HealthTargetUpdate{
				ID: item.ID, Enabled: item.Enabled, BackfillDelaySeconds: item.BackfillDelaySeconds,
				StaleAfterSeconds: item.StaleAfterSeconds, AvailabilityDegraded: item.AvailabilityDegraded,
				AvailabilityOpen: item.AvailabilityOpen, TTFTDegradedMS: item.TTFTDegradedMS,
			})
		}
		if err := d.HealthSvc.UpdateTargets(updates); err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"updated": len(updates)}})
	})
	h.POST("/collect", func(c *gin.Context) {
		if err := d.HealthSvc.CollectNow(c.Request.Context()); err != nil {
			fail(c, http.StatusBadGateway, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"collected": true}})
	})
	h.GET("/channels/:id/trend", func(c *gin.Context) {
		targetID, err := parseHealthTargetID(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		start, end, err := healthRange(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		result, err := d.HealthSvc.TargetTrend(targetID, start, end)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": result})
	})
	h.GET("/channels/:id/observations", func(c *gin.Context) {
		targetID, err := parseHealthTargetID(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		start, end, err := healthRange(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
		pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "50"))
		items, total, err := d.HealthSvc.Observations(targetID, start, end, page, pageSize)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		pages := 1
		if pageSize > 0 && total > 0 {
			pages = int((total + int64(pageSize) - 1) / int64(pageSize))
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{
			"items": items, "total": total, "page": page, "page_size": pageSize, "pages": pages,
		}})
	})
	h.GET("/channels/:id/transitions", func(c *gin.Context) {
		targetID, err := parseHealthTargetID(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		limit, _ := strconv.Atoi(c.DefaultQuery("limit", "100"))
		items, err := d.HealthSvc.Transitions(targetID, limit)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": items})
	})
}

func healthOverviewCacheKey(c *gin.Context, start, end time.Time) string {
	if c.Query("start") == "" && c.Query("end") == "" {
		return "window:" + c.DefaultQuery("window", "1h")
	}
	return "range:" + strconv.FormatInt(start.Unix(), 10) + ":" + strconv.FormatInt(end.Unix(), 10)
}

func healthRange(c *gin.Context) (time.Time, time.Time, error) {
	now := time.Now()
	if rawStart, rawEnd := c.Query("start"), c.Query("end"); rawStart != "" || rawEnd != "" {
		startUnix, startErr := strconv.ParseInt(rawStart, 10, 64)
		endUnix, endErr := strconv.ParseInt(rawEnd, 10, 64)
		if startErr != nil || endErr != nil || endUnix <= startUnix {
			return time.Time{}, time.Time{}, errors.New("start 和 end 必须是有效的 Unix 时间")
		}
		start, end := time.Unix(startUnix, 0), time.Unix(endUnix, 0)
		if end.Sub(start) > 31*24*time.Hour {
			return time.Time{}, time.Time{}, errors.New("查询范围不能超过 31 天")
		}
		return start, end, nil
	}
	window := c.DefaultQuery("window", "1h")
	durations := map[string]time.Duration{
		"15m": 15 * time.Minute,
		"1h":  time.Hour,
		"6h":  6 * time.Hour,
		"24h": 24 * time.Hour,
		"7d":  7 * 24 * time.Hour,
		"30d": 30 * 24 * time.Hour,
	}
	duration, ok := durations[window]
	if !ok {
		return time.Time{}, time.Time{}, errors.New("window 必须是 15m、1h、6h、24h、7d 或 30d")
	}
	return now.Add(-duration), now, nil
}

func parseHealthTargetID(c *gin.Context) (uint, error) {
	value, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil || value == 0 {
		return 0, errors.New("健康监控目标 ID 无效")
	}
	return uint(value), nil
}
