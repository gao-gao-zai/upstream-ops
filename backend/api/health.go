package api

import (
	"context"
	"errors"
	"fmt"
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

const healthOverviewCacheTTL = 15 * time.Second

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
	ID                    uint                           `json:"id" binding:"required"`
	Enabled               bool                           `json:"enabled"`
	Overrides             storage.HealthTargetOverrides  `json:"overrides"`
	ThresholdOverrides    *storage.HealthThresholdPolicy `json:"threshold_overrides"`
	StrategyHealthyStates []storage.HealthState          `json:"strategy_healthy_states"`
	ProbePlanID           *uint                          `json:"probe_plan_id"`
	AutoBackfillEnabled   bool                           `json:"auto_backfill_enabled"`
	BackfillModel         string                         `json:"backfill_model"`
	BackfillAPIFormat     string                         `json:"backfill_api_format"`
	BackfillProbeGroup    string                         `json:"backfill_probe_group"`
}

type healthSettingsInput struct {
	Defaults storage.HealthSettings       `json:"defaults" binding:"required"`
	Channels []healthSettingsChannelInput `json:"channels"`
}

type healthProbePlanInput struct {
	Name              string `json:"name"`
	Enabled           bool   `json:"enabled"`
	ProbeOnly         bool   `json:"probe_only"`
	UpstreamChannelID uint   `json:"upstream_channel_id"`
	UpstreamKeyID     int64  `json:"upstream_key_id"`
	Model             string `json:"model"`
	APIFormat         string `json:"api_format"`
}

type healthProbeKeyInput struct {
	ChannelID uint   `json:"channel_id" binding:"required"`
	GroupKey  string `json:"group_key" binding:"required"`
	Name      string `json:"name"`
}

type healthDedicatedProbePlanInput struct {
	Name      string `json:"name"`
	ChannelID uint   `json:"channel_id"`
	GroupKey  string `json:"group_key"`
	Model     string `json:"model"`
	APIFormat string `json:"api_format"`
}

func validateHealthProbeKeyInput(input healthProbeKeyInput) error {
	if input.ChannelID == 0 {
		return errors.New("必须选择上游渠道")
	}
	if strings.TrimSpace(input.GroupKey) == "" {
		return errors.New("必须选择上游分组")
	}
	return nil
}

func validateHealthDedicatedProbePlanInput(input healthDedicatedProbePlanInput) error {
	if strings.TrimSpace(input.Name) == "" {
		return errors.New("探测计划名称不能为空")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{
		ChannelID: input.ChannelID,
		GroupKey:  input.GroupKey,
	}); err != nil {
		return err
	}
	if strings.TrimSpace(input.Model) == "" {
		return errors.New("探测模型不能为空")
	}
	if !connector.ValidHealthProbeAPIFormat(strings.TrimSpace(input.APIFormat)) {
		return errors.New("探测 API 格式无效")
	}
	return nil
}

type healthProbeSource struct {
	ChannelID   uint                    `json:"channel_id"`
	ChannelName string                  `json:"channel_name"`
	ChannelType storage.ChannelType     `json:"channel_type"`
	Groups      []connector.APIKeyGroup `json:"groups"`
	Keys        []connector.APIKey      `json:"keys"`
	Error       string                  `json:"error,omitempty"`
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
		strategyHealthyStates, err := storage.NormalizeStrategyHealthyStates(channel.StrategyHealthyStates)
		if err != nil {
			return nil, fmt.Errorf("渠道 %s: %w", target.Name, err)
		}
		updates = append(updates, storage.HealthTargetSettingsUpdate{
			ID: channel.ID, Enabled: channel.Enabled, Overrides: channel.Overrides,
			ThresholdOverrides:    thresholdOverrides,
			StrategyHealthyStates: strategyHealthyStates,
			ProbePlanID:           channel.ProbePlanID,
			AutoBackfillEnabled:   channel.AutoBackfillEnabled,
			BackfillModel:         strings.TrimSpace(channel.BackfillModel),
			BackfillAPIFormat:     strings.TrimSpace(channel.BackfillAPIFormat),
			BackfillProbeGroup:    strings.TrimSpace(channel.BackfillProbeGroup),
		})
	}
	if err := validateHealthProbeGroups(targets, updates); err != nil {
		return nil, err
	}
	return updates, nil
}

func buildHealthProbePlan(input healthProbePlanInput, targets []storage.HealthTarget) (storage.HealthProbePlan, error) {
	name := strings.TrimSpace(input.Name)
	model := strings.TrimSpace(input.Model)
	apiFormat := strings.TrimSpace(input.APIFormat)
	if name == "" {
		return storage.HealthProbePlan{}, errors.New("探测计划名称不能为空")
	}
	if input.UpstreamChannelID == 0 || input.UpstreamKeyID == 0 {
		return storage.HealthProbePlan{}, errors.New("必须选择上游渠道和 API Key")
	}
	if model == "" {
		return storage.HealthProbePlan{}, errors.New("探测模型不能为空")
	}
	if !connector.ValidHealthProbeAPIFormat(apiFormat) {
		return storage.HealthProbePlan{}, errors.New("探测 API 格式无效")
	}
	for _, target := range targets {
		if target.RetiredAt == nil &&
			target.UpstreamChannelID == input.UpstreamChannelID &&
			target.UpstreamKeyID == input.UpstreamKeyID {
			return buildHealthProbePlanSnapshot(input, target.UpstreamChannelName, target.UpstreamKeyName), nil
		}
	}
	return storage.HealthProbePlan{}, errors.New("选择的上游渠道和 API Key 已不可用")
}

func buildHealthProbePlanSnapshot(input healthProbePlanInput, channelName, keyName string) storage.HealthProbePlan {
	return storage.HealthProbePlan{
		Name:                strings.TrimSpace(input.Name),
		Enabled:             input.Enabled,
		ProbeOnly:           input.ProbeOnly,
		UpstreamChannelID:   input.UpstreamChannelID,
		UpstreamChannelName: strings.TrimSpace(channelName),
		UpstreamKeyID:       input.UpstreamKeyID,
		UpstreamKeyName:     strings.TrimSpace(keyName),
		Model:               strings.TrimSpace(input.Model),
		APIFormat:           strings.TrimSpace(input.APIFormat),
	}
}

func healthProbeKeyUsable(key *connector.APIKey) bool {
	if key == nil {
		return false
	}
	status := strings.ToLower(strings.TrimSpace(key.Status))
	return status == "" || status == "active"
}

func healthProbeAPIKeyGroupKey(key connector.APIKey) string {
	if key.GroupID != nil {
		return fmt.Sprintf("id:%d", *key.GroupID)
	}
	if group := strings.TrimSpace(key.Group); group != "" {
		return "code:" + group
	}
	if group := strings.TrimSpace(key.GroupName); group != "" {
		return "name:" + group
	}
	return "default"
}

func healthProbeAPIKeyGroupOptionKey(group connector.APIKeyGroup) string {
	if group.ID != nil {
		return fmt.Sprintf("id:%d", *group.ID)
	}
	if name := strings.TrimSpace(group.Name); name != "" {
		return "code:" + name
	}
	return "default"
}

func resolveHealthProbeGroup(
	ctx context.Context,
	d *Deps,
	channelID uint,
	groupKey string,
) (string, *int64, error) {
	groupKey = strings.TrimSpace(groupKey)
	if channelID == 0 || groupKey == "" {
		return "", nil, errors.New("必须选择上游渠道和分组")
	}
	groupName := ""
	if strings.HasPrefix(groupKey, "name:") {
		groupName = strings.TrimSpace(strings.TrimPrefix(groupKey, "name:"))
	}
	groups, groupErr := d.ChannelSvc.ListAPIKeyGroups(ctx, channelID)
	if groupErr == nil {
		for _, group := range groups {
			if healthProbeAPIKeyGroupOptionKey(group) != groupKey &&
				(groupName == "" || strings.TrimSpace(group.Name) != groupName) {
				continue
			}
			if group.ID != nil {
				return "", group.ID, nil
			}
			return strings.TrimSpace(group.Name), nil, nil
		}
	}
	for page := 1; ; page++ {
		keys, err := d.ChannelSvc.ListAPIKeys(ctx, channelID, connector.APIKeyQuery{
			Page: page, PageSize: 100,
		})
		if err != nil {
			if groupErr != nil {
				return "", nil, groupErr
			}
			return "", nil, err
		}
		if keys == nil {
			break
		}
		for _, key := range keys.Items {
			if !healthProbeKeyUsable(&key) {
				continue
			}
			matches := healthProbeAPIKeyGroupKey(key) == groupKey
			if groupName != "" {
				matches = matches ||
					strings.TrimSpace(key.Group) == groupName ||
					strings.TrimSpace(key.GroupName) == groupName
			}
			if !matches {
				continue
			}
			group := strings.TrimSpace(key.Group)
			if group == "" && key.GroupID == nil {
				group = strings.TrimSpace(key.GroupName)
			}
			return group, key.GroupID, nil
		}
		if len(keys.Items) == 0 || page >= keys.Pages ||
			(keys.PageSize > 0 && int64(page*keys.PageSize) >= keys.Total) {
			break
		}
	}
	if groupErr != nil {
		return "", nil, groupErr
	}
	return "", nil, errors.New("选择的上游分组已不可用")
}

func createHealthProbeAPIKey(
	ctx context.Context,
	d *Deps,
	input healthProbeKeyInput,
) (*connector.APIKey, error) {
	if err := validateHealthProbeKeyInput(input); err != nil {
		return nil, err
	}
	name := strings.TrimSpace(input.Name)
	if name == "" {
		name = fmt.Sprintf("health-probe-%s", time.Now().Format("20060102-150405"))
	}
	group, groupID, err := resolveHealthProbeGroup(ctx, d, input.ChannelID, input.GroupKey)
	if err != nil {
		return nil, err
	}
	key, err := d.ChannelSvc.CreateAPIKey(ctx, input.ChannelID, connector.APIKeyCreateRequest{
		Name:    name,
		Group:   group,
		GroupID: groupID,
	})
	if err != nil {
		return nil, err
	}
	if key == nil || key.ID <= 0 {
		return nil, errors.New("上游未返回有效的 API Key")
	}
	if strings.TrimSpace(key.Name) == "" {
		key.Name = name
	}
	if key.GroupID == nil && groupID != nil {
		key.GroupID = groupID
	}
	if strings.TrimSpace(key.Group) == "" && strings.TrimSpace(group) != "" {
		key.Group = group
	}
	if strings.TrimSpace(key.GroupName) == "" && strings.TrimSpace(group) != "" {
		key.GroupName = group
	}
	return key, nil
}

func resolveHealthProbeSource(
	ctx context.Context,
	d *Deps,
	channelID uint,
	keyID int64,
) (string, string, error) {
	if channelID == 0 || keyID <= 0 {
		return "", "", errors.New("必须选择上游渠道和 API Key")
	}
	channel, err := d.Channels.FindByID(channelID)
	if err != nil {
		return "", "", fmt.Errorf("上游渠道不存在: %w", err)
	}
	key, err := d.ChannelSvc.FindAPIKey(ctx, channelID, keyID)
	if err != nil {
		return "", "", err
	}
	if !healthProbeKeyUsable(key) {
		return "", "", errors.New("选择的上游 API Key 未启用")
	}
	return channel.Name, key.Name, nil
}

func validateProbeOnlyKeyBinding(d *Deps, channelID uint, keyID int64, probeOnly bool) error {
	if !probeOnly || d.DB == nil {
		return nil
	}
	var binding storage.DownstreamKeyBinding
	err := d.DB.Where("upstream_channel_id = ? AND upstream_key_id = ?", channelID, keyID).
		First(&binding).Error
	if err == nil {
		return errors.New("该 API Key 已绑定业务渠道，不能标记为专用探测 Key")
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	return nil
}

func listHealthProbeSources(c *gin.Context, d *Deps) {
	channels, err := d.Channels.List()
	if err != nil {
		fail(c, http.StatusInternalServerError, err)
		return
	}
	sources := make([]healthProbeSource, 0, len(channels))
	for _, channel := range channels {
		source := healthProbeSource{
			ChannelID: channel.ID, ChannelName: channel.Name, ChannelType: channel.Type,
			Groups: []connector.APIKeyGroup{}, Keys: []connector.APIKey{},
		}
		groups, groupErr := d.ChannelSvc.ListAPIKeyGroups(c.Request.Context(), channel.ID)
		if groupErr != nil {
			source.Error = groupErr.Error()
		} else {
			source.Groups = groups
		}
		for page := 1; ; page++ {
			keys, listErr := d.ChannelSvc.ListAPIKeys(c.Request.Context(), channel.ID, connector.APIKeyQuery{Page: page, PageSize: 100})
			if listErr != nil {
				if source.Error != "" {
					source.Error += "; "
				}
				source.Error += listErr.Error()
				break
			}
			if keys == nil {
				break
			}
			source.Keys = append(source.Keys, keys.Items...)
			if len(keys.Items) == 0 || page >= keys.Pages || int64(page*keys.PageSize) >= keys.Total {
				break
			}
		}
		sources = append(sources, source)
	}
	c.JSON(http.StatusOK, gin.H{"data": sources})
}

func createHealthProbeKey(c *gin.Context, d *Deps) {
	var input healthProbeKeyInput
	if err := c.ShouldBindJSON(&input); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	key, err := createHealthProbeAPIKey(c.Request.Context(), d, input)
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"data": key})
}

func createDedicatedHealthProbePlan(c *gin.Context, d *Deps) {
	var input healthDedicatedProbePlanInput
	if err := c.ShouldBindJSON(&input); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if err := validateHealthDedicatedProbePlanInput(input); err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if d.Channels == nil {
		fail(c, http.StatusInternalServerError, errors.New("上游渠道存储未配置"))
		return
	}
	channel, err := d.Channels.FindByID(input.ChannelID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, gorm.ErrRecordNotFound) {
			status = http.StatusBadRequest
		}
		fail(c, status, fmt.Errorf("上游渠道不存在: %w", err))
		return
	}

	key, err := createHealthProbeAPIKey(c.Request.Context(), d, healthProbeKeyInput{
		ChannelID: input.ChannelID,
		GroupKey:  input.GroupKey,
		Name:      "health-probe-" + strings.TrimSpace(input.Name),
	})
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}

	plan := storage.HealthProbePlan{
		Name:                strings.TrimSpace(input.Name),
		Enabled:             true,
		ProbeOnly:           true,
		UpstreamChannelID:   input.ChannelID,
		UpstreamChannelName: strings.TrimSpace(channel.Name),
		UpstreamKeyID:       key.ID,
		UpstreamKeyName:     strings.TrimSpace(key.Name),
		Model:               strings.TrimSpace(input.Model),
		APIFormat:           strings.TrimSpace(input.APIFormat),
	}
	created, err := d.HealthSvc.CreateProbePlan(plan)
	if err == nil && (created == nil || created.ID == 0) {
		err = errors.New("探测计划服务未返回有效计划")
	}
	if err != nil {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rollbackErr := d.ChannelSvc.DeleteAPIKey(rollbackCtx, input.ChannelID, key.ID)
		if rollbackErr != nil {
			err = fmt.Errorf("创建探测计划失败: %w；回滚专用 Key 失败: %v", err, rollbackErr)
		}
		fail(c, http.StatusInternalServerError, err)
		return
	}
	c.JSON(http.StatusCreated, gin.H{"data": gin.H{
		"plan": created,
		"key":  key,
	}})
}

type healthProbeGroupConfig struct {
	upstreamChannelID uint
	upstreamKeyID     int64
	model             string
	apiFormat         string
}

func validateHealthProbeGroups(targets []storage.HealthTarget, updates []storage.HealthTargetSettingsUpdate) error {
	updatesByID := make(map[uint]storage.HealthTargetSettingsUpdate, len(updates))
	for _, update := range updates {
		updatesByID[update.ID] = update
	}
	type groupMember struct {
		name   string
		config healthProbeGroupConfig
	}
	groups := make(map[string]groupMember)
	for _, target := range targets {
		if target.RetiredAt != nil {
			continue
		}
		enabled := target.AutoBackfillEnabled
		model := strings.TrimSpace(target.BackfillModel)
		apiFormat := strings.TrimSpace(target.BackfillAPIFormat)
		group := strings.TrimSpace(target.BackfillProbeGroup)
		if update, ok := updatesByID[target.ID]; ok {
			enabled = update.AutoBackfillEnabled
			model = strings.TrimSpace(update.BackfillModel)
			apiFormat = strings.TrimSpace(update.BackfillAPIFormat)
			group = strings.TrimSpace(update.BackfillProbeGroup)
		}
		if !enabled || group == "" {
			continue
		}
		config := healthProbeGroupConfig{
			upstreamChannelID: target.UpstreamChannelID,
			upstreamKeyID:     target.UpstreamKeyID,
			model:             model,
			apiFormat:         apiFormat,
		}
		if existing, ok := groups[group]; ok && existing.config != config {
			return fmt.Errorf(
				"探测共享组 %q 中的渠道 %q 和 %q 必须使用相同的上游渠道、API Key、模型和 API 格式",
				group,
				existing.name,
				target.Name,
			)
		}
		groups[group] = groupMember{name: target.Name, config: config}
	}
	return nil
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
	h.GET("/probe-sources", func(c *gin.Context) { listHealthProbeSources(c, d) })
	h.POST("/probe-keys", func(c *gin.Context) { createHealthProbeKey(c, d) })
	h.POST("/probe-plans/dedicated", func(c *gin.Context) { createDedicatedHealthProbePlan(c, d) })
	h.POST("/probe-plans", func(c *gin.Context) {
		var input healthProbePlanInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		plan := buildHealthProbePlanSnapshot(input, "", "")
		channelName, keyName, err := resolveHealthProbeSource(c.Request.Context(), d, input.UpstreamChannelID, input.UpstreamKeyID)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if err := validateProbeOnlyKeyBinding(d, input.UpstreamChannelID, input.UpstreamKeyID, input.ProbeOnly); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		plan.UpstreamChannelName = channelName
		plan.UpstreamKeyName = keyName
		created, err := d.HealthSvc.CreateProbePlan(plan)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusCreated, gin.H{"data": created})
	})
	h.PUT("/probe-plans/:id", func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil || id == 0 {
			fail(c, http.StatusBadRequest, errors.New("探测计划 ID 无效"))
			return
		}
		var input healthProbePlanInput
		if err := c.ShouldBindJSON(&input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		plan := buildHealthProbePlanSnapshot(input, "", "")
		channelName, keyName, err := resolveHealthProbeSource(c.Request.Context(), d, input.UpstreamChannelID, input.UpstreamKeyID)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if err := validateProbeOnlyKeyBinding(d, input.UpstreamChannelID, input.UpstreamKeyID, input.ProbeOnly); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		plan.UpstreamChannelName = channelName
		plan.UpstreamKeyName = keyName
		plan.ID = uint(id)
		updated, err := d.HealthSvc.UpdateProbePlan(plan)
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": updated})
	})
	h.DELETE("/probe-plans/:id", func(c *gin.Context) {
		id, err := strconv.ParseUint(c.Param("id"), 10, 64)
		if err != nil || id == 0 {
			fail(c, http.StatusBadRequest, errors.New("探测计划 ID 无效"))
			return
		}
		if err := d.HealthSvc.DeleteProbePlan(uint(id)); err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"deleted": true}})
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
	h.POST("/probe-usage/collect", func(c *gin.Context) {
		if err := d.HealthSvc.CollectProbeUsage(c.Request.Context()); err != nil {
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
