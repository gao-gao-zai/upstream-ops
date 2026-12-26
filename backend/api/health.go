package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bejix/upstream-ops/backend/connector"
	"github.com/bejix/upstream-ops/backend/health"
	"github.com/bejix/upstream-ops/backend/storage"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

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
	DemandProbePlanID     *uint                          `json:"demand_probe_plan_id"`
	DemandProbeGroup      *string                        `json:"demand_probe_group"`
	AutoBackfillEnabled   bool                           `json:"auto_backfill_enabled"`
	BackfillModel         string                         `json:"backfill_model"`
	BackfillAPIFormat     string                         `json:"backfill_api_format"`
	BackfillProbeGroup    string                         `json:"backfill_probe_group"`
}

type healthSettingsInput struct {
	Defaults storage.HealthSettings       `json:"defaults" binding:"required"`
	Channels []healthSettingsChannelInput `json:"channels"`
}

type probeGenerationInput struct {
	MaxOutputTokens *int   `json:"max_output_tokens"`
	ReasoningEffort string `json:"reasoning_effort"`
}

func (o probeGenerationInput) tokens() int {
	if o.MaxOutputTokens == nil {
		return 0
	}
	return *o.MaxOutputTokens
}

func (o probeGenerationInput) validate(model, format string) error {
	if o.MaxOutputTokens != nil && *o.MaxOutputTokens <= 0 {
		return errors.New("最大输出 Token 必须为正整数")
	}
	return (storage.HealthProbePlan{
		Model: model, APIFormat: strings.TrimSpace(format),
		MaxOutputTokens: o.tokens(), ReasoningEffort: o.ReasoningEffort,
	}).ValidateOptions()
}

type healthProbePlanInput struct {
	probeGenerationInput
	Name              string `json:"name"`
	Enabled           bool   `json:"enabled"`
	ProbeOnly         bool   `json:"probe_only"`
	UpstreamChannelID uint   `json:"upstream_channel_id"`
	UpstreamKeyID     int64  `json:"upstream_key_id"`
	Model             string `json:"model"`
	APIFormat         string `json:"api_format"`
}

type healthProbeKeyInput struct {
	ChannelID   uint    `json:"channel_id" binding:"required"`
	GroupKey    string  `json:"group_key" binding:"required"`
	Name        string  `json:"name"`
	OperationID string  `json:"operation_id"`
	Budget      float64 `json:"budget"`
}

type healthDedicatedProbePlanInput struct {
	probeGenerationInput
	Name        string  `json:"name"`
	ChannelID   uint    `json:"channel_id"`
	GroupKey    string  `json:"group_key"`
	Model       string  `json:"model"`
	APIFormat   string  `json:"api_format"`
	OperationID string  `json:"operation_id"`
	Budget      float64 `json:"budget"`
}

func validateHealthProbeKeyInput(input healthProbeKeyInput) error {
	if input.ChannelID == 0 {
		return errors.New("必须选择上游渠道")
	}
	if strings.TrimSpace(input.GroupKey) == "" {
		return errors.New("必须选择上游分组")
	}
	if !healthProbeOperationID.MatchString(input.OperationID) {
		return errors.New("创建操作编号必须为 8 至 64 位字母、数字、短横线或下划线")
	}
	if input.Budget <= 0 || input.Budget > 1000000 || math.IsNaN(input.Budget) || math.IsInf(input.Budget, 0) {
		return errors.New("请输入大于零且不超过一百万的有限上游金额额度")
	}
	return nil
}

var healthProbeOperationID = regexp.MustCompile(`^[A-Za-z0-9_-]{8,64}$`)

func validateHealthDedicatedProbePlanInput(input healthDedicatedProbePlanInput) error {
	if strings.TrimSpace(input.Name) == "" {
		return errors.New("探测计划名称不能为空")
	}
	if err := validateHealthProbeKeyInput(healthProbeKeyInput{
		ChannelID:   input.ChannelID,
		GroupKey:    input.GroupKey,
		OperationID: input.OperationID,
		Budget:      input.Budget,
	}); err != nil {
		return err
	}
	if strings.TrimSpace(input.Model) == "" {
		return errors.New("探测模型不能为空")
	}
	if !connector.ValidHealthProbeAPIFormat(strings.TrimSpace(input.APIFormat)) {
		return errors.New("探测 API 格式无效")
	}
	return input.validate(input.Model, input.APIFormat)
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
		if err := storage.ValidateDemandAssignment(target, channel.DemandProbePlanID, channel.DemandProbeGroup, channel.ProbePlanID != nil || channel.AutoBackfillEnabled); err != nil {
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
			DemandProbePlanID:     channel.DemandProbePlanID,
			DemandProbeGroup:      channel.DemandProbeGroup,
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
		MaxOutputTokens:     input.tokens(),
		ReasoningEffort:     input.ReasoningEffort,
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
				return strings.TrimSpace(group.Name), group.ID, nil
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
	if d.DB == nil || d.Channels == nil {
		return nil, errors.New("探测密钥存储未配置")
	}
	unlock := storage.LockProbeKeyAccount(input.ChannelID)
	defer unlock()
	account, err := d.Channels.FindByID(input.ChannelID)
	if err != nil {
		return nil, errors.New("上游账号不存在")
	}
	repo := storage.NewHealth(d.DB)
	requestJSON, _ := json.Marshal([]any{input.ChannelID, strings.TrimSpace(input.GroupKey), input.Budget})
	digest := sha256.Sum256(requestJSON)
	version := fmt.Sprintf("%x", digest[:])
	record, err := repo.ProbeKeyOperation(input.OperationID)
	var group string
	var groupID *int64
	if errors.Is(err, gorm.ErrRecordNotFound) {
		group, groupID, err = resolveHealthProbeGroup(ctx, d, input.ChannelID, input.GroupKey)
		if err != nil {
			return nil, errors.New("无法确认上游分组，请检查分组后重试")
		}
		record, _, err = repo.BeginProbeKeyCreate(storage.HealthProbeKey{
			OperationID: &input.OperationID, RequestVersion: version, AccountVersion: storage.ProbeAccountVersion(account), UpstreamChannelID: input.ChannelID,
			GroupKey: strings.TrimSpace(input.GroupKey), GroupName: group, Budget: input.Budget,
		}, account.Name)
	}
	if err != nil {
		return nil, err
	}
	if record.UpstreamChannelID != input.ChannelID || record.RequestVersion != version {
		return nil, errors.New("创建操作参数已变化，请恢复原操作")
	}
	if record.AccountVersion != storage.ProbeAccountVersion(account) {
		return nil, errors.New("上游账号身份已变化，原创建操作需要人工核对")
	}
	if record.UpstreamKeyID > 0 {
		key, err := d.ChannelSvc.FindAPIKey(ctx, input.ChannelID, record.UpstreamKeyID)
		if err != nil {
			return nil, errors.New("原探测密钥暂不可读取，请核对后重试，不会重复创建")
		}
		key.Key = ""
		return key, nil
	}
	if record.State != "prepared" {
		// A create may have succeeded before the worker or response failed.
		// Recovery reads metadata only, never repeats the provider mutation.
		var match *connector.APIKey
		seenIDs := map[int64]bool{}
		for page := 1; page <= 100; page++ {
			keys, listErr := d.ChannelSvc.ListAPIKeys(ctx, input.ChannelID, connector.APIKeyQuery{Page: page, PageSize: 100})
			if listErr != nil || keys == nil {
				return nil, errors.New("探测密钥创建结果待核对，请保留原操作编号重试")
			}
			for _, item := range keys.Items {
				if item.Name != record.Name || item.ID <= 0 || seenIDs[item.ID] {
					continue
				}
				seenIDs[item.ID] = true
				if healthProbeAPIKeyGroupKey(item) != record.GroupKey && strings.TrimSpace(item.GroupName) != record.GroupName && strings.TrimSpace(item.Group) != record.GroupName {
					return nil, errors.New("同名密钥的上游分组不一致，请人工核对")
				}
				if match != nil {
					return nil, errors.New("发现同名密钥，创建结果需要人工核对")
				}
				copy := item
				copy.Key = ""
				match = &copy
			}
			if len(keys.Items) == 0 || (keys.Pages > 0 && page >= keys.Pages) || (keys.Total > 0 && int64(page*100) >= keys.Total) {
				break
			}
			if page == 100 {
				return nil, errors.New("上游密钥列表过大，创建结果需要人工核对")
			}
		}
		if match == nil {
			return nil, errors.New("尚未确认原创建结果，不会重复创建；请核对上游密钥列表")
		}
		if err := repo.CompleteProbeKeyCreate(record.ID, match.ID); err != nil {
			return nil, err
		}
		return match, nil
	}
	if group == "" && groupID == nil {
		group, groupID, err = resolveHealthProbeGroup(ctx, d, input.ChannelID, input.GroupKey)
		if err != nil {
			return nil, errors.New("无法确认上游分组，请检查分组后重试")
		}
	}
	quotaSource, ok := d.ChannelSvc.(interface {
		APIKeyQuotaUnit(context.Context, uint) (float64, error)
	})
	if !ok {
		return nil, errors.New("暂不支持该上游的额度单位，请使用已有密钥")
	}
	quotaPerUnit, err := quotaSource.APIKeyQuotaUnit(ctx, input.ChannelID)
	if err != nil || quotaPerUnit <= 0 || math.IsNaN(quotaPerUnit) || math.IsInf(quotaPerUnit, 0) {
		return nil, errors.New("无法确认上游额度单位，尚未创建密钥，请稍后重试")
	}
	quota := input.Budget * quotaPerUnit
	if math.IsNaN(quota) || math.IsInf(quota, 0) || quota <= 0 || quota > math.MaxInt32 || (account.Type == storage.ChannelTypeNewAPI && quota < 1) {
		return nil, errors.New("上游额度换算超出有效范围")
	}
	claimed, err := repo.ClaimProbeKeyCreate(record.ID, quotaPerUnit)
	if err != nil {
		return nil, err
	}
	if !claimed {
		return nil, errors.New("原创建操作正在处理，请保留操作编号重试")
	}
	remainQuota, unlimited := int(math.Floor(quota)), false
	request := connector.APIKeyCreateRequest{Name: record.Name, Group: group, GroupID: groupID, RemainQuota: &remainQuota, UnlimitedQuota: &unlimited}
	if account.Type == storage.ChannelTypeSub2API {
		budget := input.Budget
		request.Quota = &budget
	}
	key, createErr := d.ChannelSvc.CreateAPIKey(ctx, input.ChannelID, request)
	if createErr != nil || key == nil || key.ID <= 0 {
		_ = repo.MarkProbeKeyReview(record.ID)
		return nil, errors.New("探测密钥创建结果待核对，请保留操作编号重试，不会自动重复创建")
	}
	if err := repo.CompleteProbeKeyCreate(record.ID, key.ID); err != nil {
		return nil, errors.New("上游密钥已创建，元数据保存待恢复，请使用原操作编号重试")
	}
	key.Key = ""
	if strings.TrimSpace(key.Name) == "" {
		key.Name = record.Name
	}
	if key.GroupID == nil {
		key.GroupID = groupID
	}
	if strings.TrimSpace(key.Group) == "" {
		key.Group = group
	}
	if strings.TrimSpace(key.GroupName) == "" {
		key.GroupName = group
	}
	return key, nil
}
func resolveHealthProbePlanSource(ctx context.Context, d *Deps, plan *storage.HealthProbePlan, allowRestore bool) error {
	if plan.UpstreamChannelID == 0 || plan.UpstreamKeyID <= 0 {
		return errors.New("必须选择上游渠道和 API Key")
	}
	account, err := d.Channels.FindByID(plan.UpstreamChannelID)
	if err != nil {
		return errors.New("上游渠道不存在")
	}
	key, err := d.ChannelSvc.FindAPIKey(ctx, plan.UpstreamChannelID, plan.UpstreamKeyID)
	if err != nil {
		return errors.New("无法读取选择的上游密钥元数据")
	}
	if !healthProbeKeyUsable(key) || (key.ExpiredTime > 0 && key.ExpiredTime <= time.Now().Unix()) || (key.ExpiresAt != nil && !key.ExpiresAt.After(time.Now())) {
		return errors.New("选择的上游密钥未启用或已过期")
	}
	plan.UpstreamChannelName, plan.UpstreamKeyName = account.Name, key.Name
	plan.ValidatedGroupKey, plan.ValidatedGroupName = healthProbeAPIKeyGroupKey(*key), key.GroupName
	if plan.ValidatedGroupName == "" {
		plan.ValidatedGroupName = key.Group
	}
	if d.DB != nil {
		var record storage.HealthProbeKey
		err := d.DB.Where("upstream_channel_id = ? AND upstream_key_id = ?", plan.UpstreamChannelID, plan.UpstreamKeyID).First(&record).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if err == nil && (record.State == "invalid" || record.AccountVersion != storage.ProbeAccountVersion(account)) && plan.Enabled && allowRestore {
			if !key.UnlimitedQuota && (key.Quota <= 0 || math.IsNaN(key.Quota) || math.IsInf(key.Quota, 0)) {
				return errors.New("探测密钥额度不足，补足额度后再显式启用计划")
			}
			if record.GroupKey != "" && record.GroupKey != plan.ValidatedGroupKey {
				return errors.New("探测密钥上游分组已变化，请核对原分组")
			}
			plan.RestoreValidated = true
		}
	}
	return nil
}

func resolveHealthProbeSource(ctx context.Context, d *Deps, channelID uint, keyID int64) (string, string, error) {
	plan := storage.HealthProbePlan{UpstreamChannelID: channelID, UpstreamKeyID: keyID}
	if err := resolveHealthProbePlanSource(ctx, d, &plan, false); err != nil {
		return "", "", err
	}
	return plan.UpstreamChannelName, plan.UpstreamKeyName, nil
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
	var count int64
	if err := d.DB.Model(&storage.NativeKeyAssociation{}).Where("upstream_channel_id = ? AND upstream_key_id = ? AND retired_at IS NULL", channelID, keyID).Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return errors.New("该密钥存在原生业务关联，不能标记为探测专用")
	}
	return nil
}

var healthProbeSourcesChannelTimeout = 10 * time.Second
var healthProbeSourcesTotalTimeout = 20 * time.Second
var healthProbeSourceHTTPStatus = regexp.MustCompile(`\bstatus ([1-5][0-9]{2})\b`)

// Provider errors may contain credential-bearing URLs or response bodies.
// Return only a safe failure category, never the original provider message.
func healthProbeSourceError(err error) string {
	var networkError net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &networkError) && networkError.Timeout() {
		return "Upstream metadata request timed out. Retry this provider."
	}
	if errors.Is(err, context.Canceled) {
		return "Upstream metadata request was cancelled."
	}
	if status := healthProbeSourceHTTPStatus.FindStringSubmatch(err.Error()); len(status) == 2 {
		return "HTTP " + status[1]
	}
	return "Unable to read upstream metadata. Check the provider login and connection."
}

func listHealthProbeSources(c *gin.Context, d *Deps) {
	var channels []storage.Channel
	groupsOnly := false
	if c.Request.URL.Query().Has("groups_only") {
		value := c.Query("groups_only")
		if len(c.QueryArray("groups_only")) != 1 || value != "true" && value != "false" {
			fail(c, http.StatusBadRequest, errors.New("groups_only must be true or false"))
			return
		}
		groupsOnly = value == "true"
	}
	if c.Request.URL.Query().Has("channel_id") {
		value := c.Query("channel_id")
		id, err := strconv.ParseUint(value, 10, 32)
		if err != nil || id == 0 || len(c.QueryArray("channel_id")) != 1 {
			fail(c, http.StatusBadRequest, errors.New("invalid upstream channel ID"))
			return
		}
		channel, err := d.Channels.FindByID(uint(id))
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, errors.New("upstream channel unavailable"))
			return
		}
		channels = []storage.Channel{*channel}
	} else {
		var err error
		channels, err = d.Channels.List()
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), healthProbeSourcesTotalTimeout)
	defer cancel()
	sources := make([]healthProbeSource, len(channels))
	slots := make(chan struct{}, 4)
	var workers sync.WaitGroup
	for i, channel := range channels {
		workers.Go(func() {
			source := healthProbeSource{ChannelID: channel.ID, ChannelName: channel.Name, ChannelType: channel.Type,
				Groups: []connector.APIKeyGroup{}, Keys: []connector.APIKey{}}
			defer func() { sources[i] = source }()
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				source.Error = healthProbeSourceError(ctx.Err())
				return
			}
			channelCtx, cancel := context.WithTimeout(ctx, healthProbeSourcesChannelTimeout)
			defer cancel()
			if err := channelCtx.Err(); err != nil {
				source.Error = healthProbeSourceError(err)
				return
			}
			groups, groupErr := d.ChannelSvc.ListAPIKeyGroups(channelCtx, channel.ID)
			if groupErr != nil {
				source.Error = healthProbeSourceError(groupErr)
			} else if groups != nil {
				source.Groups = groups
			}
			if groupsOnly {
				return
			}
			for page := 1; ; page++ {
				listErr := channelCtx.Err()
				var keys *connector.APIKeyPage
				if listErr == nil {
					keys, listErr = d.ChannelSvc.ListAPIKeys(channelCtx, channel.ID, connector.APIKeyQuery{Page: page, PageSize: 100})
				}
				if listErr != nil {
					message := healthProbeSourceError(listErr)
					if !slices.Contains(strings.Split(source.Error, "; "), message) {
						source.Error = strings.TrimPrefix(source.Error+"; "+message, "; ")
					}
					break
				}
				if keys == nil {
					break
				}
				for _, key := range keys.Items {
					key.Key = ""
					source.Keys = append(source.Keys, key)
				}
				if len(keys.Items) == 0 || page >= keys.Pages || keys.PageSize > 0 && int64(page*keys.PageSize) >= keys.Total {
					break
				}
			}
		})
	}
	workers.Wait()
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
		ChannelID:   input.ChannelID,
		GroupKey:    input.GroupKey,
		OperationID: input.OperationID,
		Budget:      input.Budget,
	})
	if err != nil {
		fail(c, http.StatusBadRequest, err)
		return
	}
	if record, readErr := storage.NewHealth(d.DB).ProbeKeyOperation(input.OperationID); readErr == nil && record.ProbePlanID != nil {
		var original storage.HealthProbePlan
		if err := d.DB.First(&original, *record.ProbePlanID).Error; err != nil {
			fail(c, http.StatusConflict, errors.New("原探测计划已删除，请从未使用密钥中重新分配"))
			return
		}
		if original.Name != strings.TrimSpace(input.Name) || original.Model != strings.TrimSpace(input.Model) || original.APIFormat != strings.TrimSpace(input.APIFormat) ||
			(input.MaxOutputTokens != nil && original.MaxOutputTokens != input.tokens()) ||
			(input.ReasoningEffort != "" && original.ReasoningEffort != input.ReasoningEffort) {
			fail(c, http.StatusConflict, errors.New("原探测计划参数已变化，请读取原计划"))
			return
		}
		c.JSON(http.StatusCreated, gin.H{"data": gin.H{"plan": original, "key": key}})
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
		MaxOutputTokens:     input.tokens(),
		ReasoningEffort:     input.ReasoningEffort,
	}
	created, err := d.HealthSvc.CreateProbePlan(plan)
	if err == nil && (created == nil || created.ID == 0) {
		err = errors.New("探测计划服务未返回有效计划")
	}
	if err != nil {
		fail(c, http.StatusInternalServerError, errors.New("探测密钥已保留，计划保存失败；可使用原操作重试或从未使用密钥中分配"))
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
		d := nativeReadDeps(c, d)
		start, end, err := healthRange(c)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if c.Query("projection") != "" {
			managedHealthOpsOverview(c, d, start, end)
			return
		}
		cacheKey := healthOverviewCacheKey(c, start, end)
		payload, err := overviewCache.get(c.Request.Context(), cacheKey, func() (any, error) {
			inventory, err := currentNativeInventory(c.Request.Context(), d)
			if err != nil {
				return nil, err
			}
			result, err := d.HealthSvc.OverviewContext(c.Request.Context(), start, end)
			if err != nil {
				return nil, err
			}
			if inventory != nil {
				if inventory.MonitoringGroups == nil {
					return nil, errors.New("native monitoring group inventory unavailable")
				}
				currentChannels := make(map[int64]struct{}, len(inventory.Channels))
				currentGroups := make(map[string]struct{})
				for _, channel := range inventory.Channels {
					currentChannels[channel.ID] = struct{}{}
					for group := range strings.SplitSeq(channel.Group, ",") {
						if name := strings.TrimSpace(group); name != "" {
							currentGroups[name] = struct{}{}
						}
					}
				}
				for i := range result.Channels {
					channel := &result.Channels[i]
					if channel.Target.DownstreamID == inventory.DownstreamID {
						_, exists := currentChannels[channel.Target.DownstreamChannelID]
						// Keep historical records without inventing a retirement time
						// or waiting for the collector to persist the deletion.
						channel.MissingFromInventory = !exists
					}
				}
				groups := result.Groups
				result.Groups = make([]health.GroupOverview, 0, len(groups))
				for _, group := range groups {
					if slices.Contains(inventory.MonitoringGroups, group.Name) {
						if _, referenced := currentGroups[group.Name]; referenced {
							result.Groups = append(result.Groups, group)
						}
					} else {
						group.MissingConfiguration = true
						result.InvalidGroups = append(result.InvalidGroups, group)
					}
				}
			}
			return gin.H{"data": result}, nil
		})
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		c.JSON(http.StatusOK, payload)
	})
	h.GET("/settings", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
		if c.DefaultQuery("sync", "false") == "true" {
			if err := d.HealthSvc.SyncTargets(c.Request.Context()); err != nil {
				fail(c, http.StatusBadGateway, err)
				return
			}
		}
		includeRetired := c.DefaultQuery("include_retired", "false") == "true"
		result, err := d.HealthSvc.Settings(includeRetired)
		if err != nil {
			fail(c, http.StatusInternalServerError, err)
			return
		}
		if !includeRetired {
			inventory, err := currentNativeInventory(c.Request.Context(), d)
			if err != nil {
				fail(c, http.StatusServiceUnavailable, err)
				return
			}
			if inventory != nil {
				if inventory.MonitoringGroups == nil {
					fail(c, http.StatusServiceUnavailable, errors.New("native group inventory unavailable"))
					return
				}
				channelIndexes := make(map[int64]int, len(inventory.Channels))
				for i, channel := range inventory.Channels {
					channelIndexes[channel.ID] = i
				}
				targets := make([]health.SettingsTarget, 0, len(result.Targets))
				for _, target := range result.Targets {
					if target.RetiredAt != nil {
						continue
					}
					if target.DownstreamID == inventory.DownstreamID {
						i, exists := channelIndexes[target.DownstreamChannelID]
						if !exists {
							continue
						}
						channel := inventory.Channels[i]
						groups := storage.HealthTargetGroups(storage.HealthTarget{DownstreamGroups: storage.EncodeHealthTargetGroups(strings.Split(channel.Group, ","))})
						currentGroups := make([]string, 0, len(groups))
						for _, group := range groups {
							if slices.Contains(inventory.MonitoringGroups, group) {
								currentGroups = append(currentGroups, group)
							}
						}
						if len(groups) > 0 && len(currentGroups) == 0 {
							continue
						}
						target.Name = channel.Name
						target.RemoteStatus = channel.Status
						target.DownstreamGroups = currentGroups
						target.HealthTarget.DownstreamGroups = storage.EncodeHealthTargetGroups(currentGroups)
					}
					targets = append(targets, target)
				}
				// Project current inventory into this response only. Historical
				// targets, memberships and monitoring settings remain stored.
				result.Targets = targets
			}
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
		if err := input.validate(plan.Model, plan.APIFormat); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		err := resolveHealthProbePlanSource(c.Request.Context(), d, &plan, false)
		if err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		if err := validateProbeOnlyKeyBinding(d, input.UpstreamChannelID, input.UpstreamKeyID, input.ProbeOnly); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}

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
		var payload json.RawMessage
		if err := c.ShouldBindJSON(&payload); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		var input healthProbePlanInput
		if err := json.Unmarshal(payload, &input); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(payload, &fields); err != nil {
			fail(c, http.StatusBadRequest, err)
			return
		}
		var updated *storage.HealthProbePlan
		if _, hasModel := fields["model"]; hasModel && len(fields) == 1 {
			model := strings.TrimSpace(input.Model)
			if model == "" {
				fail(c, http.StatusBadRequest, errors.New("探测模型不能为空"))
				return
			}
			// Keep source IDs, format and switches in the database. A model-only
			// edit must not enumerate supplier keys or replace unrelated fields.
			updated, err = d.HealthSvc.UpdateProbePlanModel(uint(id), model)
		} else {
			plan := buildHealthProbePlanSnapshot(input, "", "")
			if err := input.validate(plan.Model, plan.APIFormat); err != nil {
				fail(c, http.StatusBadRequest, err)
				return
			}
			sourceErr := resolveHealthProbePlanSource(c.Request.Context(), d, &plan, true)
			if sourceErr != nil {
				fail(c, http.StatusBadRequest, sourceErr)
				return
			}
			if err := validateProbeOnlyKeyBinding(d, input.UpstreamChannelID, input.UpstreamKeyID, input.ProbeOnly); err != nil {
				fail(c, http.StatusBadRequest, err)
				return
			}

			plan.ID = uint(id)
			updated, err = d.HealthSvc.UpdateProbePlan(plan)
		}
		if errors.Is(err, connector.ErrProbeOptions) {
			fail(c, http.StatusBadRequest, err)
			return
		}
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
		if errors.Is(err, storage.ErrDemandAssignment) {
			fail(c, http.StatusBadRequest, err)
			return
		}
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
			if errors.Is(err, storage.ErrDemandAssignment) {
				status = http.StatusBadRequest
			}
			if errors.Is(err, gorm.ErrRecordNotFound) {
				status = http.StatusNotFound
			}
			fail(c, status, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"data": gin.H{"updated": len(updates)}})
	})
	h.GET("/targets", func(c *gin.Context) {
		d := nativeReadDeps(c, d)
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
		if c.Request.ContentLength != 0 {
			var input struct {
				PassiveOnly bool      `json:"passive_only"`
				Start       time.Time `json:"start"`
				End         time.Time `json:"end"`
			}
			if err := c.ShouldBindJSON(&input); err != nil || !input.PassiveOnly || input.Start.IsZero() || !input.Start.Before(input.End) || input.End.Sub(input.Start) > 15*time.Minute || input.End.After(time.Now()) {
				fail(c, http.StatusBadRequest, errors.New("被动回补需指定 passive_only 和不超过 15 分钟的历史窗口"))
				return
			}
			collector, ok := d.HealthSvc.(interface {
				BackfillPassiveRange(context.Context, time.Time, time.Time) (int64, bool, error)
			})
			if !ok {
				fail(c, http.StatusServiceUnavailable, errors.New("被动回补暂不可用"))
				return
			}
			inserted, complete, err := collector.BackfillPassiveRange(c.Request.Context(), input.Start, input.End)
			if err != nil {
				fail(c, http.StatusBadGateway, err)
				return
			}
			c.JSON(http.StatusOK, gin.H{"data": gin.H{"passive_only": true, "inserted": inserted, "complete": complete}})
			return
		}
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
		d := nativeReadDeps(c, d)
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
		d := nativeReadDeps(c, d)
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
		d := nativeReadDeps(c, d)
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
	if scope, exists := c.Get(nativeReadScopeKey); exists {
		base := strconv.FormatInt(start.Unix(), 10) + ":" + strconv.FormatInt(end.Unix(), 10)
		if c.Query("start") == "" && c.Query("end") == "" {
			base = "window:" + c.DefaultQuery("window", "1h")
		}
		return fmt.Sprintf("%s:scope:%v", base, scope)
	}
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
