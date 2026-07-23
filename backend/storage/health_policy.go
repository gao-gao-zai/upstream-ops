package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

const HealthIgnoredStatusCodesMax = 64

type HealthThresholdPolicy struct {
	EvaluationWindowSeconds int                      `json:"evaluation_window_seconds"`
	ObservationFilter       *HealthObservationFilter `json:"observation_filter"`
	Unknown                 HealthUnknownThresholds  `json:"unknown"`
	Open                    HealthOpenThresholds     `json:"open"`
	Degraded                HealthDegradedThresholds `json:"degraded"`
	HalfOpen                HealthHalfOpenThresholds `json:"half_open"`
	Healthy                 HealthHealthyThresholds  `json:"healthy"`
}

type HealthObservationFilter struct {
	IgnoredStatusCodes    []int `json:"ignored_status_codes"`
	IgnoreClientCancelled bool  `json:"ignore_client_cancelled"`
}

type HealthUnknownThresholds struct {
	StaleAfterSeconds int `json:"stale_after_seconds"`
	MinimumSamples    int `json:"minimum_samples"`
}

type HealthOpenThresholds struct {
	AvailabilityEnter        float64 `json:"availability_enter"`
	MinimumSamples           int     `json:"minimum_samples"`
	ConsecutiveFailures      int     `json:"consecutive_failures"`
	ConsecutiveAuthFailures  int     `json:"consecutive_auth_failures"`
	ConsecutiveQuotaFailures int     `json:"consecutive_quota_failures"`
	EnterForSeconds          int     `json:"enter_for_seconds"`
}

type HealthDegradedThresholds struct {
	AvailabilityEnter float64 `json:"availability_enter"`
	MinimumSamples    int     `json:"minimum_samples"`
	MinimumFailures   int     `json:"minimum_failures"`
	TTFTEnterMS       int64   `json:"ttft_enter_ms"`
	EnterForSeconds   int     `json:"enter_for_seconds"`
}

type HealthHalfOpenThresholds struct {
	OpenCooldownSeconds       int `json:"open_cooldown_seconds"`
	ConsecutiveProbeSuccesses int `json:"consecutive_probe_successes"`
	ObservationSeconds        int `json:"observation_seconds"`
	MaximumFailures           int `json:"maximum_failures"`
}

type HealthHealthyThresholds struct {
	AvailabilityRecover  float64 `json:"availability_recover"`
	TTFTRecoverMS        int64   `json:"ttft_recover_ms"`
	ConsecutiveSuccesses int     `json:"consecutive_successes"`
	RecoverForSeconds    int     `json:"recover_for_seconds"`
}

func DefaultHealthThresholdPolicy() HealthThresholdPolicy {
	return HealthThresholdPolicy{
		EvaluationWindowSeconds: 300,
		ObservationFilter: &HealthObservationFilter{
			IgnoredStatusCodes:    []int{400, 401, 403, 404, 422, 429},
			IgnoreClientCancelled: true,
		},
		Unknown: HealthUnknownThresholds{
			StaleAfterSeconds: 300,
			MinimumSamples:    1,
		},
		Open: HealthOpenThresholds{
			AvailabilityEnter:        0.80,
			MinimumSamples:           20,
			ConsecutiveFailures:      3,
			ConsecutiveAuthFailures:  2,
			ConsecutiveQuotaFailures: 2,
		},
		Degraded: HealthDegradedThresholds{
			AvailabilityEnter: 0.95,
			MinimumSamples:    10,
			MinimumFailures:   2,
			TTFTEnterMS:       8000,
		},
		HalfOpen: HealthHalfOpenThresholds{
			OpenCooldownSeconds:       120,
			ConsecutiveProbeSuccesses: 3,
			ObservationSeconds:        600,
			MaximumFailures:           0,
		},
		Healthy: HealthHealthyThresholds{
			AvailabilityRecover:  0.98,
			TTFTRecoverMS:        6000,
			ConsecutiveSuccesses: 5,
			RecoverForSeconds:    600,
		},
	}
}

func NormalizeHealthThresholdPolicy(policy *HealthThresholdPolicy) {
	defaults := DefaultHealthThresholdPolicy()
	if policy.EvaluationWindowSeconds <= 0 {
		policy.EvaluationWindowSeconds = defaults.EvaluationWindowSeconds
	}
	if policy.ObservationFilter == nil {
		policy.ObservationFilter = defaults.ObservationFilter
	} else {
		filter := *policy.ObservationFilter
		if filter.IgnoredStatusCodes == nil {
			filter.IgnoredStatusCodes = append([]int(nil), defaults.ObservationFilter.IgnoredStatusCodes...)
		} else {
			codes := make([]int, len(filter.IgnoredStatusCodes))
			copy(codes, filter.IgnoredStatusCodes)
			sort.Ints(codes)
			filter.IgnoredStatusCodes = make([]int, 0, len(codes))
			for _, code := range codes {
				if len(filter.IgnoredStatusCodes) == 0 || filter.IgnoredStatusCodes[len(filter.IgnoredStatusCodes)-1] != code {
					filter.IgnoredStatusCodes = append(filter.IgnoredStatusCodes, code)
				}
			}
		}
		policy.ObservationFilter = &filter
	}
	if policy.Unknown.StaleAfterSeconds <= 0 {
		policy.Unknown.StaleAfterSeconds = defaults.Unknown.StaleAfterSeconds
	}
	if policy.Unknown.MinimumSamples <= 0 {
		policy.Unknown.MinimumSamples = defaults.Unknown.MinimumSamples
	}
	if policy.Open.AvailabilityEnter <= 0 || policy.Open.AvailabilityEnter >= 1 {
		policy.Open.AvailabilityEnter = defaults.Open.AvailabilityEnter
	}
	if policy.Open.MinimumSamples <= 0 {
		policy.Open.MinimumSamples = defaults.Open.MinimumSamples
	}
	if policy.Open.ConsecutiveFailures <= 0 {
		policy.Open.ConsecutiveFailures = defaults.Open.ConsecutiveFailures
	}
	if policy.Open.ConsecutiveAuthFailures <= 0 {
		policy.Open.ConsecutiveAuthFailures = defaults.Open.ConsecutiveAuthFailures
	}
	if policy.Open.ConsecutiveQuotaFailures <= 0 {
		policy.Open.ConsecutiveQuotaFailures = defaults.Open.ConsecutiveQuotaFailures
	}
	if policy.Open.EnterForSeconds < 0 {
		policy.Open.EnterForSeconds = defaults.Open.EnterForSeconds
	}
	if policy.Degraded.AvailabilityEnter <= 0 || policy.Degraded.AvailabilityEnter > 1 {
		policy.Degraded.AvailabilityEnter = defaults.Degraded.AvailabilityEnter
	}
	if policy.Degraded.MinimumSamples <= 0 {
		policy.Degraded.MinimumSamples = defaults.Degraded.MinimumSamples
	}
	if policy.Degraded.MinimumFailures <= 0 {
		policy.Degraded.MinimumFailures = defaults.Degraded.MinimumFailures
	}
	if policy.Degraded.TTFTEnterMS <= 0 {
		policy.Degraded.TTFTEnterMS = defaults.Degraded.TTFTEnterMS
	}
	if policy.Degraded.EnterForSeconds < 0 {
		policy.Degraded.EnterForSeconds = defaults.Degraded.EnterForSeconds
	}
	if policy.HalfOpen.OpenCooldownSeconds < 0 {
		policy.HalfOpen.OpenCooldownSeconds = defaults.HalfOpen.OpenCooldownSeconds
	}
	if policy.HalfOpen.ConsecutiveProbeSuccesses <= 0 {
		policy.HalfOpen.ConsecutiveProbeSuccesses = defaults.HalfOpen.ConsecutiveProbeSuccesses
	}
	if policy.HalfOpen.ObservationSeconds <= 0 {
		policy.HalfOpen.ObservationSeconds = defaults.HalfOpen.ObservationSeconds
	}
	if policy.HalfOpen.MaximumFailures < 0 {
		policy.HalfOpen.MaximumFailures = defaults.HalfOpen.MaximumFailures
	}
	if policy.Healthy.AvailabilityRecover <= 0 || policy.Healthy.AvailabilityRecover > 1 {
		policy.Healthy.AvailabilityRecover = defaults.Healthy.AvailabilityRecover
	}
	if policy.Healthy.TTFTRecoverMS <= 0 {
		policy.Healthy.TTFTRecoverMS = defaults.Healthy.TTFTRecoverMS
	}
	if policy.Healthy.ConsecutiveSuccesses <= 0 {
		policy.Healthy.ConsecutiveSuccesses = defaults.Healthy.ConsecutiveSuccesses
	}
	if policy.Healthy.RecoverForSeconds < 0 {
		policy.Healthy.RecoverForSeconds = defaults.Healthy.RecoverForSeconds
	}
}

func ValidateHealthThresholdPolicy(policy HealthThresholdPolicy, pollIntervalSeconds int) error {
	NormalizeHealthThresholdPolicy(&policy)
	if policy.EvaluationWindowSeconds < 30 || policy.EvaluationWindowSeconds > 86400 {
		return errors.New("健康评估窗口必须在 30 秒到 24 小时之间")
	}
	if len(policy.ObservationFilter.IgnoredStatusCodes) > HealthIgnoredStatusCodesMax {
		return fmt.Errorf("忽略状态码最多允许 %d 个", HealthIgnoredStatusCodesMax)
	}
	for _, code := range policy.ObservationFilter.IgnoredStatusCodes {
		if code < 100 || code > 599 {
			return fmt.Errorf("忽略状态码 %d 必须在 100 到 599 之间", code)
		}
	}
	if policy.Unknown.StaleAfterSeconds <= 0 || policy.Unknown.MinimumSamples <= 0 {
		return errors.New("未知状态的数据过期时间和最小样本数必须大于 0")
	}
	if pollIntervalSeconds > 0 && policy.Unknown.StaleAfterSeconds < pollIntervalSeconds*2 {
		return errors.New("数据过期时间不能小于采集间隔的 2 倍")
	}
	if policy.Open.AvailabilityEnter <= 0 || policy.Open.AvailabilityEnter >= 1 ||
		policy.Degraded.AvailabilityEnter <= 0 || policy.Degraded.AvailabilityEnter > 1 ||
		policy.Healthy.AvailabilityRecover <= 0 || policy.Healthy.AvailabilityRecover > 1 ||
		policy.Open.AvailabilityEnter >= policy.Degraded.AvailabilityEnter ||
		policy.Degraded.AvailabilityEnter >= policy.Healthy.AvailabilityRecover {
		return errors.New("可用率必须满足故障阈值 < 降级阈值 < 健康恢复阈值")
	}
	if policy.Open.MinimumSamples <= 0 || policy.Open.ConsecutiveFailures <= 0 ||
		policy.Open.ConsecutiveAuthFailures <= 0 || policy.Open.ConsecutiveQuotaFailures <= 0 ||
		policy.Open.EnterForSeconds < 0 {
		return errors.New("故障状态阈值无效")
	}
	if policy.Degraded.MinimumSamples <= 0 || policy.Degraded.MinimumFailures <= 0 ||
		policy.Degraded.TTFTEnterMS <= 0 || policy.Degraded.EnterForSeconds < 0 {
		return errors.New("降级状态阈值无效")
	}
	if policy.Healthy.TTFTRecoverMS <= 0 || policy.Healthy.TTFTRecoverMS >= policy.Degraded.TTFTEnterMS ||
		policy.Healthy.ConsecutiveSuccesses <= 0 || policy.Healthy.RecoverForSeconds < 0 {
		return errors.New("健康恢复阈值必须严于降级阈值")
	}
	if policy.HalfOpen.OpenCooldownSeconds < 0 || policy.HalfOpen.ConsecutiveProbeSuccesses <= 0 ||
		policy.HalfOpen.ObservationSeconds <= 0 || policy.HalfOpen.MaximumFailures < 0 {
		return errors.New("恢复观察阈值无效")
	}
	if pollIntervalSeconds > 0 && policy.HalfOpen.ObservationSeconds < pollIntervalSeconds*2 {
		return errors.New("恢复观察时间不能小于采集间隔的 2 倍")
	}
	return nil
}

func EncodeHealthThresholdPolicy(policy HealthThresholdPolicy) string {
	NormalizeHealthThresholdPolicy(&policy)
	data, _ := json.Marshal(policy)
	return string(data)
}

func DecodeHealthThresholdPolicy(raw string, fallback HealthThresholdPolicy) HealthThresholdPolicy {
	policy := cloneHealthThresholdPolicy(fallback)
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &policy); err != nil {
			policy = cloneHealthThresholdPolicy(fallback)
		}
	}
	NormalizeHealthThresholdPolicy(&policy)
	return policy
}

func cloneHealthThresholdPolicy(policy HealthThresholdPolicy) HealthThresholdPolicy {
	if policy.ObservationFilter == nil {
		return policy
	}
	filter := *policy.ObservationFilter
	if filter.IgnoredStatusCodes != nil {
		filter.IgnoredStatusCodes = append([]int{}, filter.IgnoredStatusCodes...)
	}
	policy.ObservationFilter = &filter
	return policy
}

func HealthThresholdPolicyFromLegacy(settings HealthSettings) HealthThresholdPolicy {
	policy := DefaultHealthThresholdPolicy()
	if settings.StaleAfterSeconds > 0 {
		policy.Unknown.StaleAfterSeconds = settings.StaleAfterSeconds
	}
	if settings.AvailabilityOpen > 0 {
		policy.Open.AvailabilityEnter = settings.AvailabilityOpen
	}
	if settings.AvailabilityDegraded > 0 {
		policy.Degraded.AvailabilityEnter = settings.AvailabilityDegraded
	}
	if settings.TTFTDegradedMS > 0 {
		policy.Degraded.TTFTEnterMS = settings.TTFTDegradedMS
		if policy.Healthy.TTFTRecoverMS >= policy.Degraded.TTFTEnterMS {
			policy.Healthy.TTFTRecoverMS = policy.Degraded.TTFTEnterMS * 3 / 4
		}
	}
	NormalizeHealthThresholdPolicy(&policy)
	return policy
}

func ApplyHealthThresholdPolicyLegacyFields(settings *HealthSettings) {
	settings.StaleAfterSeconds = settings.Thresholds.Unknown.StaleAfterSeconds
	settings.AvailabilityOpen = settings.Thresholds.Open.AvailabilityEnter
	settings.AvailabilityDegraded = settings.Thresholds.Degraded.AvailabilityEnter
	settings.TTFTDegradedMS = settings.Thresholds.Degraded.TTFTEnterMS
}

func ApplyHealthTargetThresholdLegacyFields(target *HealthTarget) {
	target.StaleAfterSeconds = target.EffectiveThresholds.Unknown.StaleAfterSeconds
	target.AvailabilityOpen = target.EffectiveThresholds.Open.AvailabilityEnter
	target.AvailabilityDegraded = target.EffectiveThresholds.Degraded.AvailabilityEnter
	target.TTFTDegradedMS = target.EffectiveThresholds.Degraded.TTFTEnterMS
}

func HealthThresholdPolicyOverrideFromLegacy(target HealthTarget, defaults HealthThresholdPolicy) *HealthThresholdPolicy {
	hasOverride := target.StaleAfterSecondsOverride != nil ||
		target.AvailabilityDegradedOverride != nil ||
		target.AvailabilityOpenOverride != nil ||
		target.TTFTDegradedMSOverride != nil
	if !hasOverride {
		return nil
	}
	policy := defaults
	if target.StaleAfterSecondsOverride != nil {
		policy.Unknown.StaleAfterSeconds = *target.StaleAfterSecondsOverride
	}
	if target.AvailabilityOpenOverride != nil {
		policy.Open.AvailabilityEnter = *target.AvailabilityOpenOverride
	}
	if target.AvailabilityDegradedOverride != nil {
		policy.Degraded.AvailabilityEnter = *target.AvailabilityDegradedOverride
	}
	if target.TTFTDegradedMSOverride != nil {
		policy.Degraded.TTFTEnterMS = *target.TTFTDegradedMSOverride
		if policy.Healthy.TTFTRecoverMS >= policy.Degraded.TTFTEnterMS {
			policy.Healthy.TTFTRecoverMS = policy.Degraded.TTFTEnterMS * 3 / 4
		}
	}
	NormalizeHealthThresholdPolicy(&policy)
	return &policy
}

func FormatHealthThresholdPolicyError(prefix string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", prefix, err)
}
