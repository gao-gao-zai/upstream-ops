import type {
  HealthSettings,
  HealthTarget,
  HealthThresholdPolicy,
} from '@/lib/api-types'

export function cloneThresholds(
  value: HealthThresholdPolicy
): HealthThresholdPolicy {
  const observationFilter = value.observation_filter ?? {
    ignored_status_codes: [400, 401, 403, 404, 422, 429],
    ignore_client_cancelled: true,
  }
  return {
    ...value,
    observation_filter: {
      ...observationFilter,
      ignored_status_codes: [...observationFilter.ignored_status_codes],
    },
    unknown: { ...value.unknown },
    open: { ...value.open },
    degraded: { ...value.degraded },
    half_open: { ...value.half_open },
    healthy: { ...value.healthy },
  }
}

export function createHealthSettingsDraft(settings: HealthSettings) {
  const targets = settings.targets
    .filter((target) => !target.retired_at)
    .map((target) => ({
      ...target,
      strategy_healthy_states: [...(target.strategy_healthy_states ?? [])],
      probe_plan_id: target.probe_plan_id ?? null,
      threshold_overrides: target.threshold_overrides
        ? cloneThresholds(target.threshold_overrides)
        : null,
      effective_thresholds: cloneThresholds(target.effective_thresholds),
    }))
  const defaults = {
    ...settings.defaults,
    thresholds: cloneThresholds(settings.defaults.thresholds),
  }
  return { defaults, targets }
}

export type HealthSettingsSnapshot = {
  body: string | null
  thresholds: string
}

// The preview and update handlers accept the same input. Compare only fields
// we send, not derived values or metadata returned by GET.
export function healthSettingsSnapshot(
  defaults: HealthSettings['defaults'],
  targets: HealthTarget[]
): HealthSettingsSnapshot {
  const channels = targets.map((target) => ({
    id: target.id,
    enabled: target.enabled,
    probe_plan_id: target.probe_plan_id ?? null,
    auto_backfill_enabled: false,
    backfill_model: '',
    backfill_api_format: '',
    backfill_probe_group: '',
    strategy_healthy_states: target.strategy_healthy_states,
    threshold_overrides: target.threshold_overrides ?? null,
    overrides: {
      backfill_delay_seconds: target.backfill_delay_seconds_override ?? null,
      stale_after_seconds: null,
      availability_degraded: null,
      availability_open: null,
      ttft_degraded_ms: null,
      poll_interval_seconds: target.poll_interval_seconds_override ?? null,
    },
  }))

  // Radix unmounts hidden controls. A cleared field is NaN in the draft and
  // must never become a JSON null (which explicitly removes an override).
  let incomplete = false
  const body = JSON.stringify({ defaults, channels }, (_key, value) => {
    if (typeof value === 'number' && !Number.isFinite(value)) incomplete = true
    return value
  })
  return {
    body: incomplete ? null : body,
    thresholds: JSON.stringify({
      defaults: defaults.thresholds,
      targets: channels.map(({ id, threshold_overrides }) => ({
        id,
        thresholds: threshold_overrides,
      })),
    }),
  }
}
