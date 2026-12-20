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
  invalidRange: boolean
}

function integer(value: number, min: number, max = Number.MAX_SAFE_INTEGER) {
  return Number.isSafeInteger(value) && value >= min && value <= max
}

// Validate the raw draft before prepareHealthSettings / NormalizeHealthThresholdPolicy
// can replace invalid numbers with legacy or default values. Radix unmounts
// collapsed editors, so native form validation alone cannot protect these fields.
function validThresholds(policy: HealthThresholdPolicy, pollSeconds: number) {
  const { unknown, open, degraded, half_open, healthy } = policy
  return (
    integer(policy.evaluation_window_seconds, 30, 86400) &&
    integer(unknown.stale_after_seconds, 2 * pollSeconds) &&
    integer(unknown.minimum_samples, 1) &&
    0 < open.availability_enter &&
    open.availability_enter < degraded.availability_enter &&
    degraded.availability_enter < healthy.availability_recover &&
    healthy.availability_recover <= 1 &&
    integer(open.minimum_samples, 1) &&
    integer(open.consecutive_failures, 1) &&
    integer(open.consecutive_auth_failures, 1) &&
    integer(open.consecutive_quota_failures, 1) &&
    integer(open.enter_for_seconds, 0) &&
    integer(degraded.minimum_samples, 1) &&
    integer(degraded.minimum_failures, 1) &&
    integer(degraded.ttft_enter_ms, 1) &&
    integer(degraded.enter_for_seconds, 0) &&
    integer(half_open.open_cooldown_seconds, 0) &&
    integer(half_open.consecutive_probe_successes, 1) &&
    integer(half_open.observation_seconds, 2 * pollSeconds) &&
    integer(half_open.maximum_failures, 0) &&
    integer(healthy.ttft_recover_ms, 1) &&
    healthy.ttft_recover_ms < degraded.ttft_enter_ms &&
    integer(healthy.consecutive_successes, 1) &&
    integer(healthy.recover_for_seconds, 0)
  )
}

function validNumbers(
  defaults: HealthSettings['defaults'],
  targets: HealthTarget[]
) {
  const intervals = [
    defaults.poll_interval_seconds,
    defaults.backfill_interval_healthy_seconds,
    defaults.backfill_interval_degraded_seconds,
    defaults.backfill_interval_open_seconds,
    defaults.backfill_interval_half_open_seconds,
    defaults.backfill_interval_unknown_seconds,
  ]
  return (
    intervals.every((value) => integer(value, 10, 3600)) &&
    integer(defaults.backfill_delay_seconds, 1) &&
    integer(defaults.probe_concurrency, 1, 10) &&
    integer(defaults.probe_timeout_seconds, 5, 120) &&
    integer(defaults.collect_timeout_seconds, 60, 900) &&
    validThresholds(defaults.thresholds, defaults.poll_interval_seconds) &&
    targets.every((target) => {
      const delay = target.backfill_delay_seconds_override
      const poll =
        target.poll_interval_seconds_override ?? defaults.poll_interval_seconds
      // buildHealthSettingsUpdates validates a channel policy only when supplied.
      return (
        (delay == null || integer(delay, 1)) &&
        integer(poll, 10, 3600) &&
        (target.threshold_overrides == null ||
          validThresholds(target.threshold_overrides, poll))
      )
    })
  )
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
    invalidRange: !validNumbers(defaults, targets),
    thresholds: JSON.stringify({
      defaults: defaults.thresholds,
      targets: channels.map(({ id, threshold_overrides }) => ({
        id,
        thresholds: threshold_overrides,
      })),
    }),
  }
}
