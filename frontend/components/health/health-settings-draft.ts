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
      // The editor has one plan selector. Keep the original demand ID so
      // switching back to continuous or unassigning can explicitly clear it.
      probe_plan_id: target.demand_probe_plan_id ?? target.probe_plan_id ?? null,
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

type SettingsSection = 'timing' | 'probe-intervals' | 'execution' | 'thresholds'
type SettingsIssue = {
  targetID: number | null
  section: SettingsSection
  message: string
}

export type HealthSettingsSnapshot = {
  body: string | null
  thresholds: string
  issue: SettingsIssue | null
  invalidRange: boolean
}

function integer(label: string, value: number, min: number, max?: number) {
  if (Number.isSafeInteger(value) && value >= min && (max == null || value <= max)) {
    return null
  }
  const range = max == null ? `至少为 ${min}` : `在 ${min}–${max} 之间`
  return `${label}须为整数，${range}`
}

function thresholdError(policy: HealthThresholdPolicy, poll: number) {
  const { unknown, open, degraded, half_open, healthy } = policy
  const [low, middle, high] = [
    open.availability_enter,
    degraded.availability_enter,
    healthy.availability_recover,
  ]
  return (
    integer('评估窗口（秒）', policy.evaluation_window_seconds, 30, 86400) ??
    integer('样本过期（秒）', unknown.stale_after_seconds, 2 * poll) ??
    integer('最小有效样本', unknown.minimum_samples, 1) ??
    (!(low > 0) ? '故障状态的保守可用率须大于 0%' : null) ??
    (!Number.isFinite(middle) ? '请填写降级状态的可用率' : null) ??
    (!(high > 0 && high <= 1) ? '恢复可用率须大于 0% 且不超过 100%' : null) ??
    (low >= middle ? '故障状态的保守可用率须低于降级状态的可用率' : null) ??
    (middle >= high ? '降级状态的可用率须低于恢复可用率' : null) ??
    integer('故障状态的统计最小样本', open.minimum_samples, 1) ??
    integer('连续普通失败', open.consecutive_failures, 1) ??
    integer('连续鉴权失败', open.consecutive_auth_failures, 1) ??
    integer('连续额度失败', open.consecutive_quota_failures, 1) ??
    integer('故障状态的持续命中（秒）', open.enter_for_seconds, 0) ??
    integer('降级状态的统计最小样本', degraded.minimum_samples, 1) ??
    integer('最小失败数', degraded.minimum_failures, 1) ??
    integer('TTFT P95（ms）', degraded.ttft_enter_ms, 1) ??
    integer('降级状态的持续命中（秒）', degraded.enter_for_seconds, 0) ??
    integer('故障冷却（秒）', half_open.open_cooldown_seconds, 0) ??
    integer('连续探测成功', half_open.consecutive_probe_successes, 1) ??
    integer('观察时间（秒）', half_open.observation_seconds, 2 * poll) ??
    integer('允许失败数', half_open.maximum_failures, 0) ??
    integer('恢复 TTFT（ms）', healthy.ttft_recover_ms, 1) ??
    (healthy.ttft_recover_ms >= degraded.ttft_enter_ms
      ? '恢复 TTFT 须低于降级状态的 TTFT P95'
      : null) ??
    integer('连续成功次数', healthy.consecutive_successes, 1) ??
    integer('稳定持续（秒）', healthy.recover_for_seconds, 0)
  )
}

// Radix unmounts hidden editors. Check raw values before normalization can
// replace them, and keep the first failure attached to its original editor.
function firstIssue(d: HealthSettings['defaults'], targets: HealthTarget[]): SettingsIssue | null {
  function globalIssue(section: SettingsSection, error: string): SettingsIssue {
    return { targetID: null, section, message: `全局默认 · ${error}` }
  }
  const timing =
    integer('健康数据采集间隔（秒）', d.poll_interval_seconds, 10, 3600) ??
    integer('无请求多久后开始探测（秒）', d.backfill_delay_seconds, 1)
  if (timing) return globalIssue('timing', timing)
  const interval =
    integer('健康探测间隔（秒）', d.backfill_interval_healthy_seconds, 10, 3600) ??
    integer('降级探测间隔（秒）', d.backfill_interval_degraded_seconds, 10, 3600) ??
    integer('故障探测间隔（秒）', d.backfill_interval_open_seconds, 10, 3600) ??
    integer('恢复观察间隔（秒）', d.backfill_interval_half_open_seconds, 10, 3600) ??
    integer('未知探测间隔（秒）', d.backfill_interval_unknown_seconds, 10, 3600)
  if (interval) return globalIssue('probe-intervals', interval)
  const execution =
    integer('同时执行的探测计划', d.probe_concurrency, 1, 10) ??
    integer('单计划超时（秒）', d.probe_timeout_seconds, 5, 120) ??
    integer('整轮采集超时（秒）', d.collect_timeout_seconds, 60, 900)
  if (execution) return globalIssue('execution', execution)
  const globalError = thresholdError(d.thresholds, d.poll_interval_seconds)
  if (globalError) return globalIssue('thresholds', globalError)

  for (const target of targets) {
    const delay = target.backfill_delay_seconds_override
    const poll = target.poll_interval_seconds_override ?? d.poll_interval_seconds
    const timingError =
      (delay == null ? null : integer('无请求多久后开始探测（秒）', delay, 1)) ??
      integer('采集间隔（秒）', poll, 10, 3600)
    // buildHealthSettingsUpdates validates a channel policy only when supplied.
    const error = timingError ?? (target.threshold_overrides
      ? thresholdError(target.threshold_overrides, poll)
      : null)
    if (error) {
      return {
        targetID: target.id,
        section: timingError ? 'timing' : 'thresholds',
        message: `${target.name} (#${target.id}) · ${error}`,
      }
    }
  }
  return null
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
    probe_plan_id: target.demand_probe_group ? null : target.probe_plan_id ?? null,
    ...(target.demand_probe_group || target.demand_probe_plan_id
      ? {
          demand_probe_plan_id: target.demand_probe_group ? target.probe_plan_id : null,
          demand_probe_group: target.demand_probe_group || '',
        }
      : {}),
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
  const issue = firstIssue(defaults, targets)
  return {
    body: incomplete ? null : body,
    issue,
    invalidRange: issue != null,
    thresholds: JSON.stringify({
      defaults: defaults.thresholds,
      targets: channels.map(({ id, threshold_overrides }) => ({
        id,
        thresholds: threshold_overrides,
      })),
    }),
  }
}
