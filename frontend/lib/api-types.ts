/**
 * API response shapes for UpstreamOps backend.
 * Keep in sync with backend/storage/*.go and backend/api/*.go.
 */

export type ChannelType = "newapi" | "sub2api"

export type CredentialMode = "password" | "token"

export type RechargeMultiplierMode = "divide" | "multiply"

export type NotificationChannelType =
  | "telegram"
  | "webhook"
  | "email"
  | "wecom"
  | "dingtalk"
  | "feishu"
  | "serverchan3"

export type CaptchaChallengeType = "turnstile" | "geetest_v3" | "geetest_v4"

export type CaptchaProviderType =
  | "capsolver"
  | "2captcha"
  | "anticaptcha"
  | "yescaptcha"
  | "flaresolverr"

export type MonitorJob = "login" | "balance" | "rates"

export type NotificationEvent =
  | "downstream_group_fault"
  | "downstream_group_recovered"
  | "balance_low"
  | "rate_changed"
  | "rate_structure_changed"
  | "rate_added"
  | "rate_removed"
  | "announcement"
  | "login_failed"
  | "captcha_failed"
  | "monitor_failed"
  | "subscription_daily_remaining_low"
  | "subscription_weekly_remaining_low"
  | "subscription_monthly_remaining_low"
  | "subscription_expiring"

export interface Channel {
  id: number
  name: string
  type: ChannelType
  site_url: string
  relay_urls?: string[] | null
  username: string
  sort_order: number
  user_id?: string
  credential_mode: CredentialMode
  login_extra_params: string
  captcha_type: CaptchaChallengeType
  turnstile_enabled: boolean
  ignore_announcements: boolean
  subscription_enabled: boolean
  catfk_url?: string
  catfk_contact?: string
  proxy_enabled: boolean
  captcha_config_id?: number | null
  balance_threshold: number
  recharge_multiplier?: number | null
  recharge_multiplier_mode: RechargeMultiplierMode
  monitor_enabled: boolean
  last_balance?: number | null
  last_balance_at?: string | null
  today_cost?: number | null
  total_cost?: number | null
  last_error?: string
  created_at: string
  updated_at: string
}

export interface ChannelPage {
  items: Channel[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface CaptchaConfig {
  id: number
  name: string
  type: CaptchaProviderType
  endpoint?: string
  extra?: string
  enabled: boolean
  proxy_enabled: boolean
  last_balance?: number | null
  balance_unit?: string
  balance_at?: string | null
  balance_error?: string
  created_at: string
  updated_at: string
}

export interface RateSnapshot {
  id: number
  channel_id: number
  group_id?: number | null
  model_name: string
  description?: string
  ratio: number
  initial_ratio?: number | null
  completion_ratio: number
  key_count: number
  first_seen_at: string
  last_seen_at: string
}

export type RateScope = "all" | "with_key" | "bound"

export interface DownstreamBindingRef {
  downstream_channel_id: number
  downstream_channel_name: string
  groups: string[]
}

export interface RateGroupView extends RateSnapshot {
  upstream_name: string
  upstream_type: string
  bindings: DownstreamBindingRef[]
}

export interface RateChangeLog {
  id: number
  channel_id: number
  model_name: string
  old_ratio: number | null
  new_ratio: number
  old_completion_ratio?: number | null
  new_completion_ratio?: number
  changed_at: string
  initial_ratio?: number | null
  current_ratio?: number | null
  key_count: number
  upstream_name: string
  upstream_type: string
  bindings: DownstreamBindingRef[]
}

export interface RateChangeLogPage {
  items: RateChangeLog[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface BalanceSnapshot {
  id: number
  channel_id: number
  balance: number
  sampled_at: string
}

export interface NotificationSubscription {
  channel_ids: number[]
  mode: "all" | "groups"
  groups?: string[]
  events?: NotificationEvent[]
}

export interface NotificationChannel {
  group_alerts?: string
  id: number
  name: string
  type: NotificationChannelType
  enabled: boolean
  proxy_enabled: boolean
  subscriptions?: string
  created_at: string
  updated_at: string
}

export interface NotificationLog {
  id: number
  channel_id: number
  upstream_channel_id?: number
  channel_name?: string
  channel_type?: string
  event: NotificationEvent
  subject: string
  body: string
  success: boolean
  error_message?: string
  sent_at: string
}

export interface UpstreamAnnouncement {
  id: number
  channel_id: number
  source_key: string
  title?: string
  content: string
  type?: string
  link?: string
  published_at?: string | null
  source_updated_at?: string | null
  first_seen_at: string
}

export interface MonitorLog {
  id: number
  channel_id: number
  job: MonitorJob
  success: boolean
  error_message?: string
  duration_ms: number
  started_at: string
  finished_at: string
}

export type EventSeverity = "info" | "warning" | "error" | "critical"
export type EventVisibility = "internal" | "admin" | "public"

export interface DomainEventActor {
  type?: string
  id?: string
  ip?: string
}

export interface DomainEvent {
  sequence: number
  id: string
  type: string
  version: number
  source: string
  aggregate_type?: string
  aggregate_id?: string
  occurred_at: string
  severity: EventSeverity
  visibility: EventVisibility
  actor?: DomainEventActor
  trace_id?: string
  correlation_id?: string
  causation_id?: string
  summary?: string
  data?: Record<string, unknown>
}

export interface DomainEventPage {
  items: DomainEvent[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface ExternalAPIClient {
  id: number
  name: string
  key_id: string
  enabled: boolean
  scopes: string[]
  max_connections: number
  expires_at?: string | null
  last_used_at?: string | null
  revoked_at?: string | null
  created_at: string
  updated_at: string
}

export interface ExternalAPIScope {
  scope: string
  name: string
  description: string
}

export interface ExternalAPIClientInput {
  name: string
  enabled: boolean
  scopes: string[]
  max_connections: number
  expires_at?: string | null
}

export interface ExternalAPIClientCreateResult {
  client: ExternalAPIClient
  api_key: string
}

export interface ExternalAPIKeyResult {
  api_key: string
}

export interface DashboardLowest {
  channel_id: number
  name: string
  balance: number | null
}

export interface DashboardChannelStat {
  id: number
  name: string
  type: string
  monitor_enabled: boolean
  last_balance?: number | null
  today_cost?: number | null
  total_cost?: number | null
  last_error?: string
}

export interface DashboardSummary {
  total_channels: number
  active_channels: number
  failed_channels: number
  total_balance: number
  today_total_cost: number
  total_cost: number
  lowest_balance: DashboardLowest | null
  channels: DashboardChannelStat[]
  recent_rate_changes: RateChangeLog[]
}

export interface BalanceTrendPoint {
  day: string
  balance: number
}

export interface CostTrendPoint {
  day: string
  cost: number
}

export interface SystemAuthConfig {
  enabled: boolean
  username: string
  password: string
  tokenSecret: string
  sessionTTLHours: number
  passwordConfigured: boolean
  tokenSecretConfigured: boolean
}

export interface AppConfig {
  title: string
  notificationPrefix: string
}

export interface SystemSchedulerRetentionConfig {
  cron: string
  monitorLogsDays: number
  balanceSnapshotsDays: number
  notificationLogsDays: number
  eventLogsDays: number
  announcementsDays: number
  marginFactsDays: number
  healthObservationsDays: number
}

export interface SystemSchedulerConfig {
  balanceCron: string
  rateCron: string
  healthCollectCron: string
  marginCollectCron: string
  marginSettleCron: string
  marginReconcileCron: string
  strategyCron: string
  concurrency: number
  retention: SystemSchedulerRetentionConfig
}

export interface SystemNotificationsConfig {
  batchRateChanges: boolean
  minChangePct: number
  balanceLowCooldownMinutes: number
  subscriptionDailyRemainingThresholdPct: number
  subscriptionWeeklyRemainingThresholdPct: number
  subscriptionMonthlyRemainingThresholdPct: number
  subscriptionExpiryThresholdHours: number
  subscriptionAlertCooldownMinutes: number
  sendMaxAttempts: number
  delegatedEvents: NotificationEvent[]
}

export interface NotifyCoordinationStatus {
  bridge_enabled: boolean
  bridge_healthy: boolean
  pending_count: number
  last_ack_at: number | null
  last_error_at: number | null
  last_error_status?: number
  delegatable_events: NotificationEvent[]
  configured_delegated_events: NotificationEvent[]
  effective_delegated_events: NotificationEvent[]
}

export interface SystemProxyConfig {
  enabled: boolean
  versionCheckEnabled: boolean
  protocol: "http" | "https" | "socks5"
  host: string
  port: number
  username: string
  /** 后端已脱敏：GET 返回空串；passwordConfigured 表示是否已配置。保存时留空表示沿用原值。 */
  password: string
  passwordConfigured?: boolean
}

export interface SystemUpstreamConfig {
  timeoutSeconds: number
  userAgent: string
}

export interface SystemDisplayConfig {
  rateChangesScope: RateScope
  channelRateScope: RateScope
}

export interface SystemConfig {
  app: AppConfig
  display: SystemDisplayConfig
  auth: SystemAuthConfig
  scheduler: SystemSchedulerConfig
  notifications: SystemNotificationsConfig
  proxy: SystemProxyConfig
  upstream: SystemUpstreamConfig
}

export interface SystemConfigResponse {
  config_path: string
  notify_coordination?: NotifyCoordinationStatus
  config: SystemConfig
}

export interface AppVersion {
  name: string
  title: string
  version: string
  latest_version?: string
  update_available?: boolean
  repo_url?: string
  release_url?: string
  update_error?: string
}

export interface Downstream {
  id: number
  name: string
  type: "newapi" | "newapi-native"
  site_url: string
  user_id: string
  enabled: boolean
  excluded_user_ids: string[]
  exclude_period_consumed: boolean
  exclude_total_balance: boolean
  exclude_total_consumed: boolean
  exclude_margin: boolean
  has_access_token: boolean
  native_data_enabled?: boolean
  native_association_confirmation_allowed?: boolean
  native_key_control_allowed?: boolean
  local_writes_ready?: boolean
  channel_controls_ready?: boolean
	group_ratio_controls_ready?: boolean
 temporary_ratio_controls_ready?: boolean
  remote_version?: string
  remote_role?: number
  last_test_at?: string | null
  last_error?: string
  created_at: string
  updated_at: string
}

export interface NativeControlChannel {
  id: number
  status: number
  priority: number | null
  weight: number | null
  version: string
}

export interface NativeControlResult {
  command_id: string
  cache_synced: boolean
  verified: boolean
  current: NativeControlChannel[]
  result: { revision: number; replayed: boolean }
}

export interface TemporaryGroupRatio {
 native_lease_id?: string
 native_authorized_until?: string
  id: number
  downstream_id: number
  group: string
  original_ratio: number
  temporary_ratio: number
  margin_threshold?: number | null
  expires_at?: string | null
  status: string
  end_reason?: string
  applied_at: string
  last_checked_at?: string | null
  last_margin_rate?: number | null
  ended_at?: string | null
  created_at: string
  updated_at: string
}

export interface DownstreamProbeResult {
  version?: string
  role?: number
}

export interface DownstreamKeyBinding {
  id: number
  downstream_id: number
  downstream_channel_id: number
  downstream_channel_name: string
  upstream_channel_id: number
  upstream_channel_name: string
  upstream_key_id: number
  upstream_key_name: string
  upstream_key_status: ChannelAPIKeyStatus | string
  upstream_group_id?: number | null
  upstream_key_group?: string
  upstream_group_description?: string
  upstream_ratio: number
  upstream_ratio_override?: number | null
  upstream_ratio_override_mode?: "until_change" | "always" | ""
  upstream_ratio_override_base?: number | null
  created_at: string
  updated_at: string
}

export interface OrphanDownstreamBinding extends DownstreamKeyBinding {
  cleanup_version: string
}

export interface DownstreamChannelsWithOrphans {
  items: DownstreamRemoteChannel[]
  orphan_bindings: OrphanDownstreamBinding[]
}

export interface DownstreamRemoteChannel {
  id: number
  name: string
  type: number
  status: number
  models: string
  priority: number
  weight: number
  group?: string
  groups?: string[]
  downstream_group_ratios?: Record<string, number>
  invalid_groups?: string[]
  base_url?: string | null
  balance: number
  binding?: DownstreamKeyBinding | null
  native_association_status?: string
  native_binding?: boolean
  native_key_diagnostics?: Array<{
    upstream_channel_id: number
    upstream_channel_name: string
    upstream_key_name: string
    upstream_key_status: ChannelAPIKeyStatus
    group_name?: string
    group_description?: string
  }>
  native_associations?: Array<{
	manual?: boolean
    id: number
    upstream_channel_id?: number
    upstream_key_id?: number
    upstream_channel_name?: string
    upstream_key_name?: string
    group_name?: string
    ratio?: number
    active: boolean
    reason: string
    valid_until?: string
  }>
}

export interface DownstreamKeyOption {
  upstream_channel_id: number
  upstream_channel_name: string
  upstream_type: ChannelType
  key: ChannelAPIKey
  bound_channel_count: number
}

export interface DownstreamKeyOptionsResponse {
  items: DownstreamKeyOption[]
  errors: Record<string, string>
}

export interface DownstreamSummary {
  user_count: number
  active_user_count: number
  total_balance: number
  total_consumed: number
  period_consumed: number
  channel_count: number
  enabled_channel_count: number
  period_days: number
  period_start: string
  period_end: string
  refreshed_at: string
}

export interface SubscriptionQuotaSummaryWindow {
  limit_usd: number
  used_usd: number
  remaining_usd: number
  remaining_percent: number
  unlimited: boolean
}

export interface SubscriptionQuotaSummary {
  subscription_count: number
  channels: number
  daily: SubscriptionQuotaSummaryWindow | null
  weekly: SubscriptionQuotaSummaryWindow | null
  monthly: SubscriptionQuotaSummaryWindow | null
}

export type HealthState =
  | "healthy"
  | "degraded"
  | "open"
  | "half_open"
  | "unknown"
  | "manual_off"

export interface HealthThresholdPolicy {
  evaluation_window_seconds: number
  observation_filter: {
    ignored_status_codes: number[]
    ignore_client_cancelled: boolean
  }
  unknown: {
    stale_after_seconds: number
    minimum_samples: number
  }
  open: {
    availability_enter: number
    minimum_samples: number
    consecutive_failures: number
    consecutive_auth_failures: number
    consecutive_quota_failures: number
    enter_for_seconds: number
  }
  degraded: {
    availability_enter: number
    minimum_samples: number
    minimum_failures: number
    ttft_enter_ms: number
    enter_for_seconds: number
  }
  half_open: {
    open_cooldown_seconds: number
    consecutive_probe_successes: number
    observation_seconds: number
    maximum_failures: number
  }
  healthy: {
    availability_recover: number
    ttft_recover_ms: number
    consecutive_successes: number
    recover_for_seconds: number
  }
}

export interface HealthTargetOverrides {
  backfill_delay_seconds?: number | null
  stale_after_seconds?: number | null
  availability_degraded?: number | null
  availability_open?: number | null
  ttft_degraded_ms?: number | null
  poll_interval_seconds?: number | null
}

export type HealthBackfillAPIFormat =
  | "openai_chat"
  | "openai_responses"
  | "anthropic_messages"

export interface HealthProbePlan {
  max_output_tokens?: number
  reasoning_effort?: string
  id: number
  name: string
  enabled: boolean
  probe_only: boolean
  upstream_channel_id: number
  upstream_channel_name?: string
  upstream_key_id: number
  upstream_key_name?: string
  model: string
  api_format: HealthBackfillAPIFormat
  created_at: string
  updated_at: string
}

export interface HealthDedicatedProbePlanResult {
  plan: HealthProbePlan
  key: ChannelAPIKey
}

export interface HealthProbeKey {
  last_demand_at?: string
  id: number
  operation_id?: string | null
  upstream_channel_id: number
  upstream_key_id: number
  name: string
  group_key: string
  group_name: string
  source: string
  state: string
  budget: number
  quota_per_unit: number
  probe_plan_id?: number | null
  created_at: string
  updated_at: string
}

export interface HealthProbeSource {
  channel_id: number
  channel_name: string
  channel_type: ChannelType
  groups: ChannelAPIKeyGroup[]
  keys: ChannelAPIKey[]
  error?: string
}

export interface HealthTarget {
  id: number
  downstream_id: number
  downstream_channel_id: number
  name: string
  remote_status: number
  enabled: boolean
  backfill_delay_seconds: number
  stale_after_seconds: number
  availability_degraded: number
  availability_open: number
  ttft_degraded_ms: number
  poll_interval_seconds: number
  backfill_delay_seconds_override?: number | null
  stale_after_seconds_override?: number | null
  availability_degraded_override?: number | null
  availability_open_override?: number | null
  ttft_degraded_ms_override?: number | null
  poll_interval_seconds_override?: number | null
  threshold_overrides?: HealthThresholdPolicy | null
  effective_thresholds: HealthThresholdPolicy
  strategy_healthy_states: HealthState[]
  probe_plan_id?: number | null
  demand_probe_plan_id?: number | null
  demand_probe_group?: string
  auto_backfill_enabled: boolean
  backfill_model: string
  backfill_api_format: HealthBackfillAPIFormat | ""
  backfill_probe_group: string
  downstream_groups: string[]
  upstream_channel_id: number
  upstream_channel_name?: string
  upstream_key_id: number
  upstream_key_name?: string
  upstream_group?: string
  last_seen_at: string
  retired_at?: string | null
  created_at: string
  updated_at: string
}

export interface HealthSettings {
  demand_probe_available?: boolean
  defaults: {
    id: number
    backfill_delay_seconds: number
    backfill_interval_healthy_seconds: number
    backfill_interval_degraded_seconds: number
    backfill_interval_open_seconds: number
    backfill_interval_half_open_seconds: number
    backfill_interval_unknown_seconds: number
    stale_after_seconds: number
    availability_degraded: number
    availability_open: number
    ttft_degraded_ms: number
    poll_interval_seconds: number
    probe_concurrency: number
    probe_timeout_seconds: number
    collect_timeout_seconds: number
    thresholds: HealthThresholdPolicy
    policy_version: number
  }
  targets: HealthTarget[]
  probe_plans: HealthProbePlan[]
  probe_keys?: HealthProbeKey[]
}

export interface HealthThresholdPreviewItem {
  target_id: number
  channel_id: number
  name: string
  before_state: HealthState
  after_state: HealthState
  pending_state?: HealthState | ""
  reason: string
}

export interface HealthThresholdPreview {
  changed: number
  pending: number
  healthy: number
  degraded: number
  open: number
  half_open: number
  unknown: number
  manual_off: number
  items: HealthThresholdPreviewItem[]
}

export interface HealthMetrics {
  request_count: number
  success_count: number
  failure_count: number
  unknown_count?: number
  client_error_count: number
  ignored_error_count: number
  availability?: number | null
  conservative_availability?: number | null
  ttft_p50_ms?: number | null
  ttft_p95_ms?: number | null
  latency_p50_ms?: number | null
  latency_p95_ms?: number | null
  output_tps_p50?: number | null
  output_tps_p95?: number | null
  prompt_tokens: number
  completion_tokens: number
  cache_tokens: number
  downstream_count: number
  upstream_count: number
}

export interface HealthChannelOverview {
  missing_from_inventory?: boolean
  target: HealthTarget
  downstream_groups: string[]
  state: HealthState
  reason?: string
  observed_at?: string | null
  metrics: HealthMetrics
  request_metrics?: HealthMetrics
  downstream_failure_matched: number
}

export interface HealthGroupOverview {
  missing_configuration?: boolean
  key: string
  name: string
  state: HealthState
  reason?: string
  observed_at?: string | null
  channel_count: number
  enabled_channel_count: number
  healthy: number
  degraded: number
  open: number
  half_open: number
  unknown: number
  manual_off: number
  poll_interval_min_seconds: number
  poll_interval_max_seconds: number
  metrics: HealthMetrics
  request_metrics?: HealthMetrics
  trend: HealthTrendPoint[]
}

export interface HealthTrendPoint {
  time: string
  availability?: number | null
  ttft_p95_ms?: number | null
  output_tps_p50?: number | null
  request_count: number
}

export interface HealthProbeConsumption {
  request_count: number
  success_count: number
  usage_record_count: number
  prompt_tokens: number
  completion_tokens: number
  cache_tokens: number
  total_tokens: number
  actual_cost: number
}

export interface HealthProbePlanConsumption extends HealthProbeConsumption {
  probe_plan_id?: number | null
  name: string
}

export interface HealthProbeConsumptionOverview {
  total: HealthProbeConsumption
  plans: HealthProbePlanConsumption[]
  legacy_observation_count: number
}

export interface HealthOverview {
  invalid_groups?: HealthGroupOverview[]
  start: string
  end: string
  summary: {
    healthy: number
    degraded: number
    open: number
    half_open: number
    unknown: number
    manual_off: number
    request_count: number
    unknown_count?: number
    ignored_count?: number
    availability?: number | null
  }
  groups: HealthGroupOverview[]
  channels: HealthChannelOverview[]
  trend: HealthTrendPoint[]
  total_availability_trend: HealthTrendPoint[]
  probe_consumption: HealthProbeConsumptionOverview
}

export interface HealthObservation {
  id: number
  target_id: number
  source: "downstream" | "upstream"
  source_record_id: string
  request_id?: string
  probe_request_id?: string
  probe_plan_id?: number | null
  downstream_channel_id: number
  downstream_group?: string
  upstream_channel_id: number
  upstream_key_id: number
  upstream_record_id?: number
  channel_name: string
  model_name?: string
  success: boolean
  status_code?: number
  error_class?: string
  failure_origin?: string
  error_message?: string
  started_at: string
  first_token_ms?: number | null
  total_latency_ms?: number | null
  output_duration_ms?: number | null
  prompt_tokens?: number | null
  completion_tokens?: number | null
  cache_tokens?: number | null
  output_tps?: number | null
  output_tps_estimated: boolean
  reconcile_status: string
  reconcile_attempts: number
  match_confidence?: string
  reconciled_at?: string | null
  collected_at: string
}

export interface HealthObservationPage {
  items: HealthObservation[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface HealthStateTransition {
  id: number
  target_id: number
  from_state: HealthState
  to_state: HealthState
  reason?: string
  changed_at: string
}

export type MarginQuality = "exact" | "cost_only_exact" | "estimated" | "backfilled_estimate" | "incomplete" | "unavailable"

export interface MarginAggregate {
  revenue: number
  cost: number | null
  gross_profit: number | null
  gross_margin_rate: number | null
  expected_revenue: number
  expected_cost: number
  expected_gross_margin_rate: number | null
  variance_pp: number | null
  coverage_rate: number
  quality: MarginQuality
  settlement_status: "settled" | "pending" | string
  updated_at: string
}

export interface MarginSummary extends MarginAggregate {
  start: string
  end: string
}

export interface MarginTrendPoint extends MarginAggregate {
  start: string
  end: string
}

export interface MarginBreakdownItem extends MarginAggregate {
  id: string
  name: string
  estimated_expected_gross_margin_rate: number | null
}

export interface MarginBreakdown {
  items: MarginBreakdownItem[]
  total: number
  page: number
  page_size: number
}

export interface MarginFact {
  id: number
  bucket_start: string
  bucket_end: string
  downstream_channel_id: number
  downstream_channel_name: string
  downstream_group: string
  model_name: string
  upstream_channel_id: number
  upstream_channel_name: string
  upstream_key_id: number
  upstream_key_name: string
  revenue: number
  cost: number
  expected_revenue: number
  expected_cost: number
  prompt_tokens: number
  completion_tokens: number
  cache_tokens: number
  quality: MarginQuality
  settlement_status: string
}

export interface MarginJobState {
  name: string
  status: string
  progress: number
  started_at?: string
  finished_at?: string
  last_success_at?: string
  last_error?: string
}

export type StrategyMode = "observe" | "recommend" | "execute"
export type StrategyPriceControlMode = "band" | "target"

export interface StrategyGroupPriceControl {
  decision_v2?: boolean
  target_deadband?: number
  raise_window_minutes?: number
  lower_window_minutes?: number
  lower_stable_window_minutes?: number
  min_revenue?: number
  auto_raise_price?: boolean
  auto_lower_price?: boolean
}

export interface StrategyPolicy {
  id: number
  name: string
  enabled: boolean
  mode: StrategyMode
  target_margin: number
  band_low: number
  band_high: number
  hard_floor: number
  price_control_mode: StrategyPriceControlMode
  target_deadband: number
  raise_window_minutes: number
  lower_window_minutes: number
  lower_stable_window_minutes: number
  lower_confirmations: number
  min_ratio_change_pct: number
  raise_cooldown_minutes: number
  lower_cooldown_minutes: number
  raise_min_coverage: number
  lower_min_coverage: number
  min_revenue: number
  daily_max_raise_pct: number
  daily_max_lower_pct: number
  max_consecutive_raises: number
  max_consecutive_lowers: number
  /** 距上一次同向调价超过该分钟数后连续计数清零；0 表示永不重置 */
  consecutive_reset_minutes?: number
  raise_to_lower_lock_minutes: number
  lower_to_raise_lock_minutes: number
  emergency_raise_enabled: boolean
  emergency_margin: number
  emergency_max_raise_pct: number
  max_primary_share: number
  min_primary_channels: number
  max_raise_pct: number
  max_lower_pct: number
  price_gain: number
  ratio_precision: number
  auto_weight: boolean
  auto_priority: boolean
  enforce_model_coverage: boolean
  ignore_channel_models?: boolean
  auto_health_failover: boolean
  auto_allow_half_open_source: boolean
  auto_allow_unknown_source: boolean
  auto_allow_degraded_target: boolean
  auto_allow_half_open_target: boolean
  auto_allow_unknown_target: boolean
  auto_min_cost_confidence: "high" | "medium" | "low" | string
  auto_raise_price: boolean
  auto_lower_price: boolean
  cooldown_minutes: number
  event_triggers: string[]
  group_target_margins: Record<string, number>
  group_band_lows: Record<string, number>
  group_band_highs: Record<string, number>
  group_price_controls: Record<string, StrategyGroupPriceControl>
  model_exclusions?: Record<string, string[]>
  event_debounce_seconds: number
  version: number
  created_at: string
  updated_at: string
}

export interface StrategyAction {
  id: number
  plan_id: number
  sequence: number
  execution_group?: string
  action_type: string
  status: string
  risk_level: number
  scope_type: string
  scope_id: string
  reason_code: string
  before: Record<string, unknown>
  after: Record<string, unknown>
  impact: Record<string, unknown>
  auto_eligible: boolean
  blocked_reason?: string
  manual_override_allowed: boolean
  confirmed_at?: string
  confirmed_by?: string
  confirmation_reason?: string
  executed_at?: string
  executed_by?: string
  execution_run_id?: number
}

export interface StrategyScenario {
  id: number
  plan_id: number
  scenario_code: string
  scope_id: string
  passed: boolean
  revenue: number
  cost: number
  margin: number | null
  coverage_gap?: string
  result: Record<string, unknown>
}

export interface StrategyGroupChannel {
  id: number
  name: string
  cost_rate: number
  share: number
  weight: number
  confidence: string
  health_state: HealthState
  health_reason?: string
  health_weight: number
  health_max_share?: number
}

export interface StrategyGroupSummary {
  decision_v2?: boolean
  decision_kind?: string
  first_share_range?: number[]
  group_ratio_configured?: boolean
  group: string
  confidence: string
  target_margin?: number
  band_low?: number
  band_high?: number
  current_margin: number | null
  hour_margin: number | null
  current_route_margin?: number | null
  raw_proposed_margin?: number | null
  proposed_margin: number | null
  worst_margin: number | null
  current_ratio: number
  raw_proposed_ratio?: number
  proposed_ratio: number
  ratio_precision?: number
  ratio_rounding_delta?: number
  ratio_margin_delta?: number | null
  ratio_quantization_blocked?: boolean
  passed?: boolean
  health_auto_eligible?: boolean
  blocked?: boolean
  blocked_reason?: string
  required_models?: string[]
  missing_models?: string[]
  channels?: StrategyGroupChannel[]
}

export interface StrategyPlan {
  id: number
  policy_id: number
  status: string
  trigger: string
  planner_version: number
  observation_at: string
  valid_until: string
  base_state_hash: string
  input_digest: string
  plan_digest: string
  expected_margin: number | null
  worst_margin: number | null
  confidence: string
  blocked_reason?: string
  approved_at?: string
  approved_by?: string
  executed_at?: string
  created_at: string
  updated_at: string
  summary: {
    groups?: StrategyGroupSummary[]
    action_count?: number
    executable_count?: number
    blocked_count?: number
    health_signals_used?: boolean
    health_summary?: {
      configured: number
      healthy: number
      degraded: number
      half_open: number
      open: number
      unknown: number
      manual_off: number
    }
  }
  actions: StrategyAction[]
  scenarios: StrategyScenario[]
}

export interface StrategyPlanSummary extends Omit<StrategyPlan, "summary" | "actions" | "scenarios"> {
  action_count: number
  executable_count: number
  blocked_count: number
}

export interface StrategyExecutionStep {
  id: number
  run_id: number
  action_id: number
  sequence: number
  status: string
  before_hash?: string
  after_hash?: string
  error_message?: string
  started_at: string
  finished_at?: string
}

export interface StrategyExecution {
  id: number
  plan_id: number
  status: string
  started_at: string
  finished_at?: string
  initial_state_hash: string
  final_state_hash?: string
  error_message?: string
  compensation_state?: string
  created_at: string
  steps?: StrategyExecutionStep[]
}

export interface NativeAutomation {
  can_authorize: boolean
  current_policy_version: number
  enabled: boolean
  configured: boolean
  available: boolean
  can_enable: boolean
  policy_version: number
  expires_at: number
  never_expires?: boolean
  enable_body: string
  permanent_enable_body?: string
  disable_body: string
}

export interface V2GroupAdvice {
  group: string
  live_v2?: boolean
  cost_only_channels?: number[]
  decision_kind: string
  reason_code?: string
  blocked_reason?: string
  current_ratio?: number
  current_margin?: number
  current_primary?: number[]
  model_check: boolean
  proposal?: {
    channels: [number, number]
    weights: [number, number]
    first_share_range: [number, number]
    ratio: number
    minimum_ratio: number
    proposed_margin: number
    worst_margin: number
    pairs_checked: number
    search_complete: boolean
  }
}

export interface V2Advice {
  status: "ready" | "computing" | "changed" | "expired" | "busy" | "capacity_limit" | "unavailable"
  observed_at: string
  valid_until: string
  policy_version: number
  plan_id: number
  downstream_id: number
  execution_since_observation?: boolean
  omitted_groups?: number
  scope?: {
    multi: number
    single: number
    inactive: number
    unpriced: number
    free: number
    invalid: number
  }
  excluded_groups?: {
    group: string
    reason_code: string
    enabled_channels: number
    shared_channels: number
    has_usage_24h?: boolean
    live_v2?: boolean
  }[]
  groups?: V2GroupAdvice[]
}

export interface StrategyOverview {
  v2_advice?: V2Advice
  policy: StrategyPolicy
  latest_plan?: StrategyPlan
  pending_approvals: number
  last_execution?: StrategyExecution
  native_routing_ready?: boolean
	 native_pricing_ready?: boolean
	 native_pricing_allowed?: boolean
  native_automation?: NativeAutomation
 native_pricing_automation?: NativeAutomation
}

export interface ApplyConfigResult {
  applied_sections: string[]
  message: string
}

export interface ChannelRedeemResult {
  message: string
  type: string
  value: number
  new_balance?: number
  new_concurrency?: number
  group_name?: string
  validity_days?: number
}

export type RechargePaymentMethod = "alipay" | "wxpay"
export type SubscriptionPaymentMethod =
  | "balance"
  | "alipay"
  | "wxpay"
  | "stripe"
  | "creem"
  | "waffo_pancake"
  | string

export interface ChannelRechargeMethod {
  type: RechargePaymentMethod
  name: string
  min_amount: number
  max_amount: number
}

export interface ChannelRechargeInfo {
  amount_label: string
  amount_step: number
  min_amount: number
  max_amount: number
  preset_amounts: number[]
  help_text?: string
  help_image_url?: string
  alipay_force_qrcode: boolean
  methods: ChannelRechargeMethod[]
}

export interface ChannelRechargeLaunch {
  mode: "qrcode" | "redirect" | "form" | "success"
  qr_code?: string
  pay_url?: string
  form_action?: string
  form_fields?: Record<string, string>
  expires_at?: string
}

export interface ChannelSubscriptionMethod {
  type: SubscriptionPaymentMethod
  name: string
}

export interface ChannelSubscriptionPlan {
  id: string
  name: string
  description?: string
  price: number
  currency?: string
  validity?: string
  group_name?: string
  quota?: number
  daily_limit_usd?: number | null
  weekly_limit_usd?: number | null
  monthly_limit_usd?: number | null
  features?: string[]
  payment_methods?: string[]
}

export interface ChannelSubscriptionInfo {
  plans: ChannelSubscriptionPlan[]
  methods: ChannelSubscriptionMethod[]
}

export type ChannelSubscriptionLaunch = ChannelRechargeLaunch

export interface ChannelSubscriptionUsageWindow {
  limit_usd: number
  used_usd: number
  remaining_usd: number
  remaining_percent: number
  used_percent: number
  window_start?: string | null
  resets_at?: string | null
  resets_in_seconds: number
}

export interface ChannelSubscriptionUsage {
  id: number
  group_id: number
  group_name: string
  status: string
  starts_at?: string | null
  expires_at?: string | null
  expires_in_days: number
  daily?: ChannelSubscriptionUsageWindow | null
  weekly?: ChannelSubscriptionUsageWindow | null
  monthly?: ChannelSubscriptionUsageWindow | null
}

export interface ChannelSubscriptionUsageInfo {
  items: ChannelSubscriptionUsage[]
}

export type ChannelAPIKeyStatus = "active" | "disabled" | "expired" | "quota_exhausted" | "unknown"

export interface ChannelAPIKey {
  id: number
  key: string
  name: string
  status: ChannelAPIKeyStatus | string
  group?: string
  group_name?: string
  group_description?: string
  group_ratio: number
  group_id?: number | null
  quota: number
  quota_used: number
  unlimited_quota: boolean
  expired_time: number
  expires_at?: string | null
  created_at?: string | null
  updated_at?: string | null
  last_used_at?: string | null
  allow_ips?: string
  ip_whitelist?: string[]
  ip_blacklist?: string[]
  model_limits_enabled: boolean
  model_limits?: string
  cross_group_retry: boolean
  rate_limit_5h: number
  rate_limit_1d: number
  rate_limit_7d: number
  usage_5h: number
  usage_1d: number
  usage_7d: number
}

export interface ChannelAPIKeyPage {
  items: ChannelAPIKey[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface NotificationLogPage {
  items: NotificationLog[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface UpstreamAnnouncementPage {
  items: UpstreamAnnouncement[]
  total: number
  page: number
  page_size: number
  pages: number
}

export interface ChannelAPIKeyGroup {
  id?: number | null
  name: string
  description?: string
  ratio: number
}

export interface ChannelAPIKeyReveal {
  key: string
}

export interface NativeGroupRatioState {
  group_ratios: Record<string, number>
  version: string
}
export interface NativeGroupRatioResult {
  command_id: string
  committed: boolean
  verified: boolean
  cache_synced: boolean
}

export interface NativeTemporaryRatioResult {
 command_id: string
 committed: boolean
 verified: boolean
 cache_synced: boolean
 result: { lease: TemporaryGroupRatio | null; replayed: boolean }
}
