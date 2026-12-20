"use client"

import type { SharedQueryFetcher } from "@/lib/shared-query"
import { useQuery, type QueryState } from "@/lib/use-query"
import type {
  AppVersion,
  BalanceTrendPoint,
  CaptchaConfig,
  Channel,
  ChannelPage,
  ChannelSubscriptionUsageInfo,
  CostTrendPoint,
  DashboardSummary,
  Downstream,
  DownstreamSummary,
  DomainEventPage,
  ExternalAPIClient,
  ExternalAPIScope,
  HealthObservationPage,
  HealthOverview,
  HealthStateTransition,
  HealthTrendPoint,
  MarginBreakdown,
  MarginSummary,
  MarginTrendPoint,
  NotificationChannel,
  NotificationLog,
  NotificationLogPage,
  NotifyCoordinationStatus,
  RateChangeLog,
  RateChangeLogPage,
  RateGroupView,
  RateScope,
  RateSnapshot,
  SystemConfigResponse,
  StrategyExecution,
  StrategyOverview,
  StrategyPlanSummary,
  SubscriptionQuotaSummary,
  UpstreamAnnouncementPage,
} from "@/lib/api-types"

export type { QueryState } from "@/lib/use-query"

function loadPath<T>(path: string, tick: number, force: boolean, fetchShared: SharedQueryFetcher) {
  return fetchShared<T>(path, tick, force)
}

function useApi<T>(path: string | null, watchRefresh = true): QueryState<T> {
  return useQuery<T>(path, loadPath, watchRefresh)
}

export function useDashboardSummary() {
  return useApi<DashboardSummary>("/dashboard/summary")
}

export function useAppVersion() {
  return useApi<AppVersion>("/version", false)
}

export function useDownstream() {
  return useApi<Downstream | null>("/downstream")
}

export function useDownstreamSummary(enabled: boolean, days = 1) {
  return useApi<DownstreamSummary>(enabled ? `/downstream/summary?days=${days}` : null)
}

function channelKey(ids: number[]) {
  return [...new Set(ids)].sort((a, b) => a - b).join(",")
}

async function loadQuotaSummary(key: string, tick: number, force: boolean, fetchShared: SharedQueryFetcher): Promise<SubscriptionQuotaSummary> {
  const ids = key ? key.split(",") : []
  const results = await Promise.all(ids.map((id) =>
    fetchShared<ChannelSubscriptionUsageInfo>(`/channels/${id}/subscription-usage`, tick, force),
  ))
  const windows = ["daily", "weekly", "monthly"] as const
  const totals = Object.fromEntries(windows.map((key) => [key, null])) as Record<typeof windows[number], SubscriptionQuotaSummary["daily"]>
  const unlimited = Object.fromEntries(windows.map((key) => [key, false])) as Record<typeof windows[number], boolean>
  let subscriptionCount = 0
  for (const result of results) {
    subscriptionCount += result.items.length
    for (const key of windows) {
      for (const item of result.items) {
        const window = item[key]
        if (!window || window.limit_usd <= 0) {
          unlimited[key] = true
          continue
        }
        const current = totals[key]
        totals[key] = {
          limit_usd: (current?.limit_usd ?? 0) + window.limit_usd,
          used_usd: (current?.used_usd ?? 0) + window.used_usd,
          remaining_usd: (current?.remaining_usd ?? 0) + window.remaining_usd,
          remaining_percent: 0,
          unlimited: current?.unlimited ?? false,
        }
      }
    }
  }
  for (const key of windows) {
    const current = totals[key]
    if (!current && !unlimited[key]) continue
    const value = current ?? {
      limit_usd: 0,
      used_usd: 0,
      remaining_usd: 0,
      remaining_percent: 0,
      unlimited: false,
    }
    value.unlimited = unlimited[key]
    value.remaining_percent = value.limit_usd > 0
      ? value.remaining_usd / value.limit_usd * 100
      : 0
    totals[key] = value
  }
  return { subscription_count: subscriptionCount, channels: ids.length, ...totals }
}

export function useSubscriptionQuotaSummary() {
  const channels = useChannels()
  const ids = channels.data
    ?.filter((channel) => channel.type === "sub2api" && channel.subscription_enabled)
    .map((channel) => channel.id)
  // null means that the inventory hasn't loaded. An empty list has a real zero total.
  const summary = useQuery(ids ? channelKey(ids) : null, loadQuotaSummary)
  return {
    data: summary.data,
    loading: channels.loading || summary.loading,
    error: channels.error || summary.error,
  }
}

export function useHealthOverview(window: string) {
  return useApi<HealthOverview>(`/health/overview?window=${encodeURIComponent(window)}`)
}

export function useHealthTrend(targetID: number | null, window: string, enabled = true) {
  return useApi<HealthTrendPoint[]>(
    !enabled || targetID == null ? null : `/health/channels/${targetID}/trend?window=${encodeURIComponent(window)}`,
    false,
  )
}

export function useHealthObservations(targetID: number | null, window: string, page = 1, pageSize = 50, enabled = true) {
  return useApi<HealthObservationPage>(
    !enabled || targetID == null
      ? null
      : `/health/channels/${targetID}/observations?window=${encodeURIComponent(window)}&page=${page}&page_size=${pageSize}`,
    false,
  )
}

export function useHealthTransitions(targetID: number | null, limit = 100, enabled = true) {
  return useApi<HealthStateTransition[]>(
    !enabled || targetID == null ? null : `/health/channels/${targetID}/transitions?limit=${limit}`,
    false,
  )
}

export function useMarginSummary(enabled: boolean, start: number, end: number) {
  const query = new URLSearchParams({ start: String(start), end: String(end) })
  return useApi<MarginSummary>(enabled ? `/downstream/margins/summary?${query}` : null)
}

export function useMarginTrend(enabled: boolean, start: number, end: number, interval: "hour" | "day" | "week") {
  const query = new URLSearchParams({ start: String(start), end: String(end), interval })
  return useApi<MarginTrendPoint[]>(enabled ? `/downstream/margins/trend?${query}` : null)
}

export function useMarginBreakdown(enabled: boolean, scope: "group" | "channel", start: number, end: number, page = 1, pageSize = 20) {
  const query = new URLSearchParams({ scope, start: String(start), end: String(end), page: String(page), page_size: String(pageSize), sort: "margin_asc" })
  return useApi<MarginBreakdown>(enabled ? `/downstream/margins/breakdown?${query}` : null)
}

export function useStrategyOverview() {
  return useApi<StrategyOverview>("/strategy/overview")
}

export function useStrategyPlans(limit = 50) {
  return useApi<StrategyPlanSummary[]>(`/strategy/plans?limit=${limit}`)
}

export function useStrategyExecutions(limit = 50) {
  return useApi<StrategyExecution[]>(`/strategy/executions?limit=${limit}`)
}

export function useBalanceTrend(days = 7) {
  return useApi<BalanceTrendPoint[]>(`/dashboard/balance-trend?days=${days}`)
}

export function useCostTrend(days = 7) {
  return useApi<CostTrendPoint[]>(`/dashboard/cost-trend?days=${days}`)
}

export function useChannels() {
  return useApi<Channel[]>("/channels")
}

export function useChannelsPage(page = 1, pageSize = 9) {
  return useApi<ChannelPage>(`/channels?page=${page}&page_size=${pageSize}`)
}

export function useChannelRates(channelID: number | null) {
  return useApi<RateSnapshot[]>(channelID == null ? null : `/channels/${channelID}/rates`)
}

async function loadRates(key: string, tick: number, force: boolean, fetchShared: SharedQueryFetcher) {
  const rates = await Promise.all(key.split(",").map((id) =>
    fetchShared<RateSnapshot[]>(`/channels/${id}/rates`, tick, force),
  ))
  return rates.flat()
}

// 单渠道和多选规则共享同一 URL 的在途请求及短缓存。
export function useMultiChannelRates(channelIDs: number[]) {
  const { data, loading, refetch } = useQuery(channelKey(channelIDs) || null, loadRates)
  return { data, loading, refetch }
}

export function useRateGroups(scope: RateScope = "all", enabled = true) {
  return useApi<RateGroupView[]>(enabled ? `/rate-groups?scope=${scope}` : null)
}

export function useRateChanges(page = 1, pageSize = 20, channelID?: number, scope: RateScope = "all") {
  const q = new URLSearchParams()
  q.set("page", String(page))
  q.set("page_size", String(pageSize))
  if (channelID != null) q.set("channel_id", String(channelID))
  q.set("scope", scope)
  return useApi<RateChangeLogPage>(`/rate-changes?${q.toString()}`)
}

export function useNotificationChannels() {
  return useApi<NotificationChannel[]>("/notifications/channels")
}

export function useNotificationLogs(page = 1, pageSize = 20) {
  return useApi<NotificationLogPage>(
    `/notifications/logs?page=${page}&page_size=${pageSize}`,
  )
}

export function useEvents(path: string) {
  return useApi<DomainEventPage>(path)
}

export function useExternalAPIClients() {
  return useApi<ExternalAPIClient[]>("/external-clients")
}

export function useExternalAPIEventCatalog() {
  return useApi<string[]>("/external-clients/catalog", false)
}

export function useExternalAPIScopes() {
  return useApi<ExternalAPIScope[]>("/external-clients/scopes", false)
}

export function useAnnouncements(page = 1, pageSize = 20) {
  return useApi<UpstreamAnnouncementPage>(
    `/announcements?page=${page}&page_size=${pageSize}`,
  )
}

export function useCaptchaConfigs(enabled = true) {
  return useApi<CaptchaConfig[]>(enabled ? "/captcha-configs" : null)
}

export function useSystemConfig(enabled = true) {
  return useApi<SystemConfigResponse>(enabled ? "/settings/config" : null)
}

export function useNotifyCoordination() {
  return useApi<NotifyCoordinationStatus>("/notifications/coordination")
}
