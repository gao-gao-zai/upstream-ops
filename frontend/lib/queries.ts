"use client"

import { useEffect, useRef, useState } from "react"
import { apiFetch } from "@/lib/api"
import { useRefreshTick } from "@/lib/refresh-context"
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

export interface QueryState<T> {
  data: T | null
  loading: boolean
  error: string | null
  refetch: () => void
  setData: (data: T) => void
}

/**
 * In-flight 请求去重：同一个 URL 在同一个 tick 内只发一次，所有 useApi 共享 Promise。
 *
 * 为什么需要：useDashboardSummary() 在 5 个组件里都被调用，没去重的话每次 mount /
 * refresh 都会发 5 个相同请求。开发环境叠加 StrictMode 翻倍后会更夸张。
 */
const inflight = new Map<string, Promise<unknown>>()

/** Cache 已完成的响应一小段时间，便于同一帧内挂载的多个组件共享结果（即使第一次的 Promise 已经 resolve）。 */
interface CacheEntry {
  data: unknown
  expiresAt: number
}
const cache = new Map<string, CacheEntry>()
const CACHE_TTL_MS = 800

function cacheKey(path: string, tick: number, bump: number) {
  return `${path}#${tick}#${bump}`
}

function fetchShared<T>(path: string, key: string): Promise<T> {
  const now = Date.now()

  const cached = cache.get(key)
  if (cached && cached.expiresAt > now) {
    return Promise.resolve(cached.data as T)
  }

  const existing = inflight.get(key) as Promise<T> | undefined
  if (existing) return existing

  const p = apiFetch<T>(path)
    .then((d) => {
      cache.set(key, { data: d, expiresAt: Date.now() + CACHE_TTL_MS })
      return d
    })
    .finally(() => {
      // 让下一帧（refresh tick++）拉到新的数据，不要永远 hold 住旧 promise
      inflight.delete(key)
    })
  inflight.set(key, p)
  return p
}

/**
 * useApi 通用数据获取 hook（stale-while-revalidate）。
 * - 首次加载：loading = true，组件显示加载占位
 * - 后续刷新（refresh tick / refetch）：保留旧 data 继续展示，loading 不切回 true，后台静默拉新
 * - 同 URL + 同 tick 的并发调用共享一次请求
 */
function useApi<T>(path: string | null, watchRefresh = true): QueryState<T> {
  const [data, setData] = useState<T | null>(null)
  const [loading, setLoading] = useState<boolean>(path !== null)
  const [error, setError] = useState<string | null>(null)
  const [bump, setBump] = useState(0)
  const refreshTick = useRefreshTick()
  const globalTick = watchRefresh ? refreshTick : 0

  // 已经拿到过数据吗？用 ref 防止 setLoading 写回触发额外 effect。
  const hasDataRef = useRef(false)

  useEffect(() => {
    if (path === null) {
      setLoading(false)
      return
    }
    let cancelled = false
    // 关键：只有第一次（还没拿到过数据）才展示 loading；后续 polling / refetch 静默进行，
    // 避免组件因 loading=true 短暂消失再回来造成"闪屏"。
    if (!hasDataRef.current) setLoading(true)
    setError(null)
    fetchShared<T>(path, cacheKey(path, globalTick, bump))
      .then((d) => {
        if (cancelled) return
        hasDataRef.current = true
        setData(d)
      })
      .catch((e: Error) => {
        if (cancelled) return
        setError(e.message)
      })
      .finally(() => {
        if (cancelled) return
        setLoading(false)
      })
    return () => {
      cancelled = true
    }
  }, [path, bump, globalTick])

  return {
    data,
    loading,
    error,
    refetch: () => setBump((b) => b + 1),
    setData: (nextData) => {
      hasDataRef.current = true
      setData(nextData)
    },
  }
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

export function useSubscriptionQuotaSummary() {
  const channels = useChannels()
  const [data, setData] = useState<SubscriptionQuotaSummary | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const refreshTick = useRefreshTick()

  useEffect(() => {
    const supported = (channels.data ?? []).filter((channel) => channel.type === "sub2api" && channel.subscription_enabled)
    if (!channels.data) return
    if (!supported.length) {
      setData({ subscription_count: 0, channels: 0, daily: null, weekly: null, monthly: null })
      setLoading(false)
      return
    }

    let cancelled = false
    setLoading(true)
    setError(null)
    Promise.all(
      supported.map((channel) => fetchShared<ChannelSubscriptionUsageInfo>(
        `/channels/${channel.id}/subscription-usage`,
        cacheKey(`/channels/${channel.id}/subscription-usage`, refreshTick, 0),
      )),
    ).then((results) => {
      if (cancelled) return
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
      setData({ subscription_count: subscriptionCount, channels: supported.length, ...totals })
    }).catch((e: Error) => {
      if (!cancelled) setError(e.message || "加载订阅额度失败")
    }).finally(() => {
      if (!cancelled) setLoading(false)
    })
    return () => { cancelled = true }
  }, [channels.data, refreshTick])

  return { data, loading: channels.loading || loading, error: channels.error || error }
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

// useMultiChannelRates 把多个上游渠道的倍率分组拉回来合并去重，
// 供订阅规则"多选渠道 + 指定分组"场景使用。复用 fetchShared 缓存，
// 单渠道请求仍与 useChannelRates 共享，不会重复打接口。
export function useMultiChannelRates(channelIDs: number[]) {
  const [data, setData] = useState<RateSnapshot[] | null>(null)
  const [loading, setLoading] = useState(false)
  const [bump, setBump] = useState(0)
  const refreshTick = useRefreshTick()
  const key = channelIDs.slice().sort((a, b) => a - b).join(",")

  useEffect(() => {
    if (channelIDs.length === 0) {
      setData(null)
      setLoading(false)
      return
    }
    let cancelled = false
    setLoading(true)
    Promise.all(
      channelIDs.map((id) =>
        fetchShared<RateSnapshot[]>(
          `/channels/${id}/rates`,
          cacheKey(`/channels/${id}/rates`, refreshTick, bump),
        ),
      ),
    )
      .then((results) => {
        if (cancelled) return
        setData(results.flat())
      })
      .catch(() => {
        if (!cancelled) setData(null)
      })
      .finally(() => {
        if (!cancelled) setLoading(false)
      })
    return () => {
      cancelled = true
    }
    // channelIDs 是数组引用，用排序后的 key 字符串做依赖避免每次渲染都触发
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, refreshTick, bump])

  return { data, loading, refetch: () => setBump((b) => b + 1) }
}

export function useRateGroups(scope: RateScope = "all") {
  return useApi<RateGroupView[]>(`/rate-groups?scope=${scope}`)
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

export function useSystemConfig() {
  return useApi<SystemConfigResponse>("/settings/config")
}
