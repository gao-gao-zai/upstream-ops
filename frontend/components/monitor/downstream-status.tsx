"use client"

import { useMemo, useState } from "react"
import { ArrowRight, CheckCircle2, CircleOff, Network, Settings2, Users, WalletCards, XCircle } from "lucide-react"
import { useNavigate } from "react-router-dom"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { useDownstream, useDownstreamSummary, useMarginSummary, useSubscriptionQuotaSummary } from "@/lib/queries"
import { money, percent, percentagePoints, relativeTime } from "@/lib/format"
import { consumptionProfit } from "@/lib/margin-display"
import { cn } from "@/lib/utils"

const periods = [
  { days: 1, label: "今日", metric: "今日消费" },
  { days: 7, label: "7 天", metric: "近 7 天消费" },
  { days: 30, label: "30 天", metric: "近 30 天消费" },
]

function unixSeconds(value: Date) {
  return Math.floor(value.getTime() / 1000)
}

export function DownstreamStatus() {
  const navigate = useNavigate()
  const [days, setDays] = useState(1)
  const downstream = useDownstream()
  const item = downstream.data
  const summary = useDownstreamSummary(Boolean(item?.enabled), days)
  const subscriptionQuota = useSubscriptionQuotaSummary()
  const marginRange = useMemo(() => {
    const end = new Date()
    const start = new Date(end)
    start.setHours(0, 0, 0, 0)
    start.setDate(start.getDate() - (days - 1))
    return { start: unixSeconds(start), end: unixSeconds(end) }
  }, [days])
  const margins = useMarginSummary(Boolean(item?.enabled), marginRange.start, marginRange.end)
  const period = periods.find((candidate) => candidate.days === days) ?? periods[0]
  const stats = summary.data
  const consumptionAdjustedGrossProfit = stats ? consumptionProfit(margins.data, stats.period_consumed) : null

  const status = !item
    ? { label: "未配置", icon: CircleOff, cls: "text-muted-foreground bg-muted/50" }
    : !item.enabled
      ? { label: "已停用", icon: CircleOff, cls: "text-muted-foreground bg-muted/50" }
      : item.last_error
        ? { label: "连接异常", icon: XCircle, cls: "text-danger bg-danger/10" }
        : item.last_test_at
          ? { label: "连接正常", icon: CheckCircle2, cls: "text-success bg-success/10" }
          : { label: "待测试", icon: Network, cls: "text-warning bg-warning/10" }

  return (
    <Card className="gap-0 overflow-hidden border border-border py-0 shadow-none">
      <div className="flex min-h-16 flex-col gap-3 px-4 py-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex min-w-0 items-center gap-3">
          <div className={cn("flex size-9 shrink-0 items-center justify-center rounded-md", status.cls)}>
            <status.icon className="size-4" />
          </div>
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <p className="text-sm font-semibold text-foreground">{item?.name || "下游 NewAPI"}</p>
              <Badge variant="outline" className={cn("h-5 px-1.5 text-[10px]", status.cls)}>{status.label}</Badge>
            </div>
            <p className="mt-0.5 truncate text-xs text-muted-foreground">
              {downstream.loading
                ? "正在读取下游状态"
                : item
                  ? `${item.site_url}${item.remote_version ? ` · ${item.remote_version}` : ""}${item.last_test_at ? ` · ${relativeTime(item.last_test_at)}测试` : ""}`
                  : "尚未添加下游实例"}
            </p>
            {item?.last_error ? <p className="mt-0.5 line-clamp-1 text-xs text-danger">{item.last_error}</p> : null}
          </div>
        </div>

        <div className="flex items-center justify-end">
          <Button type="button" variant="outline" size="sm" onClick={() => navigate("/downstream?tab=settings")}>
            <Settings2 className="size-3.5" />
            {item ? "管理下游" : "添加下游"}
          </Button>
        </div>
      </div>

      {item?.enabled ? (
        <>
          <div className="grid border-t border-border sm:grid-cols-2 lg:grid-cols-[1.35fr_1fr_1.2fr_1fr_1.2fr]">
            <div className="min-w-0 bg-warning/[0.035] px-4 py-4 sm:col-span-2 lg:col-span-1">
              <div className="flex items-center justify-between gap-3">
                <p className="text-xs font-medium text-muted-foreground">{period.metric}</p>
                <div className="flex shrink-0 overflow-hidden rounded-md border border-border bg-background" aria-label="下游消费周期">
                  {periods.map((candidate) => (
                    <button
                      key={candidate.days}
                      type="button"
                      aria-pressed={days === candidate.days}
                      onClick={() => setDays(candidate.days)}
                      className={cn(
                        "h-7 border-l border-border px-2.5 text-xs font-medium first:border-l-0",
                        days === candidate.days
                          ? "bg-foreground text-background"
                          : "text-muted-foreground hover:bg-muted/60 hover:text-foreground",
                      )}
                    >
                      {candidate.label}
                    </button>
                  ))}
                </div>
              </div>
              <p className="mt-2 truncate text-2xl font-semibold tabular-nums text-foreground">
                {stats ? money(stats.period_consumed) : "—"}
              </p>
              <p className="mt-1 text-[11px] text-muted-foreground">
                {stats ? `${relativeTime(stats.refreshed_at)}更新` : summary.loading ? "正在统计" : "暂无数据"}
              </p>
            </div>

            <div className="min-w-0 border-t border-border px-4 py-4 sm:border-r lg:border-l lg:border-t-0">
              <p className="text-xs text-muted-foreground">用户总余额</p>
              <p className="mt-2 truncate text-xl font-semibold tabular-nums text-foreground">
                {stats ? money(stats.total_balance) : "—"}
              </p>
              <p className="mt-1 text-[11px] text-muted-foreground">全站用户剩余额度</p>
            </div>

            <div className="min-w-0 border-t border-border px-4 py-4 lg:border-t-0">
              <p className="text-xs text-muted-foreground">订阅额度</p>
              <div className="mt-2 space-y-1.5 text-[11px]">
                {(["daily", "weekly", "monthly"] as const).map((key) => {
                  const labels = { daily: "日", weekly: "周", monthly: "月" }
                  const value = subscriptionQuota.data?.[key]
                  return (
                    <div key={key} className="flex items-center justify-between gap-2 tabular-nums">
                      <span className="text-muted-foreground">{labels[key]}</span>
                      <span className="truncate text-right font-medium text-foreground">
                        {value
                          ? value.unlimited
                            ? value.limit_usd > 0
                              ? `包含不限额 · ${money(value.remaining_usd)} / ${money(value.limit_usd)}`
                              : "不限额"
                            : `${money(value.remaining_usd)} / ${money(value.limit_usd)}`
                          : subscriptionQuota.loading ? "统计中" : "不限 / —"}
                      </span>
                    </div>
                  )
                })}
              </div>
              <p className="mt-1 truncate text-[11px] text-muted-foreground">
                {subscriptionQuota.data?.subscription_count
                  ? `${subscriptionQuota.data.subscription_count} 个订阅 · ${subscriptionQuota.data.channels} 个渠道`
                  : subscriptionQuota.error ? "订阅额度读取失败" : "暂无订阅额度"}
              </p>
            </div>
            <div className="min-w-0 border-t border-border px-4 py-4 lg:border-t-0">
              <p className="text-xs text-muted-foreground">累计消费</p>
              <p className="mt-2 truncate text-xl font-semibold tabular-nums text-foreground">
                {stats ? money(stats.total_consumed) : "—"}
              </p>
              <p className="mt-1 text-[11px] text-muted-foreground">全站历史累计扣费</p>
            </div>

            <div className="border-t border-border px-4 py-4 sm:col-span-2 lg:col-span-1 lg:border-l lg:border-t-0">
              <p className="text-xs text-muted-foreground">资源状态</p>
              <div className="mt-2 grid grid-cols-2 gap-4">
                <div className="min-w-0">
                  <div className="flex items-center gap-1.5 text-muted-foreground">
                    <Users className="size-3.5" />
                    <span className="text-[11px]">用户</span>
                  </div>
                  <p className="mt-1 truncate text-base font-semibold tabular-nums text-foreground">
                    {stats?.user_count ?? "—"}
                  </p>
                  <p className="truncate text-[11px] text-muted-foreground">
                    {stats ? `${stats.active_user_count} 个启用` : summary.loading ? "正在汇总" : "暂无数据"}
                  </p>
                </div>
                <div className="min-w-0 border-l border-border pl-4">
                  <div className="flex items-center gap-1.5 text-muted-foreground">
                    <WalletCards className="size-3.5" />
                    <span className="text-[11px]">渠道</span>
                  </div>
                  <p className="mt-1 truncate text-base font-semibold tabular-nums text-foreground">
                    {stats ? `${stats.enabled_channel_count} / ${stats.channel_count}` : "—"}
                  </p>
                  <p className="truncate text-[11px] text-muted-foreground">
                    {stats ? `${Math.max(0, stats.channel_count - stats.enabled_channel_count)} 个未启用` : "启用数 / 总数"}
                  </p>
                </div>
              </div>
            </div>
          </div>
          <div className="border-t border-border bg-muted/15">
            <div className="flex items-center justify-between gap-3 px-4 py-2.5">
              <div>
                <p className="text-xs font-medium text-foreground">毛利预览</p>
                <p className="mt-0.5 text-[11px] text-muted-foreground">{margins.data?.updated_at ? `${relativeTime(margins.data.updated_at)}更新 · 收入覆盖率 ${percent(margins.data.coverage_rate)}` : margins.loading ? "正在读取毛利数据" : "等待首次采集或回填"}</p>
              </div>
              <Button type="button" variant="ghost" size="sm" onClick={() => navigate("/downstream?tab=analytics")}>详情<ArrowRight /></Button>
            </div>
            <div className="grid border-t border-border sm:grid-cols-2 lg:grid-cols-5">
              <div className="px-4 py-3"><p className="text-[11px] text-muted-foreground">已覆盖毛利率</p><p className={cn("mt-1 text-lg font-semibold tabular-nums", margins.data?.gross_margin_rate != null && margins.data.gross_margin_rate < 0 ? "text-danger" : "text-success")}>{percent(margins.data?.gross_margin_rate)}</p></div>
              <div className="border-t border-border px-4 py-3 sm:border-l sm:border-t-0"><p className="text-[11px] text-muted-foreground">预期毛利率</p><p className="mt-1 text-lg font-semibold tabular-nums">{percent(margins.data?.expected_gross_margin_rate)}</p></div>
              <div className="border-t border-border px-4 py-3 sm:border-l lg:border-t-0"><p className="text-[11px] text-muted-foreground">较预期</p><p className={cn("mt-1 text-lg font-semibold tabular-nums", (margins.data?.variance_pp ?? 0) < 0 ? "text-danger" : "text-success")}>{percentagePoints(margins.data?.variance_pp)}</p></div>
              <div className="border-t border-border px-4 py-3 lg:border-l lg:border-t-0"><p className="text-[11px] text-muted-foreground">已采集毛利额</p><p className="mt-1 text-lg font-semibold tabular-nums">{money(margins.data?.gross_profit)}</p></div>
              <div className="border-t border-border px-4 py-3 lg:border-l lg:border-t-0"><p className="text-[11px] text-muted-foreground">按消费折算毛利额</p><p className="mt-1 text-lg font-semibold tabular-nums">{money(consumptionAdjustedGrossProfit)}</p><p className="mt-1 truncate text-[11px] text-muted-foreground">{margins.data?.coverage_rate === 1 ? `按${period.metric}折算` : "待成本覆盖全部收入后折算"}</p></div>
            </div>
          </div>
          {summary.error ? (
            <div className="flex items-center gap-2 border-t border-border bg-danger/5 px-4 py-2 text-xs text-danger">
              <XCircle className="size-3.5 shrink-0" />
              <span className="truncate">{summary.error}</span>
            </div>
          ) : null}
        </>
      ) : null}
    </Card>
  )
}
