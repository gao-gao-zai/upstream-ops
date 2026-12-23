"use client"

import { useMemo, useState } from "react"
import { AlertTriangle, Calculator, Loader2, RefreshCw } from "lucide-react"
import { Line, LineChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts"
import { toast } from "sonner"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { MarginQualityBadge } from "@/components/downstream/margin-quality-badge"
import { apiFetch } from "@/lib/api"
import { consumptionProfit, coveredRevenue, reportedCost } from "@/lib/margin-display"
import type { MarginBreakdownItem, MarginFact } from "@/lib/api-types"
import { useMarginBreakdown, useMarginSummary, useMarginTrend } from "@/lib/queries"
import { money, percent, percentagePoints, relativeTime } from "@/lib/format"
import { cn } from "@/lib/utils"

const periods = [
  { days: 1, label: "今日" },
  { days: 7, label: "7 天" },
  { days: 30, label: "30 天" },
  { days: 90, label: "90 天" },
]

function unixSeconds(value: Date) {
  return Math.floor(value.getTime() / 1000)
}

function rangeFor(days: number) {
  const end = new Date()
  const start = new Date(end)
  start.setHours(0, 0, 0, 0)
  start.setDate(start.getDate() - (days - 1))
  return { start: unixSeconds(start), end: unixSeconds(end) }
}

function marginClass(value: number | null) {
  if (value == null) return "text-muted-foreground"
  if (value < 0) return "text-danger"
  if (value < 0.2) return "text-warning"
  return "text-success"
}

function Metric({ label, value, footer, tone }: { label: string; value: string; footer: string; tone?: string }) {
  return (
    <div className="min-w-0 border-t border-border px-4 py-4 first:border-t-0 sm:border-l sm:border-t-0 sm:first:border-l-0">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p className={cn("mt-1 truncate text-2xl font-semibold tabular-nums", tone)}>{value}</p>
      <p className="mt-1 truncate text-[11px] text-muted-foreground">{footer}</p>
    </div>
  )
}

export function DownstreamMarginAnalytics({ enabled, readOnly = false }: { enabled: boolean; readOnly?: boolean }) {
  const [days, setDays] = useState(30)
  const [custom, setCustom] = useState<{ start: string; end: string } | null>(null)
  const [scope, setScope] = useState<"group" | "channel">("group")
  const [refreshing, setRefreshing] = useState(false)
  const [reconciling, setReconciling] = useState(false)
  const [selected, setSelected] = useState<MarginBreakdownItem | null>(null)
  const [detail, setDetail] = useState<MarginFact[]>([])
  const range = useMemo(() => {
    if (custom) {
      const start = new Date(`${custom.start}T00:00:00`)
      const end = new Date(`${custom.end}T23:59:59`)
      return { start: unixSeconds(start), end: unixSeconds(end) }
    }
    return rangeFor(days)
  }, [custom, days])
  const interval = custom ? "day" : days <= 1 ? "hour" : days > 60 ? "week" : "day"
  const summary = useMarginSummary(enabled, range.start, range.end)
  const trend = useMarginTrend(enabled, range.start, range.end, interval)
  const breakdown = useMarginBreakdown(enabled, scope, range.start, range.end)
  const data = summary.data
  const consumptionAdjustedGrossProfit = consumptionProfit(data)

  async function refresh() {
    setRefreshing(true)
    try {
      await apiFetch("/downstream/margins/refresh", { method: "POST" })
      summary.refetch()
      trend.refetch()
      breakdown.refetch()
      toast.success("毛利数据已刷新")
    } catch (error) {
      toast.error((error as Error).message || "刷新失败")
    } finally {
      setRefreshing(false)
    }
  }

  async function reconcile() {
    setReconciling(true)
    try {
      await apiFetch("/downstream/margins/reconcile", { method: "POST" })
      summary.refetch()
      trend.refetch()
      breakdown.refetch()
      toast.success("今日毛利数据已清算")
    } catch (error) {
      toast.error((error as Error).message || "清算失败")
    } finally {
      setReconciling(false)
    }
  }

  async function openDetail(item: MarginBreakdownItem) {
    setSelected(item)
    setDetail([])
    const query = new URLSearchParams({ scope, id: item.id, start: String(range.start), end: String(range.end) })
    try {
      setDetail(await apiFetch<MarginFact[]>(`/downstream/margins/detail?${query}`))
    } catch (error) {
      toast.error((error as Error).message || "读取毛利明细失败")
    }
  }

  if (!enabled) {
    return <div className="flex h-48 items-center justify-center rounded-md border border-dashed border-border text-sm text-muted-foreground">启用并保存下游实例后开始采集毛利数据</div>
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex overflow-x-auto rounded-md border border-border bg-background">
            {periods.map((period) => (
            <button key={period.days} type="button" onClick={() => { setDays(period.days); setCustom(null) }} className={cn("h-8 shrink-0 border-l border-border px-3 text-xs first:border-l-0", !custom && days === period.days ? "bg-foreground text-background" : "text-muted-foreground hover:bg-muted")}>{period.label}</button>
          ))}
          <label className={cn("flex h-8 shrink-0 items-center border-l border-border px-2 text-xs", custom ? "bg-foreground text-background" : "text-muted-foreground")}>
            自定义
            <input type="date" className="sr-only" onChange={(event) => { const value = event.target.value; if (!value) return; const currentEnd = custom?.end || new Date().toISOString().slice(0, 10); setCustom({ start: value, end: currentEnd }) }} />
          </label>
        </div>
        {custom ? <div className="flex items-center gap-1 text-xs text-muted-foreground"><input aria-label="开始日期" type="date" value={custom.start} onChange={(event) => setCustom({ ...custom, start: event.target.value })} className="h-8 rounded-md border border-border bg-background px-2" /><span>至</span><input aria-label="结束日期" type="date" value={custom.end} onChange={(event) => setCustom({ ...custom, end: event.target.value })} className="h-8 rounded-md border border-border bg-background px-2" /></div> : null}
        <div className="flex flex-wrap items-center gap-2">
          <Button type="button" variant="outline" size="sm" onClick={refresh} disabled={refreshing || reconciling || readOnly}>
            {refreshing ? <Loader2 className="animate-spin" /> : <RefreshCw />}刷新当前小时
          </Button>
          <Button type="button" variant="outline" size="sm" onClick={reconcile} disabled={refreshing || reconciling || readOnly}>
            {reconciling ? <Loader2 className="animate-spin" /> : <Calculator />}清算今日
          </Button>
        </div>
      </div>

      <Card className="gap-0 overflow-hidden border border-border py-0 shadow-none">
        <div className="flex items-center justify-between gap-3 px-4 py-3">
          <div>
            <p className="text-sm font-semibold">经营结果</p>
            <p className="mt-0.5 text-xs text-muted-foreground">{data?.updated_at ? `${relativeTime(data.updated_at)}更新` : summary.loading ? "正在汇总" : "暂无已采集数据"}</p>
          </div>
          {data ? <MarginQualityBadge quality={data.quality} pending={data.settlement_status === "pending"} /> : null}
        </div>
        <div className="grid border-t border-border sm:grid-cols-2 lg:grid-cols-5">
          <Metric label="已覆盖毛利率" value={percent(data?.gross_margin_rate)} footer={`已覆盖收入 ${money(coveredRevenue(data))} · 成本 ${money(data?.cost)}`} tone={marginClass(data?.gross_margin_rate ?? null)} />
          <Metric label="预期毛利率" value={percent(data?.expected_gross_margin_rate)} footer="按当前倍率和同期用量结构估算" />
          <Metric label="较预期偏差" value={percentagePoints(data?.variance_pp)} footer={data?.variance_pp == null ? "等待实际成本覆盖" : data.variance_pp < 0 ? "低于当前预期" : "达到或高于预期"} tone={data?.variance_pp != null && data.variance_pp < 0 ? "text-danger" : data?.variance_pp != null ? "text-success" : "text-muted-foreground"} />
          <Metric label="已采集毛利额" value={money(data?.gross_profit)} footer={`收入覆盖率 ${percent(data?.coverage_rate)}`} tone={data?.gross_profit != null && data.gross_profit < 0 ? "text-danger" : "text-foreground"} />
          <Metric label="按消费折算毛利额" value={money(consumptionAdjustedGrossProfit)} footer={consumptionAdjustedGrossProfit == null ? "待成本覆盖全部收入后折算" : "消费 × 已覆盖毛利率"} tone={consumptionAdjustedGrossProfit != null && consumptionAdjustedGrossProfit < 0 ? "text-danger" : "text-foreground"} />
        </div>
        <p className="px-4 pb-3 text-xs text-muted-foreground">总收入 {money(data?.revenue)}。毛利只统计有成本依据的收入，可能含估算。累计用量按快照间隔分摊，无法关联到当小时收入的扣费不计入这里的成本。</p>
      </Card>

      <Card className="border border-border shadow-none">
        <CardHeader className="flex flex-row items-center justify-between pb-2">
          <CardTitle className="text-base">毛利率趋势</CardTitle>
          <div className="flex items-center gap-3 text-xs text-muted-foreground"><span className="inline-flex items-center gap-1"><span className="size-2 rounded-full bg-success" />实际</span><span className="inline-flex items-center gap-1"><span className="size-2 rounded-full bg-brand" />预期</span></div>
        </CardHeader>
        <CardContent>
          <div className="h-72 w-full">
            {trend.loading ? <div className="flex h-full items-center justify-center"><Loader2 className="animate-spin text-muted-foreground" /></div> : (trend.data?.length ?? 0) === 0 ? <div className="flex h-full items-center justify-center text-sm text-muted-foreground">暂无历史毛利数据，等待采集或回填完成</div> : (
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={(trend.data ?? []).map((point) => ({ ...point, label: new Date(point.start).toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" }), actual: point.gross_margin_rate == null ? null : point.gross_margin_rate * 100, expected: point.expected_gross_margin_rate == null ? null : point.expected_gross_margin_rate * 100 }))} margin={{ top: 8, right: 12, left: -12, bottom: 0 }}>
                  <CartesianGrid stroke="var(--border)" strokeDasharray="3 3" vertical={false} />
                  <XAxis dataKey="label" tickLine={false} axisLine={false} tick={{ fill: "var(--muted-foreground)", fontSize: 11 }} />
                  <YAxis tickLine={false} axisLine={false} tick={{ fill: "var(--muted-foreground)", fontSize: 11 }} tickFormatter={(value) => `${value}%`} />
                  <Tooltip formatter={(value) => [`${Number(value).toFixed(1)}%`]} labelClassName="text-xs" contentStyle={{ borderColor: "var(--border)", borderRadius: 6, background: "var(--popover)" }} />
                  <Line type="monotone" dataKey="actual" name="实际毛利率" stroke="var(--success)" strokeWidth={2} connectNulls={false} dot={false} activeDot={{ r: 4 }} />
                  <Line type="monotone" dataKey="expected" name="预期毛利率" stroke="var(--brand)" strokeWidth={2} strokeDasharray="5 4" connectNulls={false} dot={false} activeDot={{ r: 4 }} />
                </LineChart>
              </ResponsiveContainer>
            )}
          </div>
        </CardContent>
      </Card>

      <Card className="border border-border shadow-none">
        <CardHeader className="flex flex-col gap-3 pb-2 sm:flex-row sm:items-center sm:justify-between">
          <div><CardTitle className="text-base">风险明细</CardTitle><p className="mt-1 text-xs text-muted-foreground">默认从低毛利到高毛利排列</p></div>
          <Tabs value={scope} onValueChange={(value) => setScope(value as "group" | "channel")}><TabsList><TabsTrigger value="group">按分组</TabsTrigger><TabsTrigger value="channel">按渠道</TabsTrigger></TabsList></Tabs>
        </CardHeader>
        <CardContent>
          <div className="overflow-x-auto">
          <Table className="min-w-[720px]">
            <TableHeader><TableRow><TableHead>名称</TableHead><TableHead>实际</TableHead><TableHead>预期</TableHead><TableHead>估算预期</TableHead><TableHead>偏差</TableHead><TableHead>已采集毛利额</TableHead><TableHead>收入覆盖率</TableHead><TableHead>状态</TableHead></TableRow></TableHeader>
            <TableBody>
              {breakdown.loading ? <TableRow><TableCell colSpan={8} className="h-28 text-center"><Loader2 className="mx-auto animate-spin text-muted-foreground" /></TableCell></TableRow> : (breakdown.data?.items ?? []).length === 0 ? <TableRow><TableCell colSpan={8} className="h-28 text-center text-muted-foreground">暂无可分析数据</TableCell></TableRow> : (breakdown.data?.items ?? []).map((item) => (
                <TableRow key={item.id} className="cursor-pointer" onClick={() => void openDetail(item)}>
                  <TableCell className="font-medium">{item.name}</TableCell>
                  <TableCell className={cn("font-semibold tabular-nums", marginClass(item.gross_margin_rate))}>{percent(item.gross_margin_rate)}</TableCell>
                  <TableCell className="tabular-nums">{percent(item.expected_gross_margin_rate)}</TableCell>
                  <TableCell className="tabular-nums">{percent(item.estimated_expected_gross_margin_rate)}</TableCell>
                  <TableCell className={cn("tabular-nums", (item.variance_pp ?? 0) < 0 ? "text-danger" : "text-success")}>{percentagePoints(item.variance_pp)}</TableCell>
                  <TableCell className="tabular-nums">{money(item.gross_profit)}</TableCell>
                  <TableCell className="tabular-nums">{percent(item.coverage_rate)}</TableCell>
                  <TableCell><MarginQualityBadge quality={item.quality} pending={item.settlement_status === "pending"} /></TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
          </div>
        </CardContent>
      </Card>

      <Sheet open={Boolean(selected)} onOpenChange={(open) => { if (!open) setSelected(null) }}>
        <SheetContent className="w-full overflow-y-auto sm:max-w-xl">
          <SheetHeader><SheetTitle>{selected?.name || "毛利明细"}</SheetTitle><SheetDescription>收入、成本归属及模型用量明细</SheetDescription></SheetHeader>
          {selected ? <div className="mt-5 grid grid-cols-2 gap-3"><div className="rounded-md border p-3"><p className="text-xs text-muted-foreground">已覆盖毛利率</p><p className={cn("mt-1 text-xl font-semibold", marginClass(selected.gross_margin_rate))}>{percent(selected.gross_margin_rate)}</p></div><div className="rounded-md border p-3"><p className="text-xs text-muted-foreground">已覆盖收入 / 成本</p><p className="mt-1 text-sm font-semibold">{money(coveredRevenue(selected))} / {money(selected.cost)}</p></div></div> : null}
          <div className="mt-4 space-y-2">
            {detail.length === 0 ? <p className="py-8 text-center text-sm text-muted-foreground">暂无模型明细</p> : detail.map((fact) => (
              <div key={fact.id} className="rounded-md border border-border p-3">
                <div className="flex items-start justify-between gap-3"><div className="min-w-0"><p className="truncate text-sm font-medium">{fact.model_name || "未标记模型"}</p><p className="mt-0.5 truncate text-xs text-muted-foreground">{fact.downstream_channel_name} · {fact.downstream_group || "未分组"}</p></div><MarginQualityBadge quality={fact.quality} pending={fact.settlement_status === "pending"} /></div>
                <div className="mt-3 grid grid-cols-3 gap-2 text-xs"><div><p className="text-muted-foreground">收入</p><p className="mt-0.5 font-medium">{money(fact.revenue)}</p></div><div><p className="text-muted-foreground">成本</p><p className="mt-0.5 font-medium">{money(reportedCost(fact))}</p></div><div><p className="text-muted-foreground">上游 Key</p><p className="mt-0.5 truncate font-medium">{fact.upstream_key_name || "未绑定"}</p></div></div>
                {fact.quality !== "exact" ? <p className="mt-3 flex items-center gap-1.5 text-xs text-warning"><AlertTriangle className="size-3.5" />该项包含估算或缺失数据</p> : null}
              </div>
            ))}
          </div>
        </SheetContent>
      </Sheet>
    </div>
  )
}
