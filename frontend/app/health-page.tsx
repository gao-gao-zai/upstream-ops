"use client"

import { useAuth } from "@/lib/auth-context"
import TargetSettingsSheet from "@/components/health/health-settings-sheet"
import { StateBadge } from "@/components/health/state-badge"
import { stateText } from "@/lib/health-state"

import { useEffect, useMemo, useState } from "react"
import {
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  ChevronDown,
  CircleHelp,
  Gauge,
  HeartPulse,
  Layers3,
  Loader2,
  RefreshCw,
  Settings2,
  ShieldAlert,
  TimerReset,
} from "lucide-react"
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip as RechartsTooltip,
  XAxis,
  YAxis,
} from "recharts"
import { toast } from "sonner"
import { useTranslation } from "react-i18next"
import { rechargeI18n } from "@/lib/i18n"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import { Label } from "@/components/ui/label"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Sheet, SheetContent, SheetDescription, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible"

import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { apiFetch } from "@/lib/api"
import type {
  HealthChannelOverview,
  HealthGroupOverview,
  HealthObservation,
  HealthSettings,
  HealthState,
  HealthTrendPoint,
} from "@/lib/api-types"
import {
  useHealthObservations,
  useHealthOverview,
  useHealthTransitions,
  useHealthTrend,
} from "@/lib/queries"
import { dateTime, decimal, money, percent, relativeTime, shortTime } from "@/lib/format"
import { cn } from "@/lib/utils"

const windows = ["15m", "1h", "6h", "24h", "7d", "30d"] as const
type HealthWindow = typeof windows[number]
type ChannelScope = "current" | "history" | "all"

function duration(value?: number | null) {
  if (value == null || !Number.isFinite(value)) return "—"
  if (value < 1000) return `${Math.round(value)} ms`
  return `${(value / 1000).toFixed(value >= 10000 ? 1 : 2)} s`
}

function tps(value?: number | null) {
  return value == null || !Number.isFinite(value) ? "—" : `${decimal(value, 1)} t/s`
}

function tokenCount(value?: number | null) {
  return value == null || !Number.isFinite(value) ? "—" : value.toLocaleString("en-US")
}

function pollInterval(value?: number | null) {
  if (value == null || !Number.isFinite(value)) return "—"
  if (value < 60) return `${Math.round(value)} 秒`
  const minutes = value / 60
  return Number.isInteger(minutes) ? `${minutes} 分钟` : `${minutes.toFixed(1)} 分钟`
}

function healthGroupKey(name: string) {
  return `downstream:${name}`
}

function chartTime(value: string, window: HealthWindow) {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return "—"
  if (window === "7d" || window === "30d") {
    return date.toLocaleDateString("zh-CN", { month: "2-digit", day: "2-digit" })
  }
  return shortTime(value)
}

function Metric({
  label,
  value,
  detail,
  tone,
}: {
  label: string
  value: string
  detail: string
  tone?: string
}) {
  return (
    <div className="min-w-0 border-t border-border px-4 py-3 first:border-t-0 sm:border-l sm:border-t-0 sm:first:border-l-0">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p className={cn("mt-1 truncate text-xl font-semibold tabular-nums", tone)}>{value}</p>
      <p className="mt-1 truncate text-[11px] text-muted-foreground">{detail}</p>
    </div>
  )
}

function GroupMetric({
  label,
  value,
  detail,
  tone,
}: {
  label: string
  value: string
  detail: string
  tone?: string
}) {
  return (
    <div className="min-w-0 bg-card px-3 py-3">
      <p className="text-[11px] text-muted-foreground">{label}</p>
      <p className={cn("mt-1 truncate text-base font-semibold tabular-nums", tone)} title={value}>{value}</p>
      <p className="mt-1 truncate text-[10px] text-muted-foreground" title={detail}>{detail}</p>
    </div>
  )
}

function TrendChart({
  data,
  window,
  mode,
  availabilityLabel = "可用率",
}: {
  data: HealthTrendPoint[]
  window: HealthWindow
  mode: "availability" | "performance"
  availabilityLabel?: string
}) {
  if (data.length === 0) {
    return <div className="flex h-56 items-center justify-center text-sm text-muted-foreground">当前时间范围暂无样本</div>
  }
  return (
    <div className="h-56 w-full">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data} margin={{ top: 10, right: 12, left: 0, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="var(--border)" opacity={0.55} />
          <XAxis
            dataKey="time"
            tickFormatter={(value) => chartTime(String(value), window)}
            axisLine={false}
            tickLine={false}
            minTickGap={24}
            tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
          />
          {mode === "availability" ? (
            <YAxis
              domain={[0, 1]}
              tickFormatter={(value) => `${Math.round(Number(value) * 100)}%`}
              axisLine={false}
              tickLine={false}
              width={40}
              tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
            />
          ) : (
            <YAxis
              yAxisId="latency"
              axisLine={false}
              tickLine={false}
              width={48}
              tickFormatter={(value) => duration(Number(value))}
              tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
            />
          )}
          {mode === "performance" ? (
            <YAxis
              yAxisId="speed"
              orientation="right"
              axisLine={false}
              tickLine={false}
              width={44}
              tickFormatter={(value) => decimal(Number(value), 0)}
              tick={{ fill: "var(--muted-foreground)", fontSize: 11 }}
            />
          ) : null}
          <RechartsTooltip
            labelFormatter={(value) => dateTime(String(value))}
            formatter={(value, name) => {
              if (name === availabilityLabel) return [percent(Number(value)), name]
              if (name === "TTFT P95") return [duration(Number(value)), name]
              return [tps(Number(value)), name]
            }}
            contentStyle={{
              borderColor: "var(--border)",
              background: "var(--background)",
              borderRadius: 6,
              fontSize: 12,
            }}
          />
          {mode === "availability" ? (
            <Line
              type="monotone"
              dataKey="availability"
              name={availabilityLabel}
              stroke="var(--success)"
              strokeWidth={2}
              dot={false}
              connectNulls
            />
          ) : (
            <>
              <Line
                yAxisId="latency"
                type="monotone"
                dataKey="ttft_p95_ms"
                name="TTFT P95"
                stroke="var(--warning)"
                strokeWidth={2}
                dot={false}
                connectNulls
              />
              <Line
                yAxisId="speed"
                type="monotone"
                dataKey="output_tps_p50"
                name="输出 TPS P50"
                stroke="var(--brand)"
                strokeWidth={2}
                dot={false}
                connectNulls
              />
            </>
          )}
        </LineChart>
      </ResponsiveContainer>
    </div>
  )
}

function GroupAvailabilityChart({
  data,
  window,
}: {
  data: HealthTrendPoint[]
  window: HealthWindow
}) {
  if (data.length === 0) {
    return <div className="flex h-40 items-center justify-center text-xs text-muted-foreground">当前时间范围暂无样本</div>
  }
  return (
    <div className="h-40 w-full">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 3" vertical={false} stroke="var(--border)" opacity={0.55} />
          <XAxis
            dataKey="time"
            tickFormatter={(value) => chartTime(String(value), window)}
            axisLine={false}
            tickLine={false}
            minTickGap={24}
            tick={{ fill: "var(--muted-foreground)", fontSize: 10 }}
          />
          <YAxis
            domain={[0, 1]}
            tickFormatter={(value) => `${Math.round(Number(value) * 100)}%`}
            axisLine={false}
            tickLine={false}
            width={38}
            tick={{ fill: "var(--muted-foreground)", fontSize: 10 }}
          />
          <RechartsTooltip
            labelFormatter={(value) => dateTime(String(value))}
            formatter={(value, name) => [percent(Number(value)), name]}
            contentStyle={{
              borderColor: "var(--border)",
              background: "var(--background)",
              borderRadius: 6,
              fontSize: 12,
            }}
          />
          <Line
            type="monotone"
            dataKey="availability"
            name="可用率"
            stroke="var(--success)"
            strokeWidth={2}
            dot={false}
            connectNulls
          />
        </LineChart>
      </ResponsiveContainer>
    </div>
  )
}

function GroupHealthCard({
  group,
  channels,
  window,
  onChannelSelect,
}: {
  group: HealthGroupOverview
  channels: HealthChannelOverview[]
  window: HealthWindow
  onChannelSelect: (channel: HealthChannelOverview) => void
}) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const requestMetrics = group.request_metrics ?? group.metrics
  const [expanded, setExpanded] = useState(false)
  const groupChannels = channels.filter((channel) =>
    !channel.target.retired_at &&
    !channel.missing_from_inventory &&
    channel.downstream_groups.some((name) => healthGroupKey(name) === group.key),
  )
  const poll = group.poll_interval_min_seconds === group.poll_interval_max_seconds
    ? pollInterval(group.poll_interval_min_seconds)
    : `${pollInterval(group.poll_interval_min_seconds)} - ${pollInterval(group.poll_interval_max_seconds)}`

  return (
    <Collapsible open={expanded} onOpenChange={setExpanded} className="overflow-hidden rounded-md border border-border bg-card">
      <div className="px-4 py-4">
        <div className="flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
          <div className="min-w-0">
            <div className="flex flex-wrap items-center gap-2">
              <h3 className="truncate text-base font-semibold">{group.name}</h3>
              {group.missing_configuration ? <Badge variant="outline" className="text-warning">{t("Invalid reference")}</Badge> : null}
              <StateBadge state={group.state} />
            </div>
            <p className="mt-1 text-xs text-muted-foreground">{group.reason || "—"}</p>
          </div>
          <CollapsibleTrigger asChild>
            <Button variant="outline" size="sm" className="shrink-0">
              {expanded ? "收起渠道" : `展开渠道 (${group.channel_count})`}
              <ChevronDown className={cn("size-4 transition-transform", expanded && "rotate-180")} />
            </Button>
          </CollapsibleTrigger>
        </div>

        <div className="mt-4 grid gap-4 lg:grid-cols-[minmax(0,1.4fr)_minmax(420px,1fr)]">
          <div className="min-w-0 lg:border-r lg:border-border lg:pr-4">
            <div className="mb-1 flex items-center justify-between gap-3">
              <p className="text-xs font-medium">可用率曲线</p>
              <span className="text-[10px] text-muted-foreground">{group.trend.reduce((sum, point) => sum + point.request_count, 0)} 个样本</span>
            </div>
            <GroupAvailabilityChart data={group.trend} window={window} />
          </div>

          <div className="grid grid-cols-2 gap-px overflow-hidden rounded-md border border-border bg-border sm:grid-cols-3">
            <GroupMetric label="实际请求可用率" value={percent(requestMetrics.availability)} detail={`${requestMetrics.success_count} 成功 · 按请求分组统计`} />
            <GroupMetric label="TTFT P95" value={duration(requestMetrics.ttft_p95_ms)} detail={`P50 ${duration(requestMetrics.ttft_p50_ms)}`} />
            <GroupMetric label="输出 TPS" value={tps(requestMetrics.output_tps_p50)} detail={`P95 ${tps(requestMetrics.output_tps_p95)}`} />
            <GroupMetric label={t("Actual requests / failures")} value={`${requestMetrics.request_count} / ${requestMetrics.failure_count}`} detail={`${window} · ${t("Unknown outcome")} ${requestMetrics.unknown_count ?? 0} · ${t("Excluded outcome")} ${requestMetrics.ignored_error_count}`} tone={requestMetrics.failure_count > 0 ? "text-danger" : undefined} />
            <GroupMetric label="启用渠道" value={`${group.enabled_channel_count} / ${group.channel_count}`} detail={`健康 ${group.healthy} · 降级 ${group.degraded} · 故障 ${group.open}`} />
            <GroupMetric label="采集间隔" value={poll} detail={`最近样本 ${relativeTime(group.observed_at)}`} />
          </div>
        </div>
      </div>

      <CollapsibleContent>
        <div className="border-t border-border">
          <div className="flex items-center justify-between gap-3 px-4 py-3">
            <div>
              <p className="text-sm font-medium">分组渠道</p>
              <p className="text-[11px] text-muted-foreground">点击渠道查看请求、趋势和状态变化</p>
            </div>
            <span className="text-xs text-muted-foreground">{groupChannels.length} 个渠道</span>
          </div>
          <div className="overflow-x-auto border-t border-border">
            <Table className="min-w-[980px] text-xs">
              <TableHeader>
                <TableRow>
                  <TableHead>渠道 / 绑定</TableHead>
                  <TableHead>状态</TableHead>
                  <TableHead className="text-right">可用率</TableHead>
                  <TableHead className="text-right">TTFT P95</TableHead>
                  <TableHead className="text-right">TPS P50</TableHead>
                  <TableHead className="text-right">请求 / 失败</TableHead>
                  <TableHead>最近样本</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {groupChannels.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={7} className="h-24 text-center text-muted-foreground">该分组暂无当前渠道</TableCell>
                  </TableRow>
                ) : groupChannels.map((channel) => {
                  const metrics = channel.request_metrics ?? channel.metrics
                  return (
                  <TableRow key={channel.target.id} className="cursor-pointer" onClick={() => onChannelSelect(channel)}>
                    <TableCell className="max-w-80">
                      <p className="truncate font-medium">{channel.target.name}</p>
                      <p className="truncate text-[10px] text-muted-foreground">
                        #{channel.target.downstream_channel_id} · {channel.target.upstream_channel_name || "未绑定上游"} · {channel.target.upstream_key_name || "无 Key"}
                      </p>
                    </TableCell>
                    <TableCell>
                      <StateBadge state={channel.state} />
                      <p className="mt-1 max-w-52 truncate text-[10px] text-muted-foreground" title={channel.reason}>{channel.reason || "—"}</p>
                    </TableCell>
                    <TableCell className="text-right font-medium tabular-nums">{percent(metrics.availability)}</TableCell>
                    <TableCell className="text-right tabular-nums">{duration(metrics.ttft_p95_ms)}</TableCell>
                    <TableCell className="text-right tabular-nums">{tps(metrics.output_tps_p50)}</TableCell>
                    <TableCell className="text-right tabular-nums">
                      {metrics.request_count.toLocaleString("en-US")} / <span className={metrics.failure_count > 0 ? "text-danger" : ""}>{metrics.failure_count}</span>
                      {metrics.ignored_error_count > 0 ? <p className="text-[10px] text-muted-foreground">已忽略 {metrics.ignored_error_count} 个错误</p> : null}
                    </TableCell>
                    <TableCell className="whitespace-nowrap" title={dateTime(channel.observed_at)}>
                      {relativeTime(channel.observed_at)}
                      <p className="text-[10px] text-muted-foreground">{dateTime(channel.observed_at)}</p>
                    </TableCell>
                  </TableRow>
                )})}
              </TableBody>
            </Table>
          </div>
        </div>
      </CollapsibleContent>
    </Collapsible>
  )
}

function GroupHealthCards({
  groups,
  channels,
  window,
  onChannelSelect,
}: {
  groups: HealthGroupOverview[]
  channels: HealthChannelOverview[]
  window: HealthWindow
  onChannelSelect: (channel: HealthChannelOverview) => void
}) {
  if (groups.length === 0) {
    return <div className="flex h-24 items-center justify-center text-sm text-muted-foreground">暂无当前渠道分组</div>
  }
  return (
    <div className="space-y-3">
      {groups.map((group) => (
        <GroupHealthCard
          key={group.key}
          group={group}
          channels={channels}
          window={window}
          onChannelSelect={onChannelSelect}
        />
      ))}
    </div>
  )
}

function ObservationStatus({ observation }: { observation: HealthObservation }) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  if (observation.failure_origin === "unknown_outcome") {
    return <Badge variant="outline">{t("Unknown outcome")}</Badge>
  }
  if (observation.failure_origin === "ignored_outcome") {
    return <Badge variant="outline">{t("Excluded outcome")}</Badge>
  }
  if (observation.success) {
    return <Badge variant="outline" className="border-success/30 bg-success/10 text-success">成功</Badge>
  }
  return <Badge variant="outline" className="border-danger/30 bg-danger/10 text-danger">失败</Badge>
}

function ChannelDetailSheet({
  channel,
  window,
  open,
  onOpenChange,
}: {
  channel: HealthChannelOverview | null
  window: HealthWindow
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const [page, setPage] = useState(1)
  const [activeTab, setActiveTab] = useState("requests")
  const targetID = channel?.target.id ?? null
  const trend = useHealthTrend(targetID, window, activeTab === "trend")
  const observations = useHealthObservations(targetID, window, page, 50, activeTab === "requests")
  const transitions = useHealthTransitions(targetID, 100, activeTab === "transitions")

  useEffect(() => {
    setPage(1)
    setActiveTab("requests")
  }, [targetID, window])

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-5xl">
        <SheetHeader>
          <div className="flex items-center gap-2">
            <SheetTitle>{channel?.target.name || "渠道详情"}</SheetTitle>
            {channel ? <StateBadge state={channel.state} /> : null}
          </div>
          <SheetDescription>
            {channel ? `下游 #${channel.target.downstream_channel_id} · ${channel.target.upstream_channel_name || "未绑定上游"} · ${channel.reason || "—"}` : "—"}
          </SheetDescription>
        </SheetHeader>
        {channel ? (
          <Tabs value={activeTab} onValueChange={setActiveTab} className="mt-5">
            <TabsList>
              <TabsTrigger value="requests">请求明细</TabsTrigger>
              <TabsTrigger value="trend">渠道趋势</TabsTrigger>
              <TabsTrigger value="transitions">状态历史</TabsTrigger>
            </TabsList>
            <TabsContent value="requests" className="mt-4">
              <div className="overflow-x-auto rounded-md border border-border">
                <Table className="min-w-[1120px] text-xs">
                  <TableHeader>
                    <TableRow>
                      <TableHead>时间</TableHead>
                      <TableHead>结果 / 来源</TableHead>
                      <TableHead>模型</TableHead>
                      <TableHead>TTFT / 总耗时</TableHead>
                      <TableHead>Token / TPS</TableHead>
                      <TableHead>上游补全</TableHead>
                      <TableHead>错误</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {observations.loading && !observations.data ? (
                      <TableRow><TableCell colSpan={7} className="h-32 text-center"><Loader2 className="mx-auto animate-spin" /></TableCell></TableRow>
                    ) : null}
                    {observations.data?.items?.map((item) => (
                      <TableRow key={item.id}>
                        <TableCell className="whitespace-nowrap" title={dateTime(item.started_at)}>
                          {dateTime(item.started_at)}
                          <p className="font-mono text-[10px] text-muted-foreground">{item.request_id || item.source_record_id}</p>
                        </TableCell>
                        <TableCell>
                          <div className="flex items-center gap-1.5"><ObservationStatus observation={item} /><span className="text-muted-foreground">{item.source === "downstream" ? "下游" : "上游"}</span></div>
                          {item.status_code ? <p className="mt-1 text-muted-foreground">HTTP {item.status_code}</p> : null}
                        </TableCell>
                        <TableCell className="max-w-44 truncate">{item.model_name || "—"}</TableCell>
                        <TableCell className="tabular-nums">{duration(item.first_token_ms)} / {duration(item.total_latency_ms)}</TableCell>
                        <TableCell className="tabular-nums">
                          {tokenCount(item.prompt_tokens)} / {tokenCount(item.completion_tokens)}
                          <p className="text-[10px] text-muted-foreground">{tps(item.output_tps)}{item.output_tps_estimated ? " 估算" : ""}</p>
                        </TableCell>
                        <TableCell>
                          <p>{item.reconcile_status || "—"}</p>
                          <p className="text-[10px] text-muted-foreground">
                            {item.upstream_record_id ? `#${item.upstream_record_id}` : item.match_confidence || "—"}
                          </p>
                        </TableCell>
                        <TableCell className="max-w-64">
                          <p className="truncate text-danger">{item.error_class || "—"}</p>
                          <p className="truncate text-[10px] text-muted-foreground" title={item.error_message}>{item.error_message || "—"}</p>
                        </TableCell>
                      </TableRow>
                    ))}
                    {!observations.loading && !observations.data?.items?.length ? <TableRow><TableCell colSpan={7} className="h-32 text-center text-muted-foreground">当前时间范围暂无请求</TableCell></TableRow> : null}
                  </TableBody>
                </Table>
              </div>
              <div className="mt-3 flex items-center justify-between text-xs text-muted-foreground">
                <span>共 {observations.data?.total ?? 0} 条</span>
                <div className="flex items-center gap-2">
                  <Button variant="outline" size="icon" className="size-8" disabled={page <= 1} onClick={() => setPage((value) => value - 1)}>
                    <ChevronLeft className="size-4" />
                  </Button>
                  <span>{page} / {observations.data?.pages ?? 1}</span>
                  <Button variant="outline" size="icon" className="size-8" disabled={page >= (observations.data?.pages ?? 1)} onClick={() => setPage((value) => value + 1)}>
                    <ChevronRight className="size-4" />
                  </Button>
                </div>
              </div>
            </TabsContent>
            <TabsContent value="trend" className="mt-4">
              <div className="grid gap-4 lg:grid-cols-2">
                <section className="border-b border-border pb-4 lg:border-b-0 lg:border-r lg:pr-4">
                  <h3 className="mb-2 text-sm font-medium">可用率</h3>
                  <TrendChart data={trend.data ?? []} window={window} mode="availability" />
                </section>
                <section>
                  <h3 className="mb-2 text-sm font-medium">TTFT 与输出速度</h3>
                  <TrendChart data={trend.data ?? []} window={window} mode="performance" />
                </section>
              </div>
            </TabsContent>
            <TabsContent value="transitions" className="mt-4">
              <div className="overflow-hidden rounded-md border border-border">
                <Table>
                  <TableHeader><TableRow><TableHead>时间</TableHead><TableHead>状态变化</TableHead><TableHead>原因</TableHead></TableRow></TableHeader>
                  <TableBody>
                    {transitions.data?.length ? transitions.data.map((item) => (
                      <TableRow key={item.id}>
                        <TableCell className="whitespace-nowrap">{dateTime(item.changed_at)}</TableCell>
                        <TableCell><div className="flex items-center gap-2"><StateBadge state={item.from_state} /><span>→</span><StateBadge state={item.to_state} /></div></TableCell>
                        <TableCell>{item.reason || "—"}</TableCell>
                      </TableRow>
                    )) : <TableRow><TableCell colSpan={3} className="h-32 text-center text-muted-foreground">暂无状态变化记录</TableCell></TableRow>}
                  </TableBody>
                </Table>
              </div>
            </TabsContent>
          </Tabs>
        ) : null}
      </SheetContent>
    </Sheet>
  )
}

export default function HealthPage() {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const { nativePartialScope } = useAuth()
  const [window, setWindow] = useState<HealthWindow>("1h")
  const [scope, setScope] = useState<ChannelScope>("current")
  const [stateFilter, setStateFilter] = useState<HealthState | "all">("all")
  const [groupFilter, setGroupFilter] = useState("all")
  const [showInvalidGroups, setShowInvalidGroups] = useState(false)
  const [collecting, setCollecting] = useState(false)
  const [collectingProbeUsage, setCollectingProbeUsage] = useState(false)
  const [settingsOpen, setSettingsOpen] = useState(false)
  const [settingsLoading, setSettingsLoading] = useState(false)
  const [healthSettings, setHealthSettings] = useState<HealthSettings | null>(null)
  const [selected, setSelected] = useState<HealthChannelOverview | null>(null)
  const overview = useHealthOverview(window)
  const refetchOverview = overview.refetch
  const visibleGroups = useMemo(() => [
    ...(overview.data?.groups ?? []),
    ...(showInvalidGroups ? overview.data?.invalid_groups ?? [] : []),
  ], [overview.data, showInvalidGroups])
  const invalidGroupNames = useMemo(
    () => new Set((overview.data?.invalid_groups ?? []).map((group) => group.name)),
    [overview.data],
  )

  useEffect(() => {
    if (selected) return
    const timer = windowThis.setInterval(() => refetchOverview(), 30000)
    return () => windowThis.clearInterval(timer)
  }, [refetchOverview, selected])

  const channels = useMemo(() => {
    const rows = overview.data?.channels ?? []
    return rows.filter((channel) => {
      const retired = Boolean(channel.target.retired_at || channel.missing_from_inventory)
      if (scope === "current" && retired) return false
      if (scope === "history" && !retired) return false
      if (scope === "current" && !showInvalidGroups && channel.downstream_groups.length > 0 &&
        channel.downstream_groups.every((name) => invalidGroupNames.has(name))) return false
      if (groupFilter !== "all" && !channel.downstream_groups.some((group) => healthGroupKey(group) === groupFilter)) return false
      return stateFilter === "all" || channel.state === stateFilter
    })
  }, [overview.data, scope, stateFilter, groupFilter, showInvalidGroups, invalidGroupNames])

  async function collect() {
    setCollecting(true)
    try {
      await apiFetch("/health/collect", { method: "POST" })
      toast.success("健康数据采集完成")
      overview.refetch()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "采集失败")
    } finally {
      setCollecting(false)
    }
  }

  async function collectProbeUsage() {
    setCollectingProbeUsage(true)
    try {
      await apiFetch("/health/probe-usage/collect", { method: "POST" })
      await overview.refetch()
      toast.success("探测实际消费已刷新")
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "刷新探测消费失败")
    } finally {
      setCollectingProbeUsage(false)
    }
  }

  async function openHealthSettings() {
    setHealthSettings(null)
    setSettingsOpen(true)
    setSettingsLoading(true)
    try {
      const settings = await apiFetch<HealthSettings>("/health/settings")
      setHealthSettings(settings)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "加载健康配置失败")
    } finally {
      setSettingsLoading(false)
    }
  }

  const summary = overview.data?.summary
  const activeStates = (summary?.healthy ?? 0) + (summary?.degraded ?? 0) + (summary?.open ?? 0) + (summary?.half_open ?? 0)
  const probeConsumption = overview.data?.probe_consumption
  const probePlans = probeConsumption?.plans ?? []

  return (
    <section className="space-y-4">
      <header className="flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between">
        <div>
          <div className="flex items-center gap-2">
            <HeartPulse className="size-5" />
            <h1 className="text-lg font-semibold text-foreground">渠道健康</h1>
          </div>
          <p className="mt-1 text-xs text-muted-foreground">
            {overview.data ? `${dateTime(overview.data.start)} 至 ${dateTime(overview.data.end)}` : "加载中"}
            {" · "}页面 15 秒刷新，采集间隔可在配置中调整
          </p>
        </div>
        <div className="grid w-full gap-2 sm:flex sm:w-auto sm:flex-wrap sm:items-center">
          <div className="inline-flex h-9 w-full items-center justify-between rounded-md border border-border bg-background p-0.5 sm:w-auto sm:justify-start">
            {windows.map((value) => (
              <Button
                key={value}
                variant={window === value ? "secondary" : "ghost"}
                size="sm"
                className="h-8 min-w-11 px-2 text-xs"
                onClick={() => setWindow(value)}
              >
                {value}
              </Button>
            ))}
          </div>
          <div className="grid grid-cols-2 gap-2 sm:flex">
            <Button
              variant="outline"
              size="sm"
              className="border-primary/40 bg-primary/5 text-primary hover:bg-primary/10"
              onClick={() => void openHealthSettings()}
              disabled={settingsLoading || nativePartialScope}
              title="配置健康采集参数、全局状态阈值和单渠道阈值覆写"
            >
              {settingsLoading ? <Loader2 className="size-3.5 animate-spin" /> : <Settings2 className="size-3.5" />}
              {settingsLoading ? "加载中" : "健康配置"}
            </Button>
            <Button size="sm" onClick={() => void collect()} disabled={collecting || nativePartialScope}>
              {collecting ? <Loader2 className="size-3.5 animate-spin" /> : <RefreshCw className="size-3.5" />}
              立即采集
            </Button>
          </div>
        </div>
      </header>

      <div className="flex flex-wrap items-center justify-between gap-2 border border-primary/20 bg-primary/5 px-3 py-2 text-xs">
        <div className="flex items-center gap-2 text-primary">
          <Settings2 className="size-3.5 shrink-0" />
          <span>采集并发、超时和状态切换阈值可在“健康配置”中统一调整。</span>
        </div>
        <Button
          variant="ghost"
          size="sm"
          className="h-7 px-2 text-xs text-primary hover:bg-primary/10"
          onClick={() => void openHealthSettings()}
          disabled={settingsLoading || nativePartialScope}
        >
          打开设置
        </Button>
      </div>

      {overview.error ? (
        <div className="border border-danger/30 bg-danger/5 px-3 py-2 text-sm text-danger">{overview.error}</div>
      ) : null}

      <div className="grid overflow-hidden rounded-md border border-border bg-card sm:grid-cols-2 lg:grid-cols-6">
        <Metric label="健康渠道" value={String(summary?.healthy ?? 0)} detail={`${activeStates} 个启用监控`} tone="text-success" />
        <Metric label="降级 / 恢复" value={`${summary?.degraded ?? 0} / ${summary?.half_open ?? 0}`} detail="性能下降或恢复观察" tone="text-warning" />
        <Metric label="故障渠道" value={String(summary?.open ?? 0)} detail={`${summary?.unknown ?? 0} 个状态未知`} tone={(summary?.open ?? 0) > 0 ? "text-danger" : undefined} />
        <Metric label="实际请求数" value={(summary?.request_count ?? 0).toLocaleString("en-US")} detail={`${window} · ${t("Unknown outcome")} ${summary?.unknown_count ?? 0} · ${t("Excluded outcome")} ${summary?.ignored_count ?? 0}`} />
        <Metric label="总可用率" value={percent(summary?.availability)} detail={t("Successes / requests with known outcomes")} />
        <Metric
          label="探测实际消费"
          value={money(probeConsumption?.total.actual_cost, { precise: true })}
          detail={`${tokenCount(probeConsumption?.total.total_tokens)} Token · ${(probeConsumption?.total.request_count ?? 0).toLocaleString("en-US")} 次`}
        />
      </div>

      <div className="grid gap-4 border-b border-border pb-4 lg:grid-cols-2">
        <section className="min-w-0 lg:border-r lg:border-border lg:pr-4">
          <div className="mb-2 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-sm font-medium"><CheckCircle2 className="size-4 text-success" />总可用率</h2>
            <span className="text-[11px] text-muted-foreground">{overview.data?.total_availability_trend?.reduce((sum, point) => sum + point.request_count, 0) ?? 0} 个实际请求</span>
          </div>
          <TrendChart
            data={overview.data?.total_availability_trend ?? []}
            window={window}
            mode="availability"
            availabilityLabel="总可用率"
          />
        </section>
        <section className="min-w-0">
          <div className="mb-2 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-sm font-medium"><Gauge className="size-4 text-brand" />TTFT 与输出速度</h2>
            <span className="text-[11px] text-muted-foreground">P95 延迟 / P50 TPS</span>
          </div>
          <TrendChart data={overview.data?.trend ?? []} window={window} mode="performance" />
        </section>
      </div>

      <section className="border-b border-border pb-4">
        <div className="mb-3 flex flex-col gap-2 sm:flex-row sm:items-end sm:justify-between">
          <div>
            <h2 className="text-sm font-medium">探测消费</h2>
            <p className="mt-0.5 text-[11px] text-muted-foreground">
              按实际发出的主动探测请求统计，共享计划的渠道观测不会重复计费；重试按每次实际请求计入
            </p>
          </div>
          <div className="flex items-center justify-end gap-3">
            <div className="text-right text-xs text-muted-foreground">
              <span className="font-medium text-foreground">{money(probeConsumption?.total.actual_cost, { precise: true })}</span>
              <span className="mx-1">·</span>
              {tokenCount(probeConsumption?.total.total_tokens)} Token
              <span className="mx-1">·</span>
              {tokenCount(probeConsumption?.total.request_count)} 次请求
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void collectProbeUsage()}
              disabled={collectingProbeUsage || nativePartialScope}
              title="从上游刷新探测专用 Key 的实际用量"
            >
              <RefreshCw className={cn("size-4", collectingProbeUsage && "animate-spin")} />
              刷新消费
            </Button>
          </div>
        </div>
        {probePlans.length === 0 ? (
          <div className="flex h-24 items-center justify-center rounded-md border border-border text-xs text-muted-foreground">
            当前窗口暂无可归属的主动探测请求
          </div>
        ) : (
          <div className="rounded-md border border-border">
            <Table className="min-w-[760px] text-xs">
              <TableHeader>
                <TableRow>
                  <TableHead>探测计划</TableHead>
                  <TableHead className="text-right">实际请求</TableHead>
                  <TableHead className="text-right">成功</TableHead>
                  <TableHead className="text-right">Prompt</TableHead>
                  <TableHead className="text-right">Completion</TableHead>
                  <TableHead className="text-right">总 Token</TableHead>
                  <TableHead className="text-right">实际扣费</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {probePlans.map((plan) => (
                  <TableRow key={plan.probe_plan_id ?? "unassigned"}>
                    <TableCell className="font-medium">{plan.name}</TableCell>
                    <TableCell className="text-right tabular-nums">{plan.request_count.toLocaleString("en-US")}</TableCell>
                    <TableCell className="text-right tabular-nums">{plan.success_count.toLocaleString("en-US")}</TableCell>
                    <TableCell className="text-right tabular-nums">{tokenCount(plan.prompt_tokens)}</TableCell>
                    <TableCell className="text-right tabular-nums">{tokenCount(plan.completion_tokens)}</TableCell>
                    <TableCell className="text-right font-medium tabular-nums">{tokenCount(plan.total_tokens)}</TableCell>
                    <TableCell className="text-right font-medium tabular-nums">{money(plan.actual_cost, { precise: true })}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </div>
        )}
        {(probeConsumption?.legacy_observation_count ?? 0) > 0 ? (
          <p className="mt-2 text-[11px] text-muted-foreground">
            另有 {probeConsumption?.legacy_observation_count.toLocaleString("en-US")} 条历史探测观测缺少物理请求标识，未纳入上述消费合计。
          </p>
        ) : null}
      </section>

      <section>
        <div className="mb-3 flex items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-sm font-medium"><Layers3 className="size-4 text-brand" />分组健康</h2>
            <p className="mt-0.5 text-[11px] text-muted-foreground">分组状态按该组实际请求判定，可展开查看组内渠道</p>
          </div>
          <div className="flex items-center gap-3">
            {(overview.data?.invalid_groups?.length ?? 0) > 0 ? (
              <div className="flex items-center gap-2">
                <Checkbox id="health-invalid-groups" checked={showInvalidGroups} onCheckedChange={(checked) => {
                  setShowInvalidGroups(checked === true)
                  setGroupFilter("all")
                }} />
                <Label htmlFor="health-invalid-groups" className="text-xs">{t("Show invalid references")} ({overview.data?.invalid_groups?.length})</Label>
              </div>
            ) : null}
            <span className="text-[11px] text-muted-foreground">{visibleGroups.length} 个分组</span>
          </div>
        </div>
        <GroupHealthCards
          groups={visibleGroups}
          channels={overview.data?.channels ?? []}
          window={window}
          onChannelSelect={setSelected}
        />
      </section>

      <section>
        <div className="mb-3 flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <h2 className="text-sm font-medium">渠道状态</h2>
            <p className="mt-0.5 text-[11px] text-muted-foreground">{channels.length} 个渠道</p>
          </div>
          <div className="flex flex-wrap gap-2">
            <Select value={scope} onValueChange={(value) => setScope(value as ChannelScope)}>
              <SelectTrigger className="h-8 w-32 text-xs"><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="current">当前渠道</SelectItem>
                <SelectItem value="history">历史渠道</SelectItem>
                <SelectItem value="all">全部渠道</SelectItem>
              </SelectContent>
            </Select>
            <Select value={stateFilter} onValueChange={(value) => setStateFilter(value as HealthState | "all")}>
              <SelectTrigger className="h-8 w-32 text-xs"><SelectValue /></SelectTrigger>
              <SelectContent>
                <SelectItem value="all">全部状态</SelectItem>
                {Object.entries(stateText).map(([value, label]) => <SelectItem key={value} value={value}>{label}</SelectItem>)}
              </SelectContent>
            </Select>
            <Select value={groupFilter} onValueChange={setGroupFilter}>
              <SelectTrigger className="h-8 w-40 text-xs"><SelectValue placeholder="全部分组" /></SelectTrigger>
              <SelectContent>
                <SelectItem value="all">全部分组</SelectItem>
                {visibleGroups.map((group) => (
                  <SelectItem key={group.key} value={group.key}>{group.name}{group.missing_configuration ? ` · ${t("Invalid reference")}` : ""}</SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        </div>
        <div className="overflow-x-auto rounded-md border border-border bg-card">
          <Table className="min-w-[1350px] text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>渠道 / 绑定</TableHead>
                <TableHead>状态</TableHead>
                <TableHead className="text-right">可用率</TableHead>
                <TableHead className="text-right">保守可用率</TableHead>
                <TableHead className="text-right">TTFT P50 / P95</TableHead>
                <TableHead className="text-right">TPS P50 / P95</TableHead>
                <TableHead className="text-right">请求 / 失败</TableHead>
                <TableHead className="text-right">下游 / 上游</TableHead>
                <TableHead>最近样本</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {overview.loading && !overview.data ? (
                <TableRow><TableCell colSpan={9} className="h-36 text-center"><Loader2 className="mx-auto animate-spin" /></TableCell></TableRow>
              ) : null}
              {!overview.loading && channels.length === 0 ? (
                <TableRow><TableCell colSpan={9} className="h-36 text-center text-muted-foreground">没有符合筛选条件的渠道</TableCell></TableRow>
              ) : null}
              {channels.map((channel) => {
                const target = channel.target
                const metrics = channel.request_metrics ?? channel.metrics
                return (
                  <TableRow key={target.id} className="cursor-pointer" onClick={() => setSelected(channel)}>
                    <TableCell className="max-w-72">
                      <div className="flex items-center gap-1.5">
                        <p className="truncate font-medium">{target.name}</p>
                        {target.retired_at || channel.missing_from_inventory ? <Badge variant="outline" className="px-1 text-[10px]">历史</Badge> : null}
                        {channel.downstream_groups.some((name) => invalidGroupNames.has(name)) ? <Badge variant="outline" className="px-1 text-[10px] text-warning">{t("Invalid reference")}</Badge> : null}
                      </div>
                      <p className="truncate text-[10px] text-muted-foreground">
                        #{target.downstream_channel_id} · {target.upstream_channel_name || "未绑定上游"} · {target.upstream_key_name || "无 Key"}
                      </p>
                    </TableCell>
                    <TableCell>
                      <StateBadge state={channel.state} />
                      <p className="mt-1 max-w-48 truncate text-[10px] text-muted-foreground" title={channel.reason}>{channel.reason || "—"}</p>
                    </TableCell>
                    <TableCell className="text-right font-medium tabular-nums">{percent(metrics.availability)}</TableCell>
                    <TableCell className="text-right tabular-nums">{percent(metrics.conservative_availability)}</TableCell>
                    <TableCell className="text-right tabular-nums">{duration(metrics.ttft_p50_ms)} / {duration(metrics.ttft_p95_ms)}</TableCell>
                    <TableCell className="text-right tabular-nums">{tps(metrics.output_tps_p50)} / {tps(metrics.output_tps_p95)}</TableCell>
                    <TableCell className="text-right tabular-nums">
                      {metrics.request_count.toLocaleString("en-US")} / <span className={metrics.failure_count > 0 ? "text-danger" : ""}>{metrics.failure_count}</span>
                      {metrics.ignored_error_count > 0 ? <p className="text-[10px] text-muted-foreground">已忽略 {metrics.ignored_error_count} 个错误</p> : null}
                      {channel.downstream_failure_matched > 0 ? <p className="text-[10px] text-warning">{channel.downstream_failure_matched} 次上游有记录</p> : null}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">{metrics.downstream_count} / {metrics.upstream_count}</TableCell>
                    <TableCell className="whitespace-nowrap" title={dateTime(channel.observed_at)}>
                      {relativeTime(channel.observed_at)}
                      <p className="text-[10px] text-muted-foreground">{dateTime(channel.observed_at)}</p>
                    </TableCell>
                  </TableRow>
                )
              })}
            </TableBody>
          </Table>
        </div>
      </section>

      <div className="grid gap-2 text-[11px] text-muted-foreground sm:grid-cols-3">
        <div className="flex items-start gap-2"><TimerReset className="mt-0.5 size-3.5 shrink-0" /><span>输出 TPS 使用总耗时减首字延迟估算，明细中标记为“估算”。</span></div>
        <div className="flex items-start gap-2"><ShieldAlert className="mt-0.5 size-3.5 shrink-0" /><span>下游失败但上游存在用量时仍计为下游失败，并记录上游匹配。</span></div>
        <div className="flex items-start gap-2"><CircleHelp className="mt-0.5 size-3.5 shrink-0" /><span>主动补全请求作为真实健康样本参与判定；普通未验证的上游记录不参与。</span></div>
      </div>

      <TargetSettingsSheet
        open={settingsOpen}
        onOpenChange={setSettingsOpen}
        settings={healthSettings}
        loading={settingsLoading}
        onSaved={overview.refetch}
        onReload={() => void openHealthSettings()}
      />
      <ChannelDetailSheet
        channel={selected}
        window={window}
        open={Boolean(selected)}
        onOpenChange={(open) => { if (!open) setSelected(null) }}
      />
    </section>
  )
}

const windowThis = globalThis
