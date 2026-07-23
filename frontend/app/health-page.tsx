"use client"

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
  Plus,
  RotateCcw,
  RefreshCw,
  Settings2,
  ShieldAlert,
  TimerReset,
  X,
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
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { apiFetch } from "@/lib/api"
import type {
  HealthChannelOverview,
  HealthBackfillAPIFormat,
  HealthGroupOverview,
  HealthObservation,
  HealthSettings,
  HealthState,
  HealthTarget,
  HealthTargetOverrides,
  HealthThresholdPolicy,
  HealthThresholdPreview,
  HealthTrendPoint,
} from "@/lib/api-types"
import {
  useHealthObservations,
  useHealthOverview,
  useHealthTransitions,
  useHealthTrend,
} from "@/lib/queries"
import { dateTime, decimal, percent, relativeTime, shortTime } from "@/lib/format"
import { cn } from "@/lib/utils"

const windows = ["15m", "1h", "6h", "24h", "7d", "30d"] as const
type HealthWindow = typeof windows[number]
type ChannelScope = "current" | "history" | "all"

const stateText: Record<HealthState, string> = {
  healthy: "健康",
  degraded: "降级",
  open: "故障",
  half_open: "恢复观察",
  unknown: "未知",
  manual_off: "未监控",
}

function stateClass(state: HealthState) {
  if (state === "healthy") return "border-success/30 bg-success/10 text-success"
  if (state === "degraded" || state === "half_open") return "border-warning/30 bg-warning/10 text-warning"
  if (state === "open") return "border-danger/30 bg-danger/10 text-danger"
  return "border-border bg-muted text-muted-foreground"
}

function StateBadge({ state }: { state: HealthState }) {
  return <Badge variant="outline" className={stateClass(state)}>{stateText[state]}</Badge>
}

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
}: {
  data: HealthTrendPoint[]
  window: HealthWindow
  mode: "availability" | "performance"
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
              if (name === "可用率") return [percent(Number(value)), name]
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
              name="可用率"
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
  const [expanded, setExpanded] = useState(false)
  const groupChannels = channels.filter((channel) =>
    !channel.target.retired_at &&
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
            <GroupMetric label="实际请求可用率" value={percent(group.metrics.availability)} detail={`${group.metrics.success_count} 成功 · 按请求分组统计`} />
            <GroupMetric label="TTFT P95" value={duration(group.metrics.ttft_p95_ms)} detail={`P50 ${duration(group.metrics.ttft_p50_ms)}`} />
            <GroupMetric label="输出 TPS" value={tps(group.metrics.output_tps_p50)} detail={`P95 ${tps(group.metrics.output_tps_p95)}`} />
            <GroupMetric label="有效实际请求 / 失败" value={`${group.metrics.request_count} / ${group.metrics.failure_count}`} detail={`${window} · 忽略 ${group.metrics.ignored_error_count}`} tone={group.metrics.failure_count > 0 ? "text-danger" : undefined} />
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
                ) : groupChannels.map((channel) => (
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
                    <TableCell className="text-right font-medium tabular-nums">{percent(channel.metrics.availability)}</TableCell>
                    <TableCell className="text-right tabular-nums">{duration(channel.metrics.ttft_p95_ms)}</TableCell>
                    <TableCell className="text-right tabular-nums">{tps(channel.metrics.output_tps_p50)}</TableCell>
                    <TableCell className="text-right tabular-nums">
                      {channel.metrics.request_count.toLocaleString("en-US")} / <span className={channel.metrics.failure_count > 0 ? "text-danger" : ""}>{channel.metrics.failure_count}</span>
                      {channel.metrics.ignored_error_count > 0 ? <p className="text-[10px] text-muted-foreground">已忽略 {channel.metrics.ignored_error_count} 个错误</p> : null}
                    </TableCell>
                    <TableCell className="whitespace-nowrap" title={dateTime(channel.observed_at)}>
                      {relativeTime(channel.observed_at)}
                      <p className="text-[10px] text-muted-foreground">{dateTime(channel.observed_at)}</p>
                    </TableCell>
                  </TableRow>
                ))}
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

function NumberField({
  label,
  value,
  onChange,
  step = "1",
  min = "0",
  max,
}: {
  label: string
  value: number
  onChange: (value: number) => void
  step?: string
  min?: string
  max?: string
}) {
  return (
    <div className="space-y-1">
      <Label className="text-[11px] text-muted-foreground">{label}</Label>
      <Input
        type="number"
        min={min}
        max={max}
        step={step}
        value={String(value)}
        onChange={(event) => onChange(Number(event.target.value))}
        className="h-8 text-xs tabular-nums"
      />
    </div>
  )
}

function cloneThresholds(value: HealthThresholdPolicy): HealthThresholdPolicy {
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

type ThresholdSection = "unknown" | "open" | "degraded" | "half_open" | "healthy"

function StatusCodeFilterEditor({
  value,
  onChange,
}: {
  value: HealthThresholdPolicy
  onChange: (value: HealthThresholdPolicy) => void
}) {
  const [draft, setDraft] = useState("")
  const filter = value.observation_filter

  function updateFilter(patch: Partial<HealthThresholdPolicy["observation_filter"]>) {
    onChange({
      ...value,
      observation_filter: { ...filter, ...patch },
    })
  }

  function addStatusCodes() {
    const tokens = draft.split(/[\s,，]+/).filter(Boolean)
    if (tokens.length === 0) return
    const parsed = tokens.map((token) => Number(token))
    const invalid = parsed.find((code) => !Number.isInteger(code) || code < 100 || code > 599)
    if (invalid != null) {
      toast.error("状态码必须是 100 到 599 之间的整数")
      return
    }
    const next = Array.from(new Set([...filter.ignored_status_codes, ...parsed])).sort((left, right) => left - right)
    if (next.length > 64) {
      toast.error("最多配置 64 个忽略状态码")
      return
    }
    updateFilter({ ignored_status_codes: next })
    setDraft("")
  }

  function removeStatusCode(code: number) {
    updateFilter({ ignored_status_codes: filter.ignored_status_codes.filter((item) => item !== code) })
  }

  return (
    <div className="border-t border-border px-3 py-3">
      <p className="mb-2 text-xs font-medium">错误过滤</p>
      <div className="grid gap-4 lg:grid-cols-[minmax(0,1fr)_240px]">
        <div className="space-y-2">
          <Label className="text-[11px] text-muted-foreground">忽略的下游状态码</Label>
          <div className="flex gap-2">
            <Input
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              onBlur={() => {
                if (draft.trim()) addStatusCodes()
              }}
              onKeyDown={(event) => {
                if (event.key === "Enter") {
                  event.preventDefault()
                  addStatusCodes()
                }
              }}
              placeholder="400, 404, 429"
              inputMode="numeric"
              className="h-8 text-xs"
            />
            <Button
              type="button"
              variant="outline"
              size="icon"
              className="size-8 shrink-0"
              onMouseDown={(event) => event.preventDefault()}
              onClick={addStatusCodes}
              aria-label="添加状态码"
              title="添加状态码"
            >
              <Plus className="size-4" />
            </Button>
          </div>
          <div className="flex min-h-7 flex-wrap gap-1.5">
            {filter.ignored_status_codes.length > 0 ? filter.ignored_status_codes.map((code) => (
              <Badge key={code} variant="outline" className="gap-1 font-mono text-[10px]">
                {code}
                <button
                  type="button"
                  onClick={() => removeStatusCode(code)}
                  className="text-muted-foreground hover:text-foreground"
                  aria-label={`移除状态码 ${code}`}
                >
                  <X className="size-3" />
                </button>
              </Badge>
            )) : (
              <span className="text-[11px] text-muted-foreground">不忽略状态码</span>
            )}
          </div>
        </div>
        <div className="flex items-center justify-between gap-3 border-l-0 border-border lg:border-l lg:pl-4">
          <Label className="text-xs font-medium">忽略客户端取消</Label>
          <Switch
            checked={filter.ignore_client_cancelled}
            onCheckedChange={(checked) => updateFilter({ ignore_client_cancelled: checked })}
            aria-label="忽略客户端取消"
          />
        </div>
      </div>
    </div>
  )
}

function ThresholdEditor({
  value,
  onChange,
}: {
  value: HealthThresholdPolicy
  onChange: (value: HealthThresholdPolicy) => void
}) {
  function updateSection(section: ThresholdSection, patch: Record<string, number>) {
    onChange({
      ...value,
      [section]: { ...value[section], ...patch },
    })
  }

  return (
    <div className="border-y border-border">
      <div className="grid gap-3 px-3 py-3 sm:grid-cols-2 lg:grid-cols-4">
        <NumberField
          label="评估窗口（秒）"
          value={value.evaluation_window_seconds}
          min="30"
          step="30"
          onChange={(next) => onChange({ ...value, evaluation_window_seconds: next })}
        />
      </div>
      <StatusCodeFilterEditor value={value} onChange={onChange} />
      <div className="border-t border-border px-3 py-3">
        <p className="mb-2 text-xs font-medium">未知状态</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="样本过期（秒）" value={value.unknown.stale_after_seconds} onChange={(next) => updateSection("unknown", { stale_after_seconds: next })} />
          <NumberField label="最小有效样本" value={value.unknown.minimum_samples} min="1" onChange={(next) => updateSection("unknown", { minimum_samples: next })} />
        </div>
      </div>
      <div className="border-t border-border px-3 py-3">
        <p className="mb-2 text-xs font-medium">故障状态</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="保守可用率 ≤" value={value.open.availability_enter} step="0.01" onChange={(next) => updateSection("open", { availability_enter: next })} />
          <NumberField label="统计最小样本" value={value.open.minimum_samples} min="1" onChange={(next) => updateSection("open", { minimum_samples: next })} />
          <NumberField label="连续普通失败" value={value.open.consecutive_failures} min="1" onChange={(next) => updateSection("open", { consecutive_failures: next })} />
          <NumberField label="连续鉴权失败" value={value.open.consecutive_auth_failures} min="1" onChange={(next) => updateSection("open", { consecutive_auth_failures: next })} />
          <NumberField label="连续额度失败" value={value.open.consecutive_quota_failures} min="1" onChange={(next) => updateSection("open", { consecutive_quota_failures: next })} />
          <NumberField label="持续命中（秒）" value={value.open.enter_for_seconds} onChange={(next) => updateSection("open", { enter_for_seconds: next })} />
        </div>
      </div>
      <div className="border-t border-border px-3 py-3">
        <p className="mb-2 text-xs font-medium">降级状态</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="可用率 ≤" value={value.degraded.availability_enter} step="0.01" onChange={(next) => updateSection("degraded", { availability_enter: next })} />
          <NumberField label="统计最小样本" value={value.degraded.minimum_samples} min="1" onChange={(next) => updateSection("degraded", { minimum_samples: next })} />
          <NumberField label="最小失败数" value={value.degraded.minimum_failures} min="1" onChange={(next) => updateSection("degraded", { minimum_failures: next })} />
          <NumberField label="TTFT P95 ≥（ms）" value={value.degraded.ttft_enter_ms} min="1" onChange={(next) => updateSection("degraded", { ttft_enter_ms: next })} />
          <NumberField label="持续命中（秒）" value={value.degraded.enter_for_seconds} onChange={(next) => updateSection("degraded", { enter_for_seconds: next })} />
        </div>
      </div>
      <div className="border-t border-border px-3 py-3">
        <p className="mb-2 text-xs font-medium">恢复观察</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="故障冷却（秒）" value={value.half_open.open_cooldown_seconds} onChange={(next) => updateSection("half_open", { open_cooldown_seconds: next })} />
          <NumberField label="连续探测成功" value={value.half_open.consecutive_probe_successes} min="1" onChange={(next) => updateSection("half_open", { consecutive_probe_successes: next })} />
          <NumberField label="观察时间（秒）" value={value.half_open.observation_seconds} min="1" onChange={(next) => updateSection("half_open", { observation_seconds: next })} />
          <NumberField label="允许失败数" value={value.half_open.maximum_failures} onChange={(next) => updateSection("half_open", { maximum_failures: next })} />
        </div>
      </div>
      <div className="border-t border-border px-3 py-3">
        <p className="mb-2 text-xs font-medium">健康恢复</p>
        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
          <NumberField label="恢复可用率 ≥" value={value.healthy.availability_recover} step="0.01" onChange={(next) => updateSection("healthy", { availability_recover: next })} />
          <NumberField label="恢复 TTFT ≤（ms）" value={value.healthy.ttft_recover_ms} min="1" onChange={(next) => updateSection("healthy", { ttft_recover_ms: next })} />
          <NumberField label="连续成功次数" value={value.healthy.consecutive_successes} min="1" onChange={(next) => updateSection("healthy", { consecutive_successes: next })} />
          <NumberField label="稳定持续（秒）" value={value.healthy.recover_for_seconds} onChange={(next) => updateSection("healthy", { recover_for_seconds: next })} />
        </div>
      </div>
    </div>
  )
}

function targetHasOverride(target: HealthTarget) {
  return target.backfill_delay_seconds_override != null ||
    target.poll_interval_seconds_override != null ||
    target.threshold_overrides != null
}

function TargetSettingsSheet({
  open,
  onOpenChange,
  settings,
  loading,
  onSaved,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  settings: HealthSettings | null
  loading: boolean
  onSaved: () => void
}) {
  const [draft, setDraft] = useState<HealthTarget[]>([])
  const [defaults, setDefaults] = useState<HealthSettings["defaults"] | null>(null)
  const [saving, setSaving] = useState(false)
  const [previewing, setPreviewing] = useState(false)
  const [preview, setPreview] = useState<HealthThresholdPreview | null>(null)
  const [expandedTargetKey, setExpandedTargetKey] = useState<string | null>(null)
  const [expandedGroupKeys, setExpandedGroupKeys] = useState<Set<string>>(new Set())
  const [search, setSearch] = useState("")
  const { confirm, dialog } = useConfirm()

  useEffect(() => {
    if (!settings || !open) return
    setDraft(settings.targets.map((target) => ({
      ...target,
      threshold_overrides: target.threshold_overrides ? cloneThresholds(target.threshold_overrides) : null,
      effective_thresholds: cloneThresholds(target.effective_thresholds),
    })))
    setDefaults({ ...settings.defaults, thresholds: cloneThresholds(settings.defaults.thresholds) })
    setPreview(null)
    setExpandedTargetKey(null)
    setExpandedGroupKeys(new Set())
    setSearch("")
  }, [settings, open])

  const groupedTargets = useMemo(() => {
    const query = search.trim().toLowerCase()
    const groups = new Map<string, { key: string; name: string; targets: HealthTarget[] }>()
    for (const target of draft) {
      const names = target.downstream_groups.length > 0 ? target.downstream_groups : ["未分组"]
      const targetMatches = !query ||
        target.name.toLowerCase().includes(query) ||
        target.upstream_channel_name?.toLowerCase().includes(query) ||
        target.upstream_key_name?.toLowerCase().includes(query)
      for (const name of names) {
        if (query && !targetMatches && !name.toLowerCase().includes(query)) continue
        const key = healthGroupKey(name)
        const group = groups.get(key) ?? { key, name, targets: [] }
        group.targets.push(target)
        groups.set(key, group)
      }
    }
    return Array.from(groups.values()).sort((left, right) => {
      if (left.name === "未分组") return 1
      if (right.name === "未分组") return -1
      return left.name.localeCompare(right.name, "zh-CN")
    })
  }, [draft, search])

  function setGroupExpanded(key: string, expanded: boolean) {
    setExpandedGroupKeys((current) => {
      const next = new Set(current)
      if (expanded) next.add(key)
      else next.delete(key)
      return next
    })
  }

  function update(id: number, patch: Partial<HealthTarget>) {
    setPreview(null)
    setDraft((items) => items.map((item) => item.id === id ? { ...item, ...patch } : item))
  }

  function updateDefault(key: keyof HealthSettings["defaults"], value: number) {
    setPreview(null)
    setDefaults((current) => current ? { ...current, [key]: value } : current)
  }

  function updateDefaultThresholds(value: HealthThresholdPolicy) {
    setPreview(null)
    setDefaults((current) => current ? { ...current, thresholds: value } : current)
  }

  function setOverride(id: number, enabled: boolean) {
    setPreview(null)
    setDraft((items) => items.map((target) => {
      if (target.id !== id) return target
      if (!enabled) {
        return {
          ...target,
          backfill_delay_seconds_override: null,
          stale_after_seconds_override: null,
          availability_degraded_override: null,
          availability_open_override: null,
          ttft_degraded_ms_override: null,
          poll_interval_seconds_override: null,
          threshold_overrides: null,
          effective_thresholds: defaults ? cloneThresholds(defaults.thresholds) : target.effective_thresholds,
        }
      }
      return {
        ...target,
        backfill_delay_seconds: defaults?.backfill_delay_seconds ?? target.backfill_delay_seconds,
        poll_interval_seconds: defaults?.poll_interval_seconds ?? target.poll_interval_seconds,
        backfill_delay_seconds_override: defaults?.backfill_delay_seconds ?? target.backfill_delay_seconds,
        poll_interval_seconds_override: defaults?.poll_interval_seconds ?? target.poll_interval_seconds,
        threshold_overrides: defaults ? cloneThresholds(defaults.thresholds) : cloneThresholds(target.effective_thresholds),
        effective_thresholds: defaults ? cloneThresholds(defaults.thresholds) : cloneThresholds(target.effective_thresholds),
      }
    }))
  }

  function updateOverride(id: number, field: keyof HealthTargetOverrides, value: number) {
    setPreview(null)
    setDraft((items) => items.map((target) => {
      if (target.id !== id) return target
      switch (field) {
        case "backfill_delay_seconds":
          return { ...target, backfill_delay_seconds: value, backfill_delay_seconds_override: value }
        case "stale_after_seconds":
          return { ...target, stale_after_seconds: value, stale_after_seconds_override: value }
        case "availability_degraded":
          return { ...target, availability_degraded: value, availability_degraded_override: value }
        case "availability_open":
          return { ...target, availability_open: value, availability_open_override: value }
        case "ttft_degraded_ms":
          return { ...target, ttft_degraded_ms: value, ttft_degraded_ms_override: value }
        case "poll_interval_seconds":
          return { ...target, poll_interval_seconds: value, poll_interval_seconds_override: value }
      }
    }))
  }

  function updateThresholdOverride(id: number, value: HealthThresholdPolicy) {
    setPreview(null)
    setDraft((items) => items.map((target) => target.id === id ? {
      ...target,
      threshold_overrides: value,
      effective_thresholds: value,
    } : target))
  }

  function settingsPayload() {
    if (!defaults) return null
    return {
      defaults,
      channels: draft.filter((target) => !target.retired_at).map((target) => ({
        id: target.id,
        enabled: target.enabled,
        auto_backfill_enabled: target.auto_backfill_enabled,
        backfill_model: target.backfill_model,
        backfill_api_format: target.backfill_api_format,
        threshold_overrides: target.threshold_overrides ?? null,
        overrides: {
          backfill_delay_seconds: target.backfill_delay_seconds_override ?? null,
          stale_after_seconds: null,
          availability_degraded: null,
          availability_open: null,
          ttft_degraded_ms: null,
          poll_interval_seconds: target.poll_interval_seconds_override ?? null,
        },
      })),
    }
  }

  async function runPreview(showToast = true) {
    const payload = settingsPayload()
    if (!payload) return null
    setPreviewing(true)
    try {
      const result = await apiFetch<HealthThresholdPreview>("/health/settings/preview", {
        method: "POST",
        body: JSON.stringify(payload),
      })
      setPreview(result)
      if (showToast) {
        const affected = result.changed + result.pending
        toast.success(affected > 0 ? `预演完成，${affected} 个渠道会立即或延迟变化` : "预演完成，渠道状态不变")
      }
      return result
    } finally {
      setPreviewing(false)
    }
  }

  async function save() {
    if (!defaults) return
    setSaving(true)
    try {
      const result = await runPreview(false)
      if (!result) return
      if (result.changed > 0 || result.pending > 0) {
        const accepted = await confirm({
          title: "确认应用健康阈值",
          description: `新阈值预计立即改变 ${result.changed} 个渠道，另有 ${result.pending} 个进入待切换；结果中故障 ${result.open} 个、降级 ${result.degraded} 个、未知 ${result.unknown} 个。`,
          confirmLabel: "应用配置",
        })
        if (!accepted) return
      }
      const payload = settingsPayload()
      if (!payload) return
      await apiFetch("/health/settings", {
        method: "PUT",
        body: JSON.stringify(payload),
      })
      toast.success("健康监控配置已保存")
      onOpenChange(false)
      onSaved()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "保存失败")
    } finally {
      setSaving(false)
    }
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-4xl">
        <SheetHeader>
          <SheetTitle>健康监控配置</SheetTitle>
          <SheetDescription>全局默认值统一生效，单渠道开启覆写后使用自定义值。</SheetDescription>
        </SheetHeader>
        <div className="mt-5 space-y-6">
          {loading && !settings ? (
            <div className="flex min-h-64 flex-col items-center justify-center gap-3 text-sm text-muted-foreground" aria-live="polite">
              <Loader2 className="size-5 animate-spin text-primary" />
              <span>正在同步渠道配置</span>
            </div>
          ) : (
            <>
          {defaults ? (
            <section className="border-b border-border pb-5">
              <div className="mb-3 flex items-center justify-between gap-3">
                <div>
                  <h3 className="text-sm font-medium">全局默认值</h3>
                  <p className="mt-0.5 text-[11px] text-muted-foreground">{draft.filter((target) => !target.retired_at && !targetHasOverride(target)).length} 个渠道跟随默认值</p>
                </div>
                <Badge variant="outline">默认</Badge>
              </div>
              <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
                <NumberField label="上游补全延迟（秒）" value={defaults.backfill_delay_seconds} onChange={(value) => updateDefault("backfill_delay_seconds", value)} />
                <NumberField label="采集间隔（秒）" value={defaults.poll_interval_seconds} min="10" step="5" onChange={(value) => updateDefault("poll_interval_seconds", value)} />
              </div>
              <div className="mt-4">
                <div className="mb-2">
                  <h4 className="text-xs font-medium">自动补全动态间隔</h4>
                  <p className="mt-0.5 text-[11px] text-muted-foreground">下游超过补全延迟后，按渠道最新健康状态选择主动探测间隔；状态变化后下一轮自动切换速度。</p>
                </div>
                <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
                  <NumberField label="健康（秒）" value={defaults.backfill_interval_healthy_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_healthy_seconds", value)} />
                  <NumberField label="降级（秒）" value={defaults.backfill_interval_degraded_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_degraded_seconds", value)} />
                  <NumberField label="故障（秒）" value={defaults.backfill_interval_open_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_open_seconds", value)} />
                  <NumberField label="恢复观察（秒）" value={defaults.backfill_interval_half_open_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_half_open_seconds", value)} />
                  <NumberField label="未知（秒）" value={defaults.backfill_interval_unknown_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_unknown_seconds", value)} />
                </div>
              </div>
              <div className="mt-4">
                <div className="mb-2">
                  <h4 className="text-xs font-medium">采集执行参数</h4>
                  <p className="mt-0.5 text-[11px] text-muted-foreground">保存后从下一轮采集开始生效，定时采集与立即采集共用这些参数。</p>
                </div>
                <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
                  <NumberField label="主动探测并发数（1–10）" value={defaults.probe_concurrency} min="1" max="10" onChange={(value) => updateDefault("probe_concurrency", value)} />
                  <NumberField label="单目标超时（秒，5–120）" value={defaults.probe_timeout_seconds} min="5" max="120" step="5" onChange={(value) => updateDefault("probe_timeout_seconds", value)} />
                  <NumberField label="整轮超时（秒，60–900）" value={defaults.collect_timeout_seconds} min="60" max="900" step="30" onChange={(value) => updateDefault("collect_timeout_seconds", value)} />
                </div>
              </div>
              <div className="mt-4">
                <div className="mb-2">
                  <h4 className="text-xs font-medium">状态判定阈值</h4>
                  <p className="mt-0.5 text-[11px] text-muted-foreground">进入阈值与恢复阈值分离，避免边界附近频繁切换。</p>
                </div>
                <ThresholdEditor value={defaults.thresholds} onChange={updateDefaultThresholds} />
              </div>
            </section>
          ) : null}
          <section>
            <div className="mb-3 flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
              <div>
                <h3 className="text-sm font-medium">渠道覆写</h3>
                <p className="mt-0.5 text-[11px] text-muted-foreground">{draft.filter((target) => target.retired_at == null).length} 个当前渠道</p>
              </div>
              <Input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="搜索渠道" className="h-8 w-full text-xs sm:w-48" />
            </div>
            <div className="border-y border-border">
              {groupedTargets.length === 0 ? (
                <div className="py-10 text-center text-xs text-muted-foreground">没有符合条件的渠道</div>
              ) : groupedTargets.map((group) => {
                const groupExpanded = Boolean(search.trim()) || expandedGroupKeys.has(group.key)
                const currentTargets = group.targets.filter((target) => !target.retired_at)
                const enabledCount = currentTargets.filter((target) => target.enabled).length
                const autoBackfillCount = currentTargets.filter((target) => target.auto_backfill_enabled).length
                return (
                  <Collapsible key={group.key} open={groupExpanded} onOpenChange={(value) => setGroupExpanded(group.key, value)}>
                    <div className="flex items-center gap-3 border-b border-border bg-muted/30 px-3 py-3">
                      <Layers3 className="size-4 shrink-0 text-brand" />
                      <div className="min-w-0 flex-1">
                        <div className="flex flex-wrap items-center gap-2">
                          <p className="truncate text-sm font-medium">{group.name}</p>
                          <Badge variant="outline" className="text-[10px]">{currentTargets.length} 个当前渠道</Badge>
                          <Badge variant="outline" className="text-[10px]">{enabledCount} 个监控中</Badge>
                          {autoBackfillCount > 0 ? (
                            <Badge variant="outline" className="border-primary/30 bg-primary/10 text-[10px] text-primary">
                              {autoBackfillCount} 个自动补全
                            </Badge>
                          ) : null}
                        </div>
                        {group.targets.length > currentTargets.length ? (
                          <p className="mt-0.5 text-[11px] text-muted-foreground">{group.targets.length - currentTargets.length} 个历史渠道</p>
                        ) : null}
                      </div>
                      <CollapsibleTrigger asChild>
                        <Button variant="ghost" size="icon" className="size-8" aria-label={`${group.name} 分组`}>
                          <ChevronDown className={cn("size-4 transition-transform", groupExpanded && "rotate-180")} />
                        </Button>
                      </CollapsibleTrigger>
                    </div>
                    <CollapsibleContent>
                      <div className="divide-y divide-border px-3">
                        {group.targets.map((target) => {
                          const overridden = targetHasOverride(target)
                          const targetKey = `${group.key}:${target.id}`
                          const expanded = expandedTargetKey === targetKey
                          return (
                            <Collapsible key={targetKey} open={expanded} onOpenChange={(value) => setExpandedTargetKey(value ? targetKey : null)}>
                              <div className={cn("py-3", target.retired_at && "opacity-60")}>
                      <div className="flex items-center gap-3">
                        <div className="min-w-0 flex-1">
                          <div className="flex items-center gap-2">
                            <p className="truncate text-sm font-medium">{target.name}</p>
                            {target.retired_at ? <Badge variant="outline" className="shrink-0 text-[10px]">历史</Badge> : null}
                            <Badge variant="outline" className={cn("shrink-0 text-[10px]", overridden && "border-warning/30 bg-warning/10 text-warning")}>
                              {overridden ? "已覆写" : "跟随全局"}
                            </Badge>
                            {target.auto_backfill_enabled ? (
                              <Badge variant="outline" className="shrink-0 border-primary/30 bg-primary/10 text-[10px] text-primary">自动补全</Badge>
                            ) : null}
                          </div>
                          <p className="truncate text-[11px] text-muted-foreground">
                            #{target.downstream_channel_id} · {target.upstream_channel_name || "未绑定上游"} · {target.upstream_key_name || "无 Key"} · {pollInterval(target.poll_interval_seconds)}
                          </p>
                        </div>
                        <Switch
                          checked={target.enabled}
                          disabled={Boolean(target.retired_at)}
                          onCheckedChange={(enabled) => update(target.id, { enabled })}
                          aria-label={`${target.name} 监控开关`}
                        />
                        <CollapsibleTrigger asChild>
                          <Button variant="ghost" size="icon" className="size-8" aria-label={`${target.name} 配置`}>
                            <ChevronDown className={cn("size-4 transition-transform", expanded && "rotate-180")} />
                          </Button>
                        </CollapsibleTrigger>
                      </div>
                      <CollapsibleContent>
                        <div className="mt-3 space-y-4 border-l-2 border-border pl-4">
                          <div className="mb-3 flex items-center justify-between gap-3">
                            <div className="flex items-center gap-2 text-xs">
                              <Switch checked={overridden} disabled={Boolean(target.retired_at)} onCheckedChange={(value) => setOverride(target.id, value)} aria-label={`${target.name} 覆写开关`} />
                              <span>覆写此渠道</span>
                            </div>
                            {overridden ? (
                              <Button variant="ghost" size="sm" className="h-7 px-2 text-xs" onClick={() => setOverride(target.id, false)}>
                                <RotateCcw className="size-3.5" />
                                恢复全局
                              </Button>
                            ) : null}
                          </div>
                          {overridden ? (
                            <div className="space-y-4">
                              <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
                                <NumberField label="上游补全延迟（秒）" value={target.backfill_delay_seconds} onChange={(value) => updateOverride(target.id, "backfill_delay_seconds", value)} />
                                <NumberField label="采集间隔（秒）" value={target.poll_interval_seconds} min="10" step="5" onChange={(value) => updateOverride(target.id, "poll_interval_seconds", value)} />
                              </div>
                              <ThresholdEditor
                                value={target.threshold_overrides ?? target.effective_thresholds}
                                onChange={(value) => updateThresholdOverride(target.id, value)}
                              />
                            </div>
                          ) : (
                            <p className="text-xs text-muted-foreground">当前使用全局默认值</p>
                          )}
                          <div className="border-t border-border pt-4">
                            <div className="flex items-center justify-between gap-3">
                              <div>
                                <Label className="text-xs font-medium">缺失数据自动补全</Label>
                                <p className="mt-0.5 text-[11px] text-muted-foreground">
                                  {target.upstream_channel_id && target.upstream_key_id
                                    ? "下游超过补全延迟无数据时，按健康状态动态间隔使用绑定 Key 发起流式探测"
                                    : "需先绑定上游渠道和 API Key"}
                                </p>
                              </div>
                              <Switch
                                checked={target.auto_backfill_enabled}
                                disabled={Boolean(target.retired_at) || !target.upstream_channel_id || !target.upstream_key_id}
                                onCheckedChange={(enabled) => update(target.id, {
                                  auto_backfill_enabled: enabled,
                                  backfill_api_format: enabled && !target.backfill_api_format ? "openai_chat" : target.backfill_api_format,
                                })}
                                aria-label={`${target.name} 自动补全开关`}
                              />
                            </div>
                            {target.auto_backfill_enabled ? (
                              <div className="mt-3 grid gap-3 sm:grid-cols-2">
                                <div className="space-y-1">
                                  <Label className="text-[11px] text-muted-foreground">探测模型</Label>
                                  <Input
                                    value={target.backfill_model}
                                    onChange={(event) => update(target.id, { backfill_model: event.target.value })}
                                    placeholder="例如 gpt-4.1-mini"
                                    className="h-8 text-xs"
                                  />
                                </div>
                                <div className="space-y-1">
                                  <Label className="text-[11px] text-muted-foreground">API 格式</Label>
                                  <Select
                                    value={target.backfill_api_format || "openai_chat"}
                                    onValueChange={(value) => update(target.id, { backfill_api_format: value as HealthBackfillAPIFormat })}
                                  >
                                    <SelectTrigger className="h-8 text-xs">
                                      <SelectValue />
                                    </SelectTrigger>
                                    <SelectContent>
                                      <SelectItem value="openai_chat">OpenAI Chat Completions</SelectItem>
                                      <SelectItem value="openai_responses">OpenAI Responses</SelectItem>
                                      <SelectItem value="anthropic_messages">Anthropic Messages</SelectItem>
                                    </SelectContent>
                                  </Select>
                                </div>
                              </div>
                            ) : null}
                          </div>
                        </div>
                      </CollapsibleContent>
                              </div>
                            </Collapsible>
                          )
                        })}
                      </div>
                    </CollapsibleContent>
                  </Collapsible>
                )
              })}
            </div>
          </section>
            </>
          )}
        </div>
        {preview ? (
          <div className="mt-5 border-y border-border py-3">
            <div className="flex flex-wrap items-center gap-2">
              <span className="text-xs font-medium">阈值预演</span>
              <Badge variant="outline">{preview.changed} 个状态变化</Badge>
              {preview.pending > 0 ? <Badge variant="outline">{preview.pending} 个待切换</Badge> : null}
              <Badge variant="outline" className={stateClass("open")}>故障 {preview.open}</Badge>
              <Badge variant="outline" className={stateClass("degraded")}>降级 {preview.degraded}</Badge>
              <Badge variant="outline" className={stateClass("healthy")}>健康 {preview.healthy}</Badge>
              <Badge variant="outline">未知 {preview.unknown}</Badge>
            </div>
            {preview.items.some((item) => item.before_state !== item.after_state || item.pending_state) ? (
              <div className="mt-3 max-h-40 overflow-y-auto border-t border-border">
                {preview.items.filter((item) => item.before_state !== item.after_state || item.pending_state).map((item) => (
                  <div key={item.target_id} className="flex items-center gap-2 border-b border-border px-2 py-2 text-xs last:border-b-0">
                    <span className="min-w-0 flex-1 truncate">{item.name}</span>
                    <StateBadge state={item.before_state} />
                    <ChevronRight className="size-3.5 text-muted-foreground" />
                    <StateBadge state={item.after_state} />
                    {item.pending_state ? <Badge variant="outline">待切换 {stateText[item.pending_state]}</Badge> : null}
                  </div>
                ))}
              </div>
            ) : null}
          </div>
        ) : null}
        <SheetFooter className="mt-5 border-t border-border pt-4">
          <Button variant="outline" onClick={() => void runPreview()} disabled={loading || saving || previewing || !defaults || draft.length === 0}>
            {previewing ? <Loader2 className="animate-spin" /> : <ShieldAlert />}
            预演影响
          </Button>
          <Button onClick={() => void save()} disabled={loading || saving || previewing || !defaults || draft.length === 0}>
            {saving ? <Loader2 className="animate-spin" /> : <CheckCircle2 />}
            保存配置
          </Button>
        </SheetFooter>
        {dialog}
      </SheetContent>
    </Sheet>
  )
}

function ObservationStatus({ observation }: { observation: HealthObservation }) {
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
                    ) : observations.data?.items?.length ? observations.data.items.map((item) => (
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
                    )) : (
                      <TableRow><TableCell colSpan={7} className="h-32 text-center text-muted-foreground">当前时间范围暂无请求</TableCell></TableRow>
                    )}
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
  const [window, setWindow] = useState<HealthWindow>("1h")
  const [scope, setScope] = useState<ChannelScope>("current")
  const [stateFilter, setStateFilter] = useState<HealthState | "all">("all")
  const [groupFilter, setGroupFilter] = useState("all")
  const [collecting, setCollecting] = useState(false)
  const [settingsOpen, setSettingsOpen] = useState(false)
  const [settingsLoading, setSettingsLoading] = useState(false)
  const [healthSettings, setHealthSettings] = useState<HealthSettings | null>(null)
  const [selected, setSelected] = useState<HealthChannelOverview | null>(null)
  const overview = useHealthOverview(window)

  useEffect(() => {
    if (selected) return
    const timer = windowThis.setInterval(() => overview.refetch(), 15000)
    return () => windowThis.clearInterval(timer)
  }, [overview.refetch, selected])

  const channels = useMemo(() => {
    const rows = overview.data?.channels ?? []
    return rows.filter((channel) => {
      const retired = Boolean(channel.target.retired_at)
      if (scope === "current" && retired) return false
      if (scope === "history" && !retired) return false
      if (groupFilter !== "all" && !channel.downstream_groups.some((group) => healthGroupKey(group) === groupFilter)) return false
      return stateFilter === "all" || channel.state === stateFilter
    })
  }, [overview.data, scope, stateFilter, groupFilter])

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

  async function syncTargets() {
    setSettingsOpen(true)
    setSettingsLoading(true)
    try {
      const settings = await apiFetch<HealthSettings>("/health/settings?sync=true")
      setHealthSettings(settings)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "同步渠道失败")
    } finally {
      setSettingsLoading(false)
    }
  }

  const summary = overview.data?.summary
  const activeStates = (summary?.healthy ?? 0) + (summary?.degraded ?? 0) + (summary?.open ?? 0) + (summary?.half_open ?? 0)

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
              onClick={() => void syncTargets()}
              disabled={settingsLoading}
              title="配置健康采集参数、全局状态阈值和单渠道阈值覆写"
            >
              {settingsLoading ? <Loader2 className="size-3.5 animate-spin" /> : <Settings2 className="size-3.5" />}
              {settingsLoading ? "加载中" : "健康配置"}
            </Button>
            <Button size="sm" onClick={() => void collect()} disabled={collecting}>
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
          onClick={() => void syncTargets()}
          disabled={settingsLoading}
        >
          打开设置
        </Button>
      </div>

      {overview.error ? (
        <div className="border border-danger/30 bg-danger/5 px-3 py-2 text-sm text-danger">{overview.error}</div>
      ) : null}

      <div className="grid overflow-hidden rounded-md border border-border bg-card sm:grid-cols-2 lg:grid-cols-5">
        <Metric label="健康渠道" value={String(summary?.healthy ?? 0)} detail={`${activeStates} 个启用监控`} tone="text-success" />
        <Metric label="降级 / 恢复" value={`${summary?.degraded ?? 0} / ${summary?.half_open ?? 0}`} detail="性能下降或恢复观察" tone="text-warning" />
        <Metric label="故障渠道" value={String(summary?.open ?? 0)} detail={`${summary?.unknown ?? 0} 个状态未知`} tone={(summary?.open ?? 0) > 0 ? "text-danger" : undefined} />
        <Metric label="请求数" value={(summary?.request_count ?? 0).toLocaleString("en-US")} detail={`${window} 统计窗口`} />
        <Metric label="可用率" value={percent(summary?.availability)} detail="优先采用下游请求结果" />
      </div>

      <div className="grid gap-4 border-b border-border pb-4 lg:grid-cols-2">
        <section className="min-w-0 lg:border-r lg:border-border lg:pr-4">
          <div className="mb-2 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-sm font-medium"><CheckCircle2 className="size-4 text-success" />可用率趋势</h2>
            <span className="text-[11px] text-muted-foreground">{overview.data?.trend.reduce((sum, point) => sum + point.request_count, 0) ?? 0} 个样本</span>
          </div>
          <TrendChart data={overview.data?.trend ?? []} window={window} mode="availability" />
        </section>
        <section className="min-w-0">
          <div className="mb-2 flex items-center justify-between">
            <h2 className="flex items-center gap-2 text-sm font-medium"><Gauge className="size-4 text-brand" />TTFT 与输出速度</h2>
            <span className="text-[11px] text-muted-foreground">P95 延迟 / P50 TPS</span>
          </div>
          <TrendChart data={overview.data?.trend ?? []} window={window} mode="performance" />
        </section>
      </div>

      <section>
        <div className="mb-3 flex items-center justify-between gap-3">
          <div>
            <h2 className="flex items-center gap-2 text-sm font-medium"><Layers3 className="size-4 text-brand" />分组健康</h2>
            <p className="mt-0.5 text-[11px] text-muted-foreground">每个下游分组独立展示趋势，可展开查看组内渠道</p>
          </div>
          <span className="text-[11px] text-muted-foreground">{overview.data?.groups?.length ?? 0} 个分组</span>
        </div>
        <GroupHealthCards
          groups={overview.data?.groups ?? []}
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
                {(overview.data?.groups ?? []).map((group) => (
                  <SelectItem key={group.key} value={group.key}>{group.name}</SelectItem>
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
              ) : channels.length === 0 ? (
                <TableRow><TableCell colSpan={9} className="h-36 text-center text-muted-foreground">没有符合筛选条件的渠道</TableCell></TableRow>
              ) : channels.map((channel) => {
                const target = channel.target
                const metrics = channel.metrics
                return (
                  <TableRow key={target.id} className="cursor-pointer" onClick={() => setSelected(channel)}>
                    <TableCell className="max-w-72">
                      <div className="flex items-center gap-1.5">
                        <p className="truncate font-medium">{target.name}</p>
                        {target.retired_at ? <Badge variant="outline" className="px-1 text-[10px]">历史</Badge> : null}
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
