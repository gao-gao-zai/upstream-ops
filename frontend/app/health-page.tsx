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
  KeyRound,
  Layers3,
  Loader2,
  Pencil,
  Plus,
  RotateCcw,
  RefreshCw,
  Settings2,
  ShieldAlert,
  TimerReset,
  Trash2,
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
import { Checkbox } from "@/components/ui/checkbox"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectSeparator,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { apiFetch } from "@/lib/api"
import type {
  HealthChannelOverview,
  HealthBackfillAPIFormat,
  HealthDedicatedProbePlanResult,
  HealthGroupOverview,
  HealthObservation,
  ChannelAPIKey,
  ChannelAPIKeyGroup,
  HealthProbePlan,
  HealthProbeSource,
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
import { dateTime, decimal, money, percent, relativeTime, shortTime } from "@/lib/format"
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

const strategyHealthyStateOptions: Array<{ state: Exclude<HealthState, "healthy">; label: string }> = [
  { state: "unknown", label: "未知" },
  { state: "degraded", label: "降级" },
  { state: "half_open", label: "恢复观察" },
  { state: "open", label: "故障" },
  { state: "manual_off", label: "手动停用" },
]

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

type HealthProbePlanDraft = Pick<
  HealthProbePlan,
  "name" | "enabled" | "probe_only" | "upstream_channel_id" | "upstream_key_id" | "model" | "api_format"
>

type ProbeSourceOption = {
  value: string
  upstreamChannelID: number
  upstreamChannelName: string
  upstreamKeyID: number
  upstreamKeyName: string
  upstreamGroupKey: string
  upstreamGroupName: string
  upstreamGroupDescription?: string
  upstreamGroupRatio?: number
  status?: string
}

type DownstreamTargetGroup = {
  key: string
  name: string
  targets: HealthTarget[]
}

type DedicatedProbePlanDraft = {
  targetID: number
  name: string
  upstreamChannelID: number
  upstreamChannelName: string
  upstreamGroupKey: string
  upstreamGroupName: string
  model: string
  apiFormat: HealthBackfillAPIFormat
}

const createDedicatedProbePlanValue = "__create_dedicated_probe_plan__"

function upstreamKeyGroupKey(key: ChannelAPIKey) {
  if (key.group_id != null) return `id:${key.group_id}`
  const code = key.group?.trim()
  if (code) return `code:${code}`
  const name = key.group_name?.trim()
  if (name) return `name:${name}`
  return "default"
}

function upstreamKeyGroupName(key: ChannelAPIKey) {
  return key.group_name?.trim() ||
    key.group?.trim() ||
    (key.group_id != null ? `分组 #${key.group_id}` : "默认上游分组")
}

function upstreamAPIKeyGroupKey(group: ChannelAPIKeyGroup) {
  if (group.id != null) return `id:${group.id}`
  const name = group.name.trim()
  return name ? `code:${name}` : "default"
}

function downstreamTargetGroup(target: HealthTarget) {
  const names = Array.from(new Set(target.downstream_groups.map((name) => name.trim()).filter(Boolean)))
    .sort((left, right) => left.localeCompare(right, "zh-CN"))
  return {
    key: names.length > 0 ? names.join("\u0000") : "__ungrouped__",
    name: names.length > 0 ? names.join(" / ") : "未分组",
  }
}

function targetUpstreamGroup(target: HealthTarget, probeSources: HealthProbeSource[]) {
  const source = probeSources.find((item) => item.channel_id === target.upstream_channel_id)
  const targetGroupName = target.upstream_group?.trim()
  if (!source) {
    return targetGroupName && targetGroupName !== "未知"
      ? { key: `name:${targetGroupName}`, name: targetGroupName }
      : null
  }

  const boundKey = source.keys.find((key) => key.id === target.upstream_key_id)
  if (boundKey) {
    const groupKey = upstreamKeyGroupKey(boundKey)
    const boundGroupName = upstreamKeyGroupName(boundKey)
    const metadata = source.groups.find((group) =>
      upstreamAPIKeyGroupKey(group) === groupKey || group.name.trim() === boundGroupName,
    )
    return {
      key: metadata ? upstreamAPIKeyGroupKey(metadata) : groupKey,
      name: metadata?.name.trim() || boundGroupName,
    }
  }

  const groupName = targetGroupName
  if (!groupName) return null
  const metadata = source.groups.find((group) => group.name.trim() === groupName)
  if (metadata) {
    return {
      key: upstreamAPIKeyGroupKey(metadata),
      name: metadata.name.trim(),
    }
  }
  const groupKey = source.keys.find((key) =>
    key.group_name?.trim() === groupName || key.group?.trim() === groupName,
  )
  return groupKey ? {
    key: upstreamKeyGroupKey(groupKey),
    name: upstreamKeyGroupName(groupKey),
  } : groupName !== "未知"
    ? { key: `name:${groupName}`, name: groupName }
    : null
}

function thresholdSettingsSignature(defaults: HealthSettings["defaults"], targets: HealthTarget[]) {
  return JSON.stringify({
    defaults: defaults.thresholds,
    targets: targets
      .filter((target) => !target.retired_at)
      .map((target) => ({ id: target.id, thresholds: target.threshold_overrides ?? null })),
  })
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
  const [plans, setPlans] = useState<HealthProbePlan[]>([])
  const [probeSources, setProbeSources] = useState<HealthProbeSource[]>([])
  const [probeSourcesLoading, setProbeSourcesLoading] = useState(false)
  const [defaults, setDefaults] = useState<HealthSettings["defaults"] | null>(null)
  const [saving, setSaving] = useState(false)
  const [previewing, setPreviewing] = useState(false)
  const [preview, setPreview] = useState<HealthThresholdPreview | null>(null)
  const [activeTab, setActiveTab] = useState("channels")
  const [expandedTargetID, setExpandedTargetID] = useState<number | null>(null)
  const [selectedTargetIDs, setSelectedTargetIDs] = useState<Set<number>>(new Set())
  const [editingPlanID, setEditingPlanID] = useState<number | "new" | null>(null)
  const [planDraft, setPlanDraft] = useState<HealthProbePlanDraft | null>(null)
  const [selectedProbeGroup, setSelectedProbeGroup] = useState("")
  const [savingPlan, setSavingPlan] = useState(false)
  const [dedicatedPlanDraft, setDedicatedPlanDraft] = useState<DedicatedProbePlanDraft | null>(null)
  const [creatingDedicatedPlan, setCreatingDedicatedPlan] = useState(false)
  const [search, setSearch] = useState("")
  const [initialThresholds, setInitialThresholds] = useState("")
  const { confirm, dialog } = useConfirm()

  useEffect(() => {
    if (!settings || !open) return
    const targets = settings.targets.map((target) => ({
      ...target,
      strategy_healthy_states: target.strategy_healthy_states ?? [],
      probe_plan_id: target.probe_plan_id ?? null,
      threshold_overrides: target.threshold_overrides ? cloneThresholds(target.threshold_overrides) : null,
      effective_thresholds: cloneThresholds(target.effective_thresholds),
    }))
    const nextDefaults = { ...settings.defaults, thresholds: cloneThresholds(settings.defaults.thresholds) }
    setDraft(targets)
    setPlans(settings.probe_plans ?? [])
    setProbeSourcesLoading(true)
    apiFetch<HealthProbeSource[]>("/health/probe-sources")
      .then(setProbeSources)
      .catch((error) => toast.error(error instanceof Error ? error.message : "加载上游 Key 失败"))
      .finally(() => setProbeSourcesLoading(false))
    setDefaults(nextDefaults)
    setPreview(null)
    setActiveTab("channels")
    setExpandedTargetID(null)
    setSelectedTargetIDs(new Set())
    setEditingPlanID(null)
    setPlanDraft(null)
    setSelectedProbeGroup("")
    setDedicatedPlanDraft(null)
    setCreatingDedicatedPlan(false)
    setSearch("")
    setInitialThresholds(thresholdSettingsSignature(nextDefaults, targets))
  }, [settings, open])

  const currentTargets = useMemo(
    () => draft.filter((target) => !target.retired_at),
    [draft],
  )

  const filteredTargets = useMemo(() => {
    const query = search.trim().toLowerCase()
    return currentTargets.filter((target) => {
      const plan = plans.find((item) => item.id === target.probe_plan_id)
      return !query ||
        target.name.toLowerCase().includes(query) ||
        target.upstream_channel_name?.toLowerCase().includes(query) ||
        target.upstream_key_name?.toLowerCase().includes(query) ||
        target.downstream_groups.some((group) => group.toLowerCase().includes(query)) ||
        plan?.name.toLowerCase().includes(query)
    })
  }, [currentTargets, plans, search])

  const sourceOptions = useMemo(() => {
    const options = new Map<string, ProbeSourceOption>()
    for (const source of probeSources) {
      for (const key of source.keys) {
        if (key.status && key.status !== "active") continue
        const value = `${source.channel_id}:${key.id}`
        options.set(value, {
          value,
          upstreamChannelID: source.channel_id,
          upstreamChannelName: source.channel_name,
          upstreamKeyID: key.id,
          upstreamKeyName: key.name || `Key #${key.id}`,
          upstreamGroupKey: upstreamKeyGroupKey(key),
          upstreamGroupName: upstreamKeyGroupName(key),
          upstreamGroupDescription: key.group_description,
          upstreamGroupRatio: key.group_ratio,
          status: key.status,
        })
      }
    }
    for (const target of currentTargets) {
      if (!target.upstream_channel_id || !target.upstream_key_id) continue
      const value = `${target.upstream_channel_id}:${target.upstream_key_id}`
      if (options.has(value)) continue
      options.set(value, {
        value,
        upstreamChannelID: target.upstream_channel_id,
        upstreamChannelName: target.upstream_channel_name || `上游 #${target.upstream_channel_id}`,
        upstreamKeyID: target.upstream_key_id,
        upstreamKeyName: target.upstream_key_name || `Key #${target.upstream_key_id}`,
        upstreamGroupKey: target.upstream_group?.trim() ? `name:${target.upstream_group.trim()}` : "default",
        upstreamGroupName: target.upstream_group?.trim() || "默认上游分组",
      })
    }
    return Array.from(options.values())
  }, [currentTargets, probeSources])

  const sourceChannels = useMemo(() => {
    const channels = new Map<number, string>()
    for (const source of probeSources) {
      channels.set(source.channel_id, source.channel_name)
    }
    for (const source of sourceOptions) {
      channels.set(source.upstreamChannelID, source.upstreamChannelName)
    }
    return Array.from(channels, ([id, name]) => ({ id, name }))
      .sort((left, right) => left.name.localeCompare(right.name, "zh-CN"))
  }, [probeSources, sourceOptions])

  const upstreamGroupOptions = useMemo(() => {
    const groups = new Map<string, {
      key: string
      name: string
      description?: string
      ratio?: number
      keyCount: number
    }>()
    const channelGroups = probeSources.find(
      (source) => source.channel_id === planDraft?.upstream_channel_id,
    )?.groups ?? []
    for (const group of channelGroups) {
      const key = upstreamAPIKeyGroupKey(group)
      groups.set(key, {
        key,
        name: group.name,
        description: group.description,
        ratio: group.ratio,
        keyCount: 0,
      })
    }
    for (const source of sourceOptions) {
      if (source.upstreamChannelID !== planDraft?.upstream_channel_id) continue
      const existing = groups.get(source.upstreamGroupKey)
      if (existing) {
        existing.keyCount++
        continue
      }
      groups.set(source.upstreamGroupKey, {
        key: source.upstreamGroupKey,
        name: source.upstreamGroupName,
        description: source.upstreamGroupDescription,
        ratio: source.upstreamGroupRatio,
        keyCount: 1,
      })
    }
    return Array.from(groups.values())
      .sort((left, right) => left.name.localeCompare(right.name, "zh-CN"))
  }, [planDraft?.upstream_channel_id, probeSources, sourceOptions])

  const selectedGroupKeys = useMemo(
    () => sourceOptions
      .filter((source) =>
        source.upstreamChannelID === planDraft?.upstream_channel_id &&
        source.upstreamGroupKey === selectedProbeGroup,
      )
      .sort((left, right) => left.upstreamKeyName.localeCompare(right.upstreamKeyName, "zh-CN")),
    [planDraft?.upstream_channel_id, selectedProbeGroup, sourceOptions],
  )

  const selectedProbeSource = useMemo(
    () => sourceOptions.find((source) =>
      source.upstreamChannelID === planDraft?.upstream_channel_id &&
      source.upstreamKeyID === planDraft?.upstream_key_id,
    ) ?? null,
    [planDraft?.upstream_channel_id, planDraft?.upstream_key_id, sourceOptions],
  )

  const groupedFilteredTargets = useMemo(() => {
    const groups = new Map<string, DownstreamTargetGroup>()
    for (const target of filteredTargets) {
      const group = downstreamTargetGroup(target)
      const existing = groups.get(group.key)
      if (existing) {
        existing.targets.push(target)
      } else {
        groups.set(group.key, { ...group, targets: [target] })
      }
    }
    return Array.from(groups.values()).sort((left, right) => {
      if (left.key === "__ungrouped__") return 1
      if (right.key === "__ungrouped__") return -1
      return left.name.localeCompare(right.name, "zh-CN")
    })
  }, [filteredTargets])

  const planSourceOptions = useMemo(() => {
    const options = new Map<number, ProbeSourceOption>()
    for (const plan of plans) {
      const source = sourceOptions.find((item) =>
        item.upstreamChannelID === plan.upstream_channel_id &&
        item.upstreamKeyID === plan.upstream_key_id,
      )
      if (source) options.set(plan.id, source)
    }
    return options
  }, [plans, sourceOptions])

  const groupedProbePlans = useMemo(() => {
    const groups = new Map<string, {
      key: string
      upstreamChannelName: string
      upstreamGroupName: string
      plans: HealthProbePlan[]
    }>()
    for (const plan of plans) {
      const source = planSourceOptions.get(plan.id)
      const upstreamChannelName = source?.upstreamChannelName ||
        plan.upstream_channel_name ||
        `上游 #${plan.upstream_channel_id}`
      const upstreamGroupName = source?.upstreamGroupName || "分组未知"
      const key = `${plan.upstream_channel_id}:${source?.upstreamGroupKey || "unknown"}`
      const existing = groups.get(key)
      if (existing) {
        existing.plans.push(plan)
      } else {
        groups.set(key, { key, upstreamChannelName, upstreamGroupName, plans: [plan] })
      }
    }
    return Array.from(groups.values()).sort((left, right) => {
      const channelOrder = left.upstreamChannelName.localeCompare(right.upstreamChannelName, "zh-CN")
      return channelOrder || left.upstreamGroupName.localeCompare(right.upstreamGroupName, "zh-CN")
    })
  }, [planSourceOptions, plans])

  useEffect(() => {
    if (!planDraft?.upstream_channel_id || !planDraft.upstream_key_id || selectedProbeGroup) return
    const source = sourceOptions.find((item) =>
      item.upstreamChannelID === planDraft.upstream_channel_id &&
      item.upstreamKeyID === planDraft.upstream_key_id,
    )
    if (source) setSelectedProbeGroup(source.upstreamGroupKey)
  }, [planDraft?.upstream_channel_id, planDraft?.upstream_key_id, selectedProbeGroup, sourceOptions])

  const expandedTarget = draft.find((target) => target.id === expandedTargetID) ?? null
  const allFilteredSelected = filteredTargets.length > 0 &&
    filteredTargets.every((target) => selectedTargetIDs.has(target.id))
  const someFilteredSelected = filteredTargets.some((target) => selectedTargetIDs.has(target.id))
  const thresholdsChanged = defaults
    ? thresholdSettingsSignature(defaults, draft) !== initialThresholds
    : false

  function update(id: number, patch: Partial<HealthTarget>) {
    setDraft((items) => items.map((item) => item.id === id ? { ...item, ...patch } : item))
  }

  function updateDefault(key: keyof HealthSettings["defaults"], value: number) {
    setDefaults((current) => current ? { ...current, [key]: value } : current)
  }

  function updateDefaultThresholds(value: HealthThresholdPolicy) {
    setPreview(null)
    setDefaults((current) => current ? { ...current, thresholds: value } : current)
  }

  function setOverride(id: number, enabled: boolean) {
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

  function toggleFilteredSelection(checked: boolean) {
    setSelectedTargetIDs((current) => {
      const next = new Set(current)
      for (const target of filteredTargets) {
        if (checked) next.add(target.id)
        else next.delete(target.id)
      }
      return next
    })
  }

  function assignTargets(ids: Set<number>, value: string) {
    const probePlanID = value === "none" ? null : Number(value)
    setDraft((items) => items.map((target) => ids.has(target.id)
      ? { ...target, probe_plan_id: probePlanID, auto_backfill_enabled: false }
      : target))
  }

  function startCreateDedicatedPlan(target: HealthTarget) {
    if (!target.upstream_channel_id) {
      toast.error("该渠道尚未绑定上游渠道")
      return
    }
    const group = targetUpstreamGroup(target, probeSources)
    if (!group) {
      toast.error("无法从当前绑定中识别上游分组，请刷新上游 Key 后重试")
      return
    }
    const currentPlan = plans.find((plan) => plan.id === target.probe_plan_id)
    const matchingPlan = plans.find((plan) => {
      const source = planSourceOptions.get(plan.id)
      return plan.upstream_channel_id === target.upstream_channel_id &&
        source?.upstreamGroupKey === group.key
    })
    const sameChannelPlan = plans.find(
      (plan) => plan.upstream_channel_id === target.upstream_channel_id,
    )
    const suggestedPlan = currentPlan || matchingPlan || sameChannelPlan
    const upstreamChannelName = probeSources.find(
      (source) => source.channel_id === target.upstream_channel_id,
    )?.channel_name || target.upstream_channel_name || `上游 #${target.upstream_channel_id}`
    setDedicatedPlanDraft({
      targetID: target.id,
      name: `${upstreamChannelName} · ${group.name}`,
      upstreamChannelID: target.upstream_channel_id,
      upstreamChannelName,
      upstreamGroupKey: group.key,
      upstreamGroupName: group.name,
      model: target.backfill_model.trim() || suggestedPlan?.model || "",
      apiFormat: target.backfill_api_format || suggestedPlan?.api_format || "openai_chat",
    })
  }

  async function createDedicatedPlan() {
    if (!dedicatedPlanDraft) return
    setCreatingDedicatedPlan(true)
    try {
      const result = await apiFetch<HealthDedicatedProbePlanResult>("/health/probe-plans/dedicated", {
        method: "POST",
        body: JSON.stringify({
          name: dedicatedPlanDraft.name,
          channel_id: dedicatedPlanDraft.upstreamChannelID,
          group_key: dedicatedPlanDraft.upstreamGroupKey,
          model: dedicatedPlanDraft.model,
          api_format: dedicatedPlanDraft.apiFormat,
        }),
      })
      setProbeSources((items) => items.map((source) =>
        source.channel_id === dedicatedPlanDraft.upstreamChannelID
          ? { ...source, keys: [...source.keys, result.key] }
          : source,
      ))
      setPlans((items) => [...items, result.plan]
        .sort((left, right) => left.name.localeCompare(right.name, "zh-CN")))
      assignTargets(new Set([dedicatedPlanDraft.targetID]), String(result.plan.id))
      setDedicatedPlanDraft(null)
      toast.success(`已创建专用探测 Key“${result.key.name}”并选中计划；点击“保存配置”保存渠道分配`)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "创建专用探测 Key 失败")
    } finally {
      setCreatingDedicatedPlan(false)
    }
  }

  function settingsPayload() {
    if (!defaults) return null
    return {
      defaults,
      channels: draft.filter((target) => !target.retired_at).map((target) => ({
        id: target.id,
        enabled: target.enabled,
        probe_plan_id: target.probe_plan_id ?? null,
        auto_backfill_enabled: false,
        backfill_model: "",
        backfill_api_format: "",
        backfill_probe_group: "",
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
      if (thresholdsChanged) {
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

  function startCreatePlan() {
    setEditingPlanID("new")
    setPlanDraft({
      name: "",
      enabled: true,
      probe_only: true,
      upstream_channel_id: 0,
      upstream_key_id: 0,
      model: "",
      api_format: "openai_chat",
    })
    setSelectedProbeGroup("")
  }

  function startEditPlan(plan: HealthProbePlan) {
    const source = sourceOptions.find((item) =>
      item.upstreamChannelID === plan.upstream_channel_id &&
      item.upstreamKeyID === plan.upstream_key_id,
    )
    setEditingPlanID(plan.id)
    setPlanDraft({
      name: plan.name,
      enabled: plan.enabled,
      probe_only: plan.probe_only,
      upstream_channel_id: plan.upstream_channel_id,
      upstream_key_id: plan.upstream_key_id,
      model: plan.model,
      api_format: plan.api_format,
    })
    setSelectedProbeGroup(source?.upstreamGroupKey ?? "")
  }

  async function generateProbeKey() {
    if (!planDraft?.upstream_channel_id) {
      toast.error("请先选择上游渠道")
      return
    }
    if (!selectedProbeGroup) {
      toast.error("请先选择上游分组")
      return
    }
    setSavingPlan(true)
    try {
      const name = planDraft.name.trim()
        ? `health-probe-${planDraft.name.trim()}`
        : undefined
      const key = await apiFetch<ChannelAPIKey>("/health/probe-keys", {
        method: "POST",
        body: JSON.stringify({
          channel_id: planDraft.upstream_channel_id,
          group_key: selectedProbeGroup,
          name,
        }),
      })
      setProbeSources((items) => items.map((source) => source.channel_id === planDraft.upstream_channel_id
        ? { ...source, keys: [...source.keys, key] }
        : source))
      setPlanDraft((current) => current ? {
        ...current,
        upstream_key_id: key.id,
        probe_only: true,
      } : current)
      setSelectedProbeGroup(upstreamKeyGroupKey(key))
      toast.success(`已在“${upstreamKeyGroupName(key)}”生成专用探测 Key：${key.name}`)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "生成探测 Key 失败")
    } finally {
      setSavingPlan(false)
    }
  }

  async function savePlan() {
    if (!planDraft) return
    setSavingPlan(true)
    try {
      const created = editingPlanID === "new"
      const result = await apiFetch<HealthProbePlan>(
        created ? "/health/probe-plans" : `/health/probe-plans/${editingPlanID}`,
        {
          method: created ? "POST" : "PUT",
          body: JSON.stringify(planDraft),
        },
      )
      setPlans((items) => {
        const next = created
          ? [...items, result]
          : items.map((item) => item.id === result.id ? result : item)
        return next.sort((left, right) => left.name.localeCompare(right.name, "zh-CN"))
      })
      if (created && selectedTargetIDs.size > 0) {
        assignTargets(selectedTargetIDs, String(result.id))
      }
      setEditingPlanID(null)
      setPlanDraft(null)
      toast.success(created
        ? selectedTargetIDs.size > 0 ? `探测计划已创建，并分配给 ${selectedTargetIDs.size} 个已选渠道` : "探测计划已创建"
        : "探测计划已更新")
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "保存探测计划失败")
    } finally {
      setSavingPlan(false)
    }
  }

  async function deletePlan(plan: HealthProbePlan) {
    const memberCount = draft.filter((target) => target.probe_plan_id === plan.id).length
    const accepted = await confirm({
      title: "删除探测计划",
      description: memberCount > 0
        ? `“${plan.name}”当前分配给 ${memberCount} 个渠道。删除后这些渠道将不再主动探测。`
        : `确认删除“${plan.name}”？`,
      confirmLabel: "删除",
      variant: "destructive",
    })
    if (!accepted) return
    try {
      await apiFetch(`/health/probe-plans/${plan.id}`, { method: "DELETE" })
      setPlans((items) => items.filter((item) => item.id !== plan.id))
      setDraft((items) => items.map((target) => target.probe_plan_id === plan.id
        ? { ...target, probe_plan_id: null, auto_backfill_enabled: false }
        : target))
      if (editingPlanID === plan.id) {
        setEditingPlanID(null)
        setPlanDraft(null)
      }
      toast.success("探测计划已删除")
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "删除探测计划失败")
    }
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-6xl">
        <SheetHeader>
          <SheetTitle>健康监控配置</SheetTitle>
          <SheetDescription>渠道决定是否监控以及使用哪个探测计划；未分配计划的渠道不会产生主动探测请求。</SheetDescription>
        </SheetHeader>
        <div className="mt-5">
          {loading && !settings ? (
            <div className="flex min-h-64 flex-col items-center justify-center gap-3 text-sm text-muted-foreground" aria-live="polite">
              <Loader2 className="size-5 animate-spin text-primary" />
              <span>正在同步渠道配置</span>
            </div>
          ) : (
            <Tabs value={activeTab} onValueChange={setActiveTab}>
              <TabsList className="grid h-auto w-full grid-cols-3">
                <TabsTrigger value="channels">渠道</TabsTrigger>
                <TabsTrigger value="plans">探测计划</TabsTrigger>
                <TabsTrigger value="advanced">高级策略</TabsTrigger>
              </TabsList>

              <TabsContent value="channels" className="mt-5 space-y-4">
                <div className="flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between">
                  <div>
                    <h3 className="text-sm font-medium">渠道监控</h3>
                    <p className="mt-1 text-xs text-muted-foreground">
                      {currentTargets.filter((target) => target.enabled).length} 个监控中，{currentTargets.filter((target) => target.probe_plan_id).length} 个已分配主动探测
                    </p>
                  </div>
                  <div className="flex flex-col gap-2 sm:flex-row">
                    <Input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="搜索渠道、上游或计划" className="h-9 sm:w-56" />
                    <Select
                      value=""
                      disabled={selectedTargetIDs.size === 0}
                      onValueChange={(value) => assignTargets(selectedTargetIDs, value)}
                    >
                      <SelectTrigger className="h-9 sm:w-56">
                        <SelectValue placeholder={selectedTargetIDs.size > 0 ? `为 ${selectedTargetIDs.size} 个渠道分配` : "先选择渠道"} />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value="none">不主动探测</SelectItem>
                        {groupedProbePlans.map((group, index) => (
                          <SelectGroup key={group.key}>
                            {index > 0 ? <SelectSeparator /> : null}
                            <SelectLabel>上游渠道：{group.upstreamChannelName} · 上游分组：{group.upstreamGroupName}</SelectLabel>
                            {group.plans.map((plan) => (
                              <SelectItem key={plan.id} value={String(plan.id)}>
                                {plan.name}{plan.enabled ? "" : "（已停用）"}
                              </SelectItem>
                            ))}
                          </SelectGroup>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                </div>

                <div className="overflow-x-auto border-y border-border">
                  <Table className="min-w-[860px] text-xs">
                    <TableHeader>
                      <TableRow>
                        <TableHead className="w-10">
                          <Checkbox
                            checked={allFilteredSelected ? true : someFilteredSelected ? "indeterminate" : false}
                            onCheckedChange={(checked) => toggleFilteredSelection(checked === true)}
                            aria-label="选择当前渠道"
                          />
                        </TableHead>
                        <TableHead>下游渠道</TableHead>
                        <TableHead>上游绑定</TableHead>
                        <TableHead className="w-64">主动健康探测</TableHead>
                        <TableHead className="w-28">监控</TableHead>
                        <TableHead className="w-20 text-right">策略</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {groupedFilteredTargets.length > 0 ? groupedFilteredTargets.flatMap((group) => [
                        <TableRow key={`downstream-group:${group.key}`} className="border-y border-border bg-muted/50 hover:bg-muted/50">
                          <TableCell colSpan={6} className="px-3 py-2">
                            <div className="flex items-center gap-2">
                              <Layers3 className="size-4 text-primary" />
                              <Badge variant="outline" className="border-primary/30 bg-primary/10 text-primary">下游分组</Badge>
                              <span className="font-medium">{group.name}</span>
                              <span className="text-muted-foreground">{group.targets.length} 个渠道</span>
                            </div>
                          </TableCell>
                        </TableRow>,
                        ...group.targets.map((target) => {
                          const plan = plans.find((item) => item.id === target.probe_plan_id)
                          return (
                            <TableRow key={`target:${target.id}`}>
                            <TableCell>
                              <Checkbox
                                checked={selectedTargetIDs.has(target.id)}
                                onCheckedChange={(checked) => setSelectedTargetIDs((current) => {
                                  const next = new Set(current)
                                  if (checked === true) next.add(target.id)
                                  else next.delete(target.id)
                                  return next
                                })}
                                aria-label={`选择 ${target.name}`}
                              />
                            </TableCell>
                            <TableCell>
                              <p className="max-w-56 truncate font-medium">{target.name}</p>
                              <p className="mt-1 max-w-56 truncate text-[10px] text-muted-foreground">
                                下游渠道 #{target.downstream_channel_id}
                              </p>
                            </TableCell>
                            <TableCell>
                              <p className="max-w-56 truncate"><span className="text-muted-foreground">上游渠道：</span>{target.upstream_channel_name || "未绑定"}</p>
                              <p className="mt-1 max-w-56 truncate text-[10px]"><span className="text-muted-foreground">上游分组：</span>{target.upstream_group || "未知"}</p>
                              <p className="mt-1 max-w-56 truncate text-[10px]"><span className="text-muted-foreground">API Key：</span>{target.upstream_key_name || "无"}</p>
                            </TableCell>
                            <TableCell>
                              <Select
                                value={target.probe_plan_id ? String(target.probe_plan_id) : "none"}
                                onValueChange={(value) => {
                                  if (value === createDedicatedProbePlanValue) {
                                    startCreateDedicatedPlan(target)
                                    return
                                  }
                                  assignTargets(new Set([target.id]), value)
                                }}
                              >
                                <SelectTrigger className="h-8">
                                  <SelectValue />
                                </SelectTrigger>
                                <SelectContent>
                                  <SelectItem value="none">不主动探测</SelectItem>
                                  {groupedProbePlans.map((group, index) => (
                                    <SelectGroup key={group.key}>
                                      {index > 0 ? <SelectSeparator /> : null}
                                      <SelectLabel>上游渠道：{group.upstreamChannelName} · 上游分组：{group.upstreamGroupName}</SelectLabel>
                                      {group.plans.map((item) => (
                                        <SelectItem key={item.id} value={String(item.id)}>
                                          {item.name}{item.enabled ? "" : "（已停用）"}
                                        </SelectItem>
                                      ))}
                                    </SelectGroup>
                                  ))}
                                  <SelectSeparator />
                                  <SelectItem value={createDedicatedProbePlanValue}>
                                    <span className="flex items-center gap-2">
                                      <KeyRound className="size-4 text-warning" />
                                      创建当前分组专用 Key
                                    </span>
                                  </SelectItem>
                                </SelectContent>
                              </Select>
                              {plan ? (
                                <p className="mt-1 truncate text-[10px] text-muted-foreground">
                                  {plan.model} · {draft.filter((item) => item.probe_plan_id === plan.id).length} 个渠道共享
                                </p>
                              ) : null}
                            </TableCell>
                            <TableCell>
                              <div className="flex items-center gap-2">
                                <Switch checked={target.enabled} onCheckedChange={(enabled) => update(target.id, { enabled })} aria-label={`${target.name} 监控开关`} />
                                <span>{target.enabled ? "开启" : "关闭"}</span>
                              </div>
                            </TableCell>
                            <TableCell className="text-right">
                              <Button
                                variant="ghost"
                                size="sm"
                                className="h-8 px-2"
                                onClick={() => setExpandedTargetID(expandedTargetID === target.id ? null : target.id)}
                              >
                                {target.strategy_healthy_states.length > 0
                                  ? `豁免 ${target.strategy_healthy_states.length}`
                                  : targetHasOverride(target) ? "已覆写" : "默认"}
                              </Button>
                            </TableCell>
                          </TableRow>
                          )
                        }),
                      ]) : (
                        <TableRow><TableCell colSpan={6} className="h-32 text-center text-muted-foreground">没有符合条件的渠道</TableCell></TableRow>
                      )}
                    </TableBody>
                  </Table>
                </div>

                {expandedTarget ? (
                  <section className="border-y border-border py-4">
                    <div>
                      <h4 className="text-sm font-medium">{expandedTarget.name} 的渠道策略</h4>
                      <p className="mt-1 text-xs text-muted-foreground">健康豁免只影响策略决策，监控状态、历史和告警保持原样。</p>
                    </div>
                    <div className="mt-4 border-y border-border py-4">
                      <p className="text-xs font-medium">策略健康豁免</p>
                      <p className="mt-1 text-xs text-muted-foreground">选中的真实健康状态会在该渠道参与策略决策时按健康处理。</p>
                      <div className="mt-3 flex flex-wrap gap-x-4 gap-y-2">
                        {strategyHealthyStateOptions.map((option) => (
                          <Label key={option.state} className="flex cursor-pointer items-center gap-2 text-xs font-normal">
                            <Checkbox
                              checked={expandedTarget.strategy_healthy_states.includes(option.state)}
                              onCheckedChange={(checked) => {
                                const states = new Set(expandedTarget.strategy_healthy_states)
                                if (checked === true) states.add(option.state)
                                else states.delete(option.state)
                                update(expandedTarget.id, {
                                  strategy_healthy_states: strategyHealthyStateOptions
                                    .filter((item) => states.has(item.state))
                                    .map((item) => item.state),
                                })
                              }}
                            />
                            {option.label}
                          </Label>
                        ))}
                      </div>
                    </div>
                    <div className="mt-4 flex items-start justify-between gap-3">
                      <div>
                        <p className="text-xs font-medium">健康判定覆写</p>
                        <p className="mt-1 text-xs text-muted-foreground">仅在该渠道确实需要不同的判定节奏时启用。</p>
                      </div>
                      <div className="flex items-center gap-2 text-xs">
                        <Switch checked={targetHasOverride(expandedTarget)} onCheckedChange={(enabled) => setOverride(expandedTarget.id, enabled)} />
                        <span>覆写全局</span>
                      </div>
                    </div>
                    {targetHasOverride(expandedTarget) ? (
                      <div className="mt-4 space-y-4">
                        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
                          <NumberField label="无请求多久后开始探测（秒）" value={expandedTarget.backfill_delay_seconds} onChange={(value) => updateOverride(expandedTarget.id, "backfill_delay_seconds", value)} />
                          <NumberField label="采集间隔（秒）" value={expandedTarget.poll_interval_seconds} min="10" step="5" onChange={(value) => updateOverride(expandedTarget.id, "poll_interval_seconds", value)} />
                        </div>
                        <ThresholdEditor value={expandedTarget.threshold_overrides ?? expandedTarget.effective_thresholds} onChange={(value) => updateThresholdOverride(expandedTarget.id, value)} />
                        <Button variant="ghost" size="sm" onClick={() => setOverride(expandedTarget.id, false)}>
                          <RotateCcw className="size-4" />
                          恢复全局策略
                        </Button>
                      </div>
                    ) : (
                      <p className="mt-4 text-xs text-muted-foreground">当前完整跟随高级策略中的全局设置。</p>
                    )}
                  </section>
                ) : null}
              </TabsContent>

              <TabsContent value="plans" className="mt-5 space-y-4">
                <div className="flex items-center justify-between gap-3">
                  <div>
                    <h3 className="text-sm font-medium">探测计划</h3>
                    <p className="mt-1 text-xs text-muted-foreground">一个计划只发起一次实际请求，并把结果写给本轮到期的所有成员渠道。</p>
                  </div>
                  <Button size="sm" onClick={startCreatePlan}>
                    <Plus className="size-4" />
                    新建计划
                  </Button>
                </div>

                <div className="overflow-x-auto border-y border-border">
                  <Table className="min-w-[760px] text-xs">
                    <TableHeader>
                      <TableRow>
                        <TableHead>名称</TableHead>
                        <TableHead>探测来源</TableHead>
                        <TableHead>模型 / API</TableHead>
                        <TableHead className="w-24">成员</TableHead>
                        <TableHead className="w-24">状态</TableHead>
                        <TableHead className="w-24 text-right">操作</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {groupedProbePlans.length > 0 ? groupedProbePlans.flatMap((group) => [
                        <TableRow key={`upstream-group:${group.key}`} className="border-y border-border bg-muted/50 hover:bg-muted/50">
                          <TableCell colSpan={6} className="px-3 py-2">
                            <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
                              <div className="flex items-center gap-2">
                                <KeyRound className="size-4 text-warning" />
                                <Badge variant="outline" className="border-warning/30 bg-warning/10 text-warning">上游分组</Badge>
                                <span className="font-medium">{group.upstreamGroupName}</span>
                              </div>
                              <span className="text-muted-foreground">上游渠道：{group.upstreamChannelName}</span>
                              <span className="text-muted-foreground">{group.plans.length} 个计划</span>
                            </div>
                          </TableCell>
                        </TableRow>,
                        ...group.plans.map((plan) => {
                          const source = planSourceOptions.get(plan.id)
                          const members = draft.filter((target) => target.probe_plan_id === plan.id)
                          const downstreamGroups = Array.from(new Set(
                            members.flatMap((target) => target.downstream_groups.map((name) => name.trim()).filter(Boolean)),
                          )).sort((left, right) => left.localeCompare(right, "zh-CN"))
                          return (
                            <TableRow key={`plan:${plan.id}`}>
                              <TableCell className="font-medium">{plan.name}</TableCell>
                              <TableCell>
                                <p className="max-w-56 truncate"><span className="text-muted-foreground">上游渠道：</span>{source?.upstreamChannelName || plan.upstream_channel_name || `#${plan.upstream_channel_id}`}</p>
                                <p className="mt-1 max-w-56 truncate text-[10px]"><span className="text-muted-foreground">上游分组：</span>{source?.upstreamGroupName || "未知"}</p>
                                <p className="mt-1 max-w-56 truncate text-[10px]"><span className="text-muted-foreground">API Key：</span>{source?.upstreamKeyName || plan.upstream_key_name || `#${plan.upstream_key_id}`}</p>
                                {plan.probe_only ? <Badge variant="outline" className="mt-1 border-warning/30 bg-warning/10 text-warning">专用 Key</Badge> : null}
                              </TableCell>
                              <TableCell>
                                <p className="max-w-56 truncate">{plan.model}</p>
                                <p className="mt-1 text-[10px] text-muted-foreground">{plan.api_format}</p>
                              </TableCell>
                              <TableCell>
                                <p>{members.length} 个渠道</p>
                                <p className="mt-1 max-w-48 truncate text-[10px] text-muted-foreground">
                                  下游分组：{downstreamGroups.length > 0 ? downstreamGroups.join(" / ") : "未分配"}
                                </p>
                              </TableCell>
                              <TableCell>
                                <Badge variant="outline" className={plan.enabled ? "border-success/30 bg-success/10 text-success" : ""}>
                                  {plan.enabled ? "启用" : "停用"}
                                </Badge>
                              </TableCell>
                              <TableCell>
                                <div className="flex justify-end gap-1">
                                  <Button variant="ghost" size="icon" className="size-8" onClick={() => startEditPlan(plan)} aria-label={`编辑 ${plan.name}`}>
                                    <Pencil className="size-4" />
                                  </Button>
                                  <Button variant="ghost" size="icon" className="size-8 text-danger" onClick={() => void deletePlan(plan)} aria-label={`删除 ${plan.name}`}>
                                    <Trash2 className="size-4" />
                                  </Button>
                                </div>
                              </TableCell>
                            </TableRow>
                          )
                        }),
                      ]) : (
                        <TableRow><TableCell colSpan={6} className="h-32 text-center text-muted-foreground">还没有探测计划。未分配计划的渠道只使用实际请求判断健康状态。</TableCell></TableRow>
                      )}
                    </TableBody>
                  </Table>
                </div>

                {planDraft ? (
                  <section className="border-y border-border py-4">
                    <div className="flex items-center justify-between gap-3">
                      <div>
                        <h4 className="text-sm font-medium">{editingPlanID === "new" ? "新建探测计划" : "编辑探测计划"}</h4>
                        <p className="mt-1 text-xs text-muted-foreground">成员渠道独立判断是否到期，同一轮只执行一次物理探测。</p>
                      </div>
                      <div className="flex items-center gap-2 text-xs">
                        <Switch checked={planDraft.enabled} onCheckedChange={(enabled) => setPlanDraft((current) => current ? { ...current, enabled } : current)} />
                        <span>{planDraft.enabled ? "启用" : "停用"}</span>
                      </div>
                    </div>
                    <div className="mt-4 grid gap-3 md:grid-cols-2">
                      <div className="space-y-1">
                        <Label className="text-xs">计划名称</Label>
                        <Input value={planDraft.name} onChange={(event) => setPlanDraft({ ...planDraft, name: event.target.value })} placeholder="例如 OpenAI 主线路探测" />
                      </div>
                      <div className="space-y-1">
                        <Label className="text-xs">上游渠道</Label>
                        <Select
                          value={planDraft.upstream_channel_id ? String(planDraft.upstream_channel_id) : undefined}
                          onValueChange={(value) => {
                            setSelectedProbeGroup("")
                            setPlanDraft({ ...planDraft, upstream_channel_id: Number(value), upstream_key_id: 0 })
                          }}
                        >
                          <SelectTrigger><SelectValue placeholder={probeSourcesLoading ? "正在加载上游渠道" : "选择上游渠道"} /></SelectTrigger>
                          <SelectContent>
                            {sourceChannels.map((source) => (
                              <SelectItem key={source.id} value={String(source.id)}>{source.name}</SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                      </div>
                      <div className="space-y-1">
                        <Label className="text-xs">上游分组</Label>
                        <Select
                          value={selectedProbeGroup || undefined}
                          disabled={!planDraft.upstream_channel_id}
                          onValueChange={(value) => {
                            setSelectedProbeGroup(value)
                            setPlanDraft({ ...planDraft, upstream_key_id: 0 })
                          }}
                        >
                          <SelectTrigger><SelectValue placeholder={planDraft.upstream_channel_id ? "选择上游 Key 分组" : "先选择上游渠道"} /></SelectTrigger>
                          <SelectContent>
                            {upstreamGroupOptions.map((group) => (
                              <SelectItem key={group.key} value={group.key}>
                                {group.name} · {group.keyCount} 个 Key
                                {group.ratio != null && group.ratio > 0 ? ` · 倍率 ${decimal(group.ratio, 3)}` : ""}
                              </SelectItem>
                            ))}
                          </SelectContent>
                        </Select>
                        {upstreamGroupOptions.find((group) => group.key === selectedProbeGroup)?.description ? (
                          <p className="text-[10px] text-muted-foreground">
                            {upstreamGroupOptions.find((group) => group.key === selectedProbeGroup)?.description}
                          </p>
                        ) : null}
                      </div>
                      <div className="space-y-1">
                        <Label className="text-xs">上游 API Key（可选，或直接生成专用 Key）</Label>
                        <div className="flex gap-2">
                          <Select
                            value={planDraft.upstream_key_id ? String(planDraft.upstream_key_id) : undefined}
                            disabled={!planDraft.upstream_channel_id || !selectedProbeGroup}
                            onValueChange={(value) => setPlanDraft({ ...planDraft, upstream_key_id: Number(value) })}
                          >
                            <SelectTrigger className="min-w-0 flex-1"><SelectValue placeholder={selectedProbeGroup ? "选择该分组中的 API Key" : "先选择上游分组"} /></SelectTrigger>
                            <SelectContent>
                              <SelectGroup>
                                <SelectLabel>上游分组：{upstreamGroupOptions.find((group) => group.key === selectedProbeGroup)?.name || "未选择"}</SelectLabel>
                                {selectedGroupKeys.map((source) => (
                                  <SelectItem key={source.value} value={String(source.upstreamKeyID)}>{source.upstreamKeyName}</SelectItem>
                                ))}
                              </SelectGroup>
                            </SelectContent>
                          </Select>
                          <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            onClick={() => void generateProbeKey()}
                            disabled={savingPlan || !planDraft.upstream_channel_id || !selectedProbeGroup}
                            title="在所选上游分组中生成专用探测 Key"
                          >
                            <KeyRound className="size-4" />
                            生成专用 Key
                          </Button>
                        </div>
                        {selectedProbeSource ? (
                          <p className="text-[10px] text-muted-foreground">
                            当前来源：上游渠道“{selectedProbeSource.upstreamChannelName}” / 上游分组“{selectedProbeSource.upstreamGroupName}” / Key“{selectedProbeSource.upstreamKeyName}”
                          </p>
                        ) : null}
                        <div className="flex items-center gap-2 pt-1">
                          <Checkbox
                            id="probe-only"
                            checked={planDraft.probe_only}
                            onCheckedChange={(checked) => setPlanDraft((current) => current ? { ...current, probe_only: checked === true } : current)}
                          />
                          <Label htmlFor="probe-only" className="text-xs font-normal">标记为专用探测 Key，不用于业务毛利归集</Label>
                        </div>
                      </div>
                      <div className="space-y-1">
                        <Label className="text-xs">探测模型</Label>
                        <Input value={planDraft.model} onChange={(event) => setPlanDraft({ ...planDraft, model: event.target.value })} placeholder="例如 gpt-4.1-mini" />
                      </div>
                      <div className="space-y-1">
                        <Label className="text-xs">API 格式</Label>
                        <Select value={planDraft.api_format} onValueChange={(value) => setPlanDraft({ ...planDraft, api_format: value as HealthBackfillAPIFormat })}>
                          <SelectTrigger><SelectValue /></SelectTrigger>
                          <SelectContent>
                            <SelectItem value="openai_chat">OpenAI Chat Completions</SelectItem>
                            <SelectItem value="openai_responses">OpenAI Responses</SelectItem>
                            <SelectItem value="anthropic_messages">Anthropic Messages</SelectItem>
                          </SelectContent>
                        </Select>
                      </div>
                    </div>
                    <div className="mt-4 flex justify-end gap-2">
                      <Button variant="outline" onClick={() => { setEditingPlanID(null); setPlanDraft(null) }}>取消</Button>
                      <Button
                        onClick={() => void savePlan()}
                        disabled={savingPlan || !planDraft.name.trim() || !planDraft.model.trim() || !planDraft.upstream_channel_id || !planDraft.upstream_key_id}
                      >
                        {savingPlan ? <Loader2 className="animate-spin" /> : <CheckCircle2 />}
                        保存计划
                      </Button>
                    </div>
                  </section>
                ) : null}
              </TabsContent>

              <TabsContent value="advanced" className="mt-5 space-y-6">
                {defaults ? (
                  <>
                    <section className="border-b border-border pb-5">
                      <h3 className="text-sm font-medium">采集节奏</h3>
                      <p className="mt-1 text-xs text-muted-foreground">{currentTargets.filter((target) => !targetHasOverride(target)).length} 个渠道跟随这些设置。</p>
                      <div className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
                        <NumberField label="无请求多久后开始探测（秒）" value={defaults.backfill_delay_seconds} onChange={(value) => updateDefault("backfill_delay_seconds", value)} />
                        <NumberField label="健康数据采集间隔（秒）" value={defaults.poll_interval_seconds} min="10" step="5" onChange={(value) => updateDefault("poll_interval_seconds", value)} />
                      </div>
                      <div className="mt-4 grid gap-3 sm:grid-cols-2 lg:grid-cols-5">
                        <NumberField label="健康探测间隔（秒）" value={defaults.backfill_interval_healthy_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_healthy_seconds", value)} />
                        <NumberField label="降级探测间隔（秒）" value={defaults.backfill_interval_degraded_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_degraded_seconds", value)} />
                        <NumberField label="故障探测间隔（秒）" value={defaults.backfill_interval_open_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_open_seconds", value)} />
                        <NumberField label="恢复观察间隔（秒）" value={defaults.backfill_interval_half_open_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_half_open_seconds", value)} />
                        <NumberField label="未知探测间隔（秒）" value={defaults.backfill_interval_unknown_seconds} min="10" max="3600" step="5" onChange={(value) => updateDefault("backfill_interval_unknown_seconds", value)} />
                      </div>
                    </section>
                    <section className="border-b border-border pb-5">
                      <h3 className="text-sm font-medium">执行限制</h3>
                      <div className="mt-4 grid gap-3 sm:grid-cols-3">
                        <NumberField label="同时执行的探测计划（1–10）" value={defaults.probe_concurrency} min="1" max="10" onChange={(value) => updateDefault("probe_concurrency", value)} />
                        <NumberField label="单计划超时（秒，5–120）" value={defaults.probe_timeout_seconds} min="5" max="120" step="5" onChange={(value) => updateDefault("probe_timeout_seconds", value)} />
                        <NumberField label="整轮采集超时（秒，60–900）" value={defaults.collect_timeout_seconds} min="60" max="900" step="30" onChange={(value) => updateDefault("collect_timeout_seconds", value)} />
                      </div>
                    </section>
                    <section>
                      <div className="flex items-center justify-between gap-3">
                        <div>
                          <h3 className="text-sm font-medium">状态判定阈值</h3>
                          <p className="mt-1 text-xs text-muted-foreground">只有修改这一部分时，保存前才需要预演状态影响。</p>
                        </div>
                        {thresholdsChanged ? <Badge variant="outline" className="border-warning/30 bg-warning/10 text-warning">待预演</Badge> : null}
                      </div>
                      <div className="mt-4">
                        <ThresholdEditor value={defaults.thresholds} onChange={updateDefaultThresholds} />
                      </div>
                    </section>
                  </>
                ) : null}
              </TabsContent>
            </Tabs>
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
          {activeTab === "advanced" && thresholdsChanged ? (
            <Button variant="outline" onClick={() => void runPreview()} disabled={loading || saving || previewing || !defaults || draft.length === 0}>
              {previewing ? <Loader2 className="animate-spin" /> : <ShieldAlert />}
              预演阈值影响
            </Button>
          ) : null}
          <Button onClick={() => void save()} disabled={loading || saving || previewing || !defaults || draft.length === 0}>
            {saving ? <Loader2 className="animate-spin" /> : <CheckCircle2 />}
            保存配置
          </Button>
        </SheetFooter>
        <Dialog
          open={dedicatedPlanDraft != null}
          onOpenChange={(nextOpen) => {
            if (!nextOpen && !creatingDedicatedPlan) setDedicatedPlanDraft(null)
          }}
        >
          <DialogContent>
            <DialogHeader>
              <DialogTitle>创建专用探测 Key</DialogTitle>
              <DialogDescription>
                同时创建专用 Key 和主动探测计划，并为当前渠道选中该计划。
              </DialogDescription>
            </DialogHeader>
            {dedicatedPlanDraft ? (
              <form
                className="space-y-4"
                onSubmit={(event) => {
                  event.preventDefault()
                  void createDedicatedPlan()
                }}
              >
                <div className="grid gap-3 rounded-md border border-border bg-muted/30 p-3 text-xs sm:grid-cols-2">
                  <div className="min-w-0">
                    <p className="text-muted-foreground">上游渠道</p>
                    <p className="mt-1 truncate font-medium">{dedicatedPlanDraft.upstreamChannelName}</p>
                  </div>
                  <div className="min-w-0">
                    <p className="text-muted-foreground">上游分组</p>
                    <p className="mt-1 truncate font-medium">{dedicatedPlanDraft.upstreamGroupName}</p>
                  </div>
                </div>
                <div className="space-y-1">
                  <Label htmlFor="dedicated-plan-name" className="text-xs">计划名称</Label>
                  <Input
                    id="dedicated-plan-name"
                    value={dedicatedPlanDraft.name}
                    onChange={(event) => setDedicatedPlanDraft({
                      ...dedicatedPlanDraft,
                      name: event.target.value,
                    })}
                    autoFocus
                  />
                </div>
                <div className="space-y-1">
                  <Label htmlFor="dedicated-plan-model" className="text-xs">探测模型</Label>
                  <Input
                    id="dedicated-plan-model"
                    value={dedicatedPlanDraft.model}
                    onChange={(event) => setDedicatedPlanDraft({
                      ...dedicatedPlanDraft,
                      model: event.target.value,
                    })}
                    placeholder="例如 gpt-4.1-mini"
                  />
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">API 格式</Label>
                  <Select
                    value={dedicatedPlanDraft.apiFormat}
                    onValueChange={(value) => setDedicatedPlanDraft({
                      ...dedicatedPlanDraft,
                      apiFormat: value as HealthBackfillAPIFormat,
                    })}
                  >
                    <SelectTrigger><SelectValue /></SelectTrigger>
                    <SelectContent>
                      <SelectItem value="openai_chat">OpenAI Chat Completions</SelectItem>
                      <SelectItem value="openai_responses">OpenAI Responses</SelectItem>
                      <SelectItem value="anthropic_messages">Anthropic Messages</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
                <DialogFooter>
                  <Button
                    type="button"
                    variant="outline"
                    disabled={creatingDedicatedPlan}
                    onClick={() => setDedicatedPlanDraft(null)}
                  >
                    取消
                  </Button>
                  <Button
                    type="submit"
                    disabled={creatingDedicatedPlan ||
                      !dedicatedPlanDraft.name.trim() ||
                      !dedicatedPlanDraft.model.trim()}
                  >
                    {creatingDedicatedPlan ? <Loader2 className="animate-spin" /> : <KeyRound />}
                    创建并选中
                  </Button>
                </DialogFooter>
              </form>
            ) : null}
          </DialogContent>
        </Dialog>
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
  const [collectingProbeUsage, setCollectingProbeUsage] = useState(false)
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
          onClick={() => void openHealthSettings()}
          disabled={settingsLoading}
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
        <Metric label="实际请求数" value={(summary?.request_count ?? 0).toLocaleString("en-US")} detail={`${window} 统计窗口`} />
        <Metric label="总可用率" value={percent(summary?.availability)} detail="实际成功请求 / 实际有效请求" />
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
              disabled={collectingProbeUsage}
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
