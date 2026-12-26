"use client"

import { useNativeAutomationCheck } from '@/components/auth/native-automation-warning'
import { useAuth } from "@/lib/auth-context"
import { useTranslation } from "react-i18next"
import { rechargeI18n } from "@/lib/i18n"
import { configuredChannelGroups } from "@/lib/downstream-groups"

import { useEffect, useMemo, useRef, useState, type ChangeEvent } from "react"
import { Activity, AlertTriangle, BarChart3, Calculator, Check, Link2, Loader2, Play, RefreshCw, Route, Settings2, ShieldAlert, ShieldCheck, X } from "lucide-react"
import { toast } from "sonner"
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Checkbox } from "@/components/ui/checkbox"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { Textarea } from "@/components/ui/textarea"
import { apiFetch } from "@/lib/api"
import { isNativeAuth } from "@/lib/native-auth"
import { StrategyAdvice } from "./strategy-advice"
import { executeNativeRouting } from "@/lib/native-strategy"
import type { NativeAutomation, DownstreamRemoteChannel, StrategyAction, StrategyExecution, StrategyPlan, StrategyPlanSummary, StrategyPolicy } from "@/lib/api-types"
import { useStrategyExecutions, useStrategyOverview, useStrategyPlans } from "@/lib/queries"
import { automationBlockReasons, dateTime, percent, relativeTime, strategyRatio } from "@/lib/format"
import { cn } from "@/lib/utils"

const statusText: Record<string, string> = {
  ready: "可执行",
  approval_required: "待审批",
  approved: "已批准",
  executing: "执行中",
  applied: "已应用",
  applied_with_blocks: "带阻断完成",
  partially_applied: "部分已执行",
  pending: "待执行",
  no_change: "无需变更",
  observed: "仅观察",
  blocked: "已阻断",
  conflicted: "配置冲突",
  superseded: "已过期",
  rejected: "已拒绝",
  failed: "失败",
  compensated: "已补偿",
  running: "执行中",
  verification_failed: "验证失败",
  cancelled: "已取消",
}

const healthText: Record<string, string> = {
  healthy: "健康",
  degraded: "降级",
  half_open: "恢复观察",
  open: "不可用",
  unknown: "未知",
  manual_off: "已停用",
}

function healthClass(state: string) {
  if (state === "healthy") return "border-success/30 text-success"
  if (state === "degraded" || state === "half_open") return "border-warning/30 text-warning"
  if (state === "open" || state === "manual_off") return "border-danger/30 text-danger"
  return "border-border text-muted-foreground"
}

function statusClass(status: string) {
  if (status === "applied" || status === "ready" || status === "approved") return "border-success/30 bg-success/10 text-success"
  if (["approval_required", "executing", "running", "partially_applied", "applied_with_blocks", "pending"].includes(status)) return "border-warning/30 bg-warning/10 text-warning"
  if (["blocked", "conflicted", "failed", "verification_failed"].includes(status)) return "border-danger/30 bg-danger/10 text-danger"
  return "border-border bg-muted text-muted-foreground"
}

const eventTriggerOptions = [
  { value: "upstream_rate_changed", label: "绑定上游倍率变化", hint: "仅绑定到下游渠道的上游倍率或倍率结构变化", icon: BarChart3 },
  { value: "channel_health_changed", label: "渠道健康状态切换", hint: "健康、降级、故障或恢复观察状态发生切换", icon: Activity },
  { value: "channel_binding_changed", label: "上下游绑定变化", hint: "新增、替换或解除下游渠道的上游绑定", icon: Link2 },
  { value: "margin_data_updated", label: "利润数据更新", hint: "利润结算、补算或对账完成后触发", icon: BarChart3 },
] as const

function planTriggerLabel(trigger: string) {
  if (trigger === "scheduler") return "定时评估"
  if (trigger === "manual" || trigger === "test") return "人工评估"
  if (trigger === "event:multiple") return "多个业务事件"
  if (trigger === "event:upstream_rate") return "绑定上游倍率变化"
  if (trigger === "event:channel_health") return "渠道健康状态切换"
  if (trigger === "event:channel_binding") return "上下游绑定变化"
  if (trigger === "event:margin_data") return "利润数据更新"
  return trigger
}

function StatusBadge({ status }: { status: string }) {
  return <Badge variant="outline" className={statusClass(status)}>{statusText[status] || status}</Badge>
}

function strategyPrice(value: number | null | undefined) {
  if (value == null || !Number.isFinite(value)) return "—"
  return value.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 8 })
}

function groupMarginBand(policy: StrategyPolicy, group?: string) {
  const target = group && Object.prototype.hasOwnProperty.call(policy.group_target_margins ?? {}, group)
    ? policy.group_target_margins[group]
    : policy.target_margin
  const shiftedLow = target - (policy.target_margin - policy.band_low)
  const shiftedHigh = target + (policy.band_high - policy.target_margin)
  return {
    target,
    low: group && Object.prototype.hasOwnProperty.call(policy.group_band_lows ?? {}, group)
      ? policy.group_band_lows[group]
      : shiftedLow,
    high: group && Object.prototype.hasOwnProperty.call(policy.group_band_highs ?? {}, group)
      ? policy.group_band_highs[group]
      : shiftedHigh,
  }
}

const groupProfitControlFields = ["target_deadband", "raise_window_minutes", "lower_window_minutes", "lower_stable_window_minutes", "min_revenue"] as const

function groupMarginOverrideGroups(policy: StrategyPolicy | null | undefined) {
  if (!policy) return []
  return [...new Set([
    ...Object.keys(policy.group_target_margins ?? {}),
    ...Object.keys(policy.group_band_lows ?? {}),
    ...Object.keys(policy.group_band_highs ?? {}),
    ...Object.entries(policy.group_price_controls ?? {}).filter(([, control]) => groupProfitControlFields.some((key) => control[key] != null)).map(([group]) => group),
  ])]
}

function Metric({ label, value, detail, tone }: { label: string; value: string; detail: string; tone?: string }) {
  return (
    <div className="min-w-0 border-t border-border px-4 py-3 first:border-t-0 sm:border-l sm:border-t-0 sm:first:border-l-0">
      <p className="text-xs text-muted-foreground">{label}</p>
      <p className={cn("mt-1 truncate text-xl font-semibold tabular-nums", tone)}>{value}</p>
      <p className="mt-1 truncate text-[11px] text-muted-foreground">{detail}</p>
    </div>
  )
}

function actionLabel(action: StrategyAction) {
  switch (action.action_type) {
    case "set_group_routing": return "调整分组路由"
    case "set_priority": return "调整 Priority"
    case "set_weight": return "调整 Weight"
    case "set_group_ratio": return "调整分组倍率"
    case "notify_only": return "仅告警"
    default: return action.action_type
  }
}

function actionChange(action: StrategyAction) {
  if (action.action_type === "set_group_routing") {
    const before = Array.isArray(action.before.channels) ? action.before.channels as Array<Record<string, unknown>> : []
    const after = Array.isArray(action.after.channels) ? action.after.channels as Array<Record<string, unknown>> : []
    let priorities = 0
    let weights = 0
    after.forEach((value, index) => {
      if (value.priority !== before[index]?.priority) priorities++
      if (value.weight !== before[index]?.weight) weights++
    })
    return `${after.length} 个渠道 · Priority ${priorities} 项 · Weight ${weights} 项`
  }
  if (action.action_type === "set_priority") return `${String(action.before.priority ?? "-")} -> ${String(action.after.priority ?? "-")}`
  if (action.action_type === "set_weight") return `${String(action.before.weight ?? "-")} -> ${String(action.after.weight ?? "-")}`
  if (action.action_type === "set_group_ratio") {
    const precision = Number(action.impact.ratio_precision) || 4
    return `${strategyRatio(Number(action.before.ratio), precision)} -> ${strategyRatio(Number(action.after.ratio), precision)}`
  }
  return action.blocked_reason || "需要人工关注"
}

function routingChangeDetails(action: StrategyAction) {
  if (action.action_type !== "set_group_routing") return []
  const before = Array.isArray(action.before.channels) ? action.before.channels as Array<Record<string, unknown>> : []
  const after = Array.isArray(action.after.channels) ? action.after.channels as Array<Record<string, unknown>> : []
  const beforeByID = new Map(before.map((value) => [Number(value.id), value]))
  return after.map((value) => {
    const previous = beforeByID.get(Number(value.id)) ?? {}
    const changes: string[] = []
    if (value.priority !== undefined) changes.push(`P ${String(previous.priority)} -> ${String(value.priority)}`)
    if (value.weight !== undefined) changes.push(`W ${String(previous.weight)} -> ${String(value.weight)}`)
    return { id: Number(value.id), name: String(value.name || `#${String(value.id)}`), changes: changes.join(" · ") }
  })
}

function canExecuteAction(plan: StrategyPlan, action: StrategyAction) {
  return ["ready", "approved", "approval_required", "partially_applied", "applied_with_blocks", "failed", "compensated"].includes(plan.status)
    && action.action_type !== "notify_only"
    && !action.blocked_reason
    && action.status !== "applied"
}

function routingButtonLabel(plan: StrategyPlan, groupSize: number, partial: boolean) {
  if (partial && plan.status === "executing") return "恢复执行记录"
  return groupSize > 1 ? "执行策略组" : "执行"
}

function canConfirmAction(plan: StrategyPlan, action: StrategyAction) {
  return ["ready", "approved", "approval_required", "partially_applied", "applied_with_blocks", "failed", "compensated"].includes(plan.status)
    && action.action_type !== "notify_only"
    && Boolean(action.blocked_reason)
    && action.manual_override_allowed
    && action.status !== "applied"
}

function PolicySheet({ policy, discoveredGroups, open, onOpenChange, onSaved }: { policy: StrategyPolicy | null; discoveredGroups: string[]; open: boolean; onOpenChange: (open: boolean) => void; onSaved: () => void }) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const [form, setForm] = useState<StrategyPolicy | null>(policy)
  const [saving, setSaving] = useState(false)
  const [availableGroups, setAvailableGroups] = useState<string[]>([])
  const [groupUpstreamPrices, setGroupUpstreamPrices] = useState<Record<string, string>>({})
  const [remoteChannels, setRemoteChannels] = useState<DownstreamRemoteChannel[]>([])
  const [exclusionChannel, setExclusionChannel] = useState<string>("")
  const initializedForOpen = useRef(false)
  useEffect(() => {
    if (!open) {
      initializedForOpen.current = false
      return
    }
    if (!policy || initializedForOpen.current) return
    setForm({
      ...policy,
      price_control_mode: policy.price_control_mode || "band",
      target_deadband: policy.target_deadband ?? 0.01,
      raise_window_minutes: policy.raise_window_minutes || 1440,
      lower_window_minutes: policy.lower_window_minutes || 60,
      lower_stable_window_minutes: policy.lower_stable_window_minutes || 1440,
      lower_confirmations: policy.lower_confirmations || 1,
      consecutive_reset_minutes: policy.consecutive_reset_minutes ?? 1440,
      emergency_margin: policy.emergency_margin ?? 0.08,
      emergency_max_raise_pct: policy.emergency_max_raise_pct ?? policy.max_raise_pct,
      group_target_margins: { ...(policy.group_target_margins ?? {}) },
      group_band_lows: { ...(policy.group_band_lows ?? {}) },
      group_band_highs: { ...(policy.group_band_highs ?? {}) },
      group_price_controls: { ...(policy.group_price_controls ?? {}) },
      model_exclusions: { ...(policy.model_exclusions ?? {}) },
      ignore_channel_models: policy.ignore_channel_models ?? false,
    })
    initializedForOpen.current = true
  }, [policy, open])
  useEffect(() => {
    if (!open) return
    let cancelled = false
    const initial = new Set<string>()
    setAvailableGroups([])
    apiFetch<DownstreamRemoteChannel[]>("/downstream/channels")
      .then((channels) => {
        if (cancelled) return
        setRemoteChannels(channels)
        for (const channel of channels) {
          for (const group of configuredChannelGroups(channel)) initial.add(group)
        }
        setAvailableGroups([...initial].sort((left, right) => left.localeCompare(right, "zh-CN")))
      })
      .catch(() => undefined)
    return () => { cancelled = true }
  }, [discoveredGroups, open, policy])
  // 注意：以下 useMemo 必须位于“if (!form) return null”提前返回之前，
  // 否则 form 从 null 变为非 null 时 hook 数量在两次渲染间不一致，
  // React 会抛出 "Rendered more hooks than during the previous render" 导致整页白屏。
  const modelChannels = useMemo(
    () => remoteChannels
      .filter((channel) => channel.models.split(",").map((value) => value.trim()).filter(Boolean).length > 0)
      .sort((left, right) => left.name.localeCompare(right.name, "zh-CN")),
    [remoteChannels],
  )
  const channelNameByID = useMemo(() => {
    const names = new Map<number, string>()
    for (const channel of remoteChannels) names.set(channel.id, channel.name)
    return names
  }, [remoteChannels])
  const paidGroups = useMemo(() => new Set(remoteChannels.flatMap((channel) =>
    Object.entries(channel.downstream_group_ratios ?? {}).filter(([, ratio]) => Number.isFinite(ratio) && ratio > 0).map(([group]) => group),
  )), [remoteChannels])
  if (!form) return null

  async function save() {
    setSaving(true)
    try {
      await apiFetch("/strategy/policy", { method: "PUT", body: JSON.stringify(form) })
      toast.success("策略配置已保存")
      onOpenChange(false)
      onSaved()
    } catch (error) {
      toast.error((error as Error).message || "保存失败")
    } finally {
      setSaving(false)
    }
  }

  const numberField = (key: keyof StrategyPolicy, multiplier = 1) => (event: ChangeEvent<HTMLInputElement>) => {
    const value = Number(event.target.value) / multiplier
    setForm((current) => current ? { ...current, [key]: value } : current)
  }
  const eventTriggers = form.event_triggers ?? []
  const groupTargets = form.group_target_margins ?? {}
  const groupLows = form.group_band_lows ?? {}
  const groupHighs = form.group_band_highs ?? {}
  const groupPriceControls = form.group_price_controls ?? {}
  // Keep an opt-out available even if a previously enabled group vanishes
  // from the channel inventory or becomes free.
  const decisionGroups = [...new Set([...availableGroups, ...Object.keys(groupPriceControls).filter((group) => groupPriceControls[group]?.decision_v2)])]
  const groupOverrideCount = groupMarginOverrideGroups(form).length
  const toggleEventTrigger = (value: string, enabled: boolean) => {
    const next = enabled
      ? [...new Set([...eventTriggers, value])]
      : eventTriggers.filter((item) => item !== value)
    setForm({ ...form, event_triggers: next })
  }
  const toggleGroupBand = (group: string, enabled: boolean) => {
    const nextTargets = { ...groupTargets }
    const nextLows = { ...groupLows }
    const nextHighs = { ...groupHighs }
    const nextControls = { ...groupPriceControls }
    if (enabled) {
      const band = groupMarginBand(form, group)
      nextTargets[group] = band.target
      nextLows[group] = band.low
      nextHighs[group] = band.high
      nextControls[group] = {
        ...nextControls[group],
        target_deadband: form.target_deadband,
        raise_window_minutes: form.raise_window_minutes,
        lower_window_minutes: form.lower_window_minutes,
        lower_stable_window_minutes: form.lower_stable_window_minutes,
        min_revenue: form.min_revenue,
      }
    } else {
      delete nextTargets[group]
      delete nextLows[group]
      delete nextHighs[group]
      const selection = nextControls[group]
      if (selection?.decision_v2 || selection?.auto_raise_price != null || selection?.auto_lower_price != null) {
        nextControls[group] = { decision_v2: selection.decision_v2, auto_raise_price: selection.auto_raise_price, auto_lower_price: selection.auto_lower_price }
      } else {
        delete nextControls[group]
      }
    }
    setForm({
      ...form,
      group_target_margins: nextTargets,
      group_band_lows: nextLows,
      group_band_highs: nextHighs,
      group_price_controls: nextControls,
    })
  }
  const updateGroupBand = (group: string, field: "group_band_lows" | "group_target_margins" | "group_band_highs", event: ChangeEvent<HTMLInputElement>) => {
    setForm({
      ...form,
      [field]: { ...(form[field] ?? {}), [group]: Number(event.target.value) / 100 },
    })
  }
  const updateGroupControl = (group: string, key: "target_deadband" | "raise_window_minutes" | "lower_window_minutes" | "lower_stable_window_minutes" | "min_revenue" | "auto_raise_price" | "auto_lower_price" | "decision_v2", value: number | boolean) => {
    setForm((current) => current ? {
      ...current,
      group_price_controls: {
        ...(current.group_price_controls ?? {}),
        [group]: { ...(current.group_price_controls?.[group] ?? {}), [key]: value },
      },
    } : current)
  }
  const modelExclusions = form.model_exclusions ?? {}
  const exclusionChannelEntry = modelChannels.find((channel) => String(channel.id) === exclusionChannel) ?? null
  const exclusionChannelModelList = exclusionChannelEntry
    ? [...new Set(exclusionChannelEntry.models.split(",").map((value) => value.trim()).filter(Boolean))].sort((left, right) => left.localeCompare(right, "zh-CN"))
    : []
  const toggleModelExclusion = (channelID: string, model: string) => {
    setForm((current) => {
      if (!current) return current
      const existing = current.model_exclusions ?? {}
      const models = existing[channelID] ?? []
      const next = models.includes(model) ? models.filter((item) => item !== model) : [...models, model]
      const nextMap = { ...existing }
      if (next.length > 0) nextMap[channelID] = next
      else delete nextMap[channelID]
      return { ...current, model_exclusions: nextMap }
    })
  }
  const clearChannelModelExclusions = (channelID: string) => {
    setForm((current) => {
      if (!current) return current
      const nextMap = { ...(current.model_exclusions ?? {}) }
      delete nextMap[channelID]
      return { ...current, model_exclusions: nextMap }
    })
  }

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-2xl">
        <SheetHeader>
          <SheetTitle>策略配置</SheetTitle>
          <SheetDescription>控制利润目标、变更幅度和动作级自动权限。</SheetDescription>
        </SheetHeader>
        <div className="space-y-5 px-4 pb-4">
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5"><Label>模式</Label><Select value={form.mode} onValueChange={(mode) => setForm({ ...form, mode: mode as StrategyPolicy["mode"] })}><SelectTrigger><SelectValue /></SelectTrigger><SelectContent><SelectItem value="observe">仅观察</SelectItem><SelectItem value="recommend">生成建议</SelectItem><SelectItem value="execute">允许自动执行</SelectItem></SelectContent></Select></div>
            <div className="flex items-center justify-between rounded-md border border-border px-3 py-2"><div><Label>启用策略</Label><p className="text-xs text-muted-foreground">关闭后定时和事件评估均不运行</p></div><Switch checked={form.enabled} onCheckedChange={(enabled) => setForm({ ...form, enabled })} /></div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">候选筛选</p>
            <div className="flex items-center justify-between gap-3 rounded-md border border-border px-3 py-2.5">
              <div>
                <p className="text-sm font-medium">忽略渠道模型声明</p>
                <p className="text-xs text-muted-foreground">忽略所有下游渠道的模型声明：模型路由全部按 NewAPI 处理，成本置信度门禁不再因模型数据缺失阻断切换</p>
              </div>
              <Switch checked={Boolean(form.ignore_channel_models)} onCheckedChange={(checked) => setForm({ ...form, ignore_channel_models: checked })} />
            </div>
            <div className="mt-3 flex items-center justify-between gap-3 rounded-md border border-border px-3 py-2.5 opacity-100">
              <div><p className="text-sm font-medium">强制模型覆盖</p><p className="text-xs text-muted-foreground">要求候选渠道覆盖最近 24 小时出现的全部模型</p></div>
              <Switch checked={form.enforce_model_coverage} disabled={Boolean(form.ignore_channel_models)} onCheckedChange={(checked) => setForm({ ...form, enforce_model_coverage: checked })} />
            </div>
            {form.ignore_channel_models ? (
              <p className="mt-2 text-xs text-muted-foreground">已全局忽略渠道模型声明，强制模型覆盖与逐渠道模型排除不再生效。</p>
            ) : (
            <div className="mt-3 space-y-3 rounded-md border border-border p-3">
              <div className="flex items-end justify-between gap-3">
                <div>
                  <p className="text-sm font-medium">渠道模型排除</p>
                  <p className="text-xs text-muted-foreground">策略规划时视为此渠道不提供所选模型：不参与成本置信度门禁、模型覆盖和路由权重计算。</p>
                </div>
                <Badge variant="outline">{Object.keys(modelExclusions).length} 个渠道</Badge>
              </div>
              <Select value={exclusionChannel} onValueChange={setExclusionChannel}>
                <SelectTrigger><SelectValue placeholder="选择要排除模型的渠道" /></SelectTrigger>
                <SelectContent>
                  {modelChannels.map((channel) => (
                    <SelectItem key={channel.id} value={String(channel.id)}>
                      {channel.name}（#{channel.id}）{modelExclusions[String(channel.id)]?.length ? ` · 已排除 ${modelExclusions[String(channel.id)].length} 个` : ""}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              {exclusionChannelEntry ? (
                <div className="space-y-1.5">
                  <p className="text-[11px] text-muted-foreground">点选要排除的模型（高亮表示已排除）：</p>
                  <div className="flex flex-wrap gap-1.5">
                    {exclusionChannelModelList.map((model) => {
                      const excluded = (modelExclusions[exclusionChannel] ?? []).includes(model)
                      return (
                        <button
                          key={model}
                          type="button"
                          onClick={() => toggleModelExclusion(exclusionChannel, model)}
                          className={cn(
                            "rounded-full border px-2.5 py-1 text-xs transition-colors",
                            excluded
                              ? "border-destructive/60 bg-destructive/10 text-destructive"
                              : "border-border text-muted-foreground hover:border-foreground/30 hover:text-foreground",
                          )}
                        >
                          {model}
                        </button>
                      )
                    })}
                    {exclusionChannelModelList.length === 0 ? <p className="text-xs text-muted-foreground">该渠道没有声明模型</p> : null}
                  </div>
                </div>
              ) : null}
              {Object.keys(modelExclusions).length > 0 ? (
                <div className="space-y-2 border-t border-border/70 pt-2">
                  {Object.entries(modelExclusions).sort(([left], [right]) => Number(left) - Number(right)).map(([channelID, models]) => (
                    <div key={channelID} className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <p className="truncate text-xs font-medium" title={channelNameByID.get(Number(channelID)) ?? `#${channelID}`}>
                          {channelNameByID.get(Number(channelID)) ?? `渠道 #${channelID}`}
                        </p>
                        <div className="mt-1 flex flex-wrap gap-1">
                          {models.map((model) => (
                            <button
                              key={model}
                              type="button"
                              onClick={() => toggleModelExclusion(channelID, model)}
                              className="rounded-full bg-muted px-2 py-0.5 text-[11px] text-muted-foreground transition-colors hover:bg-destructive/10 hover:text-destructive"
                              title="点击取消排除"
                            >
                              {model}
                            </button>
                          ))}
                        </div>
                      </div>
                      <Button variant="ghost" size="sm" className="h-7 px-2 text-xs text-muted-foreground" onClick={() => clearChannelModelExclusions(channelID)}>清除</Button>
                    </div>
                  ))}
                </div>
              ) : null}
            </div>
            )}
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">利润区间</p>
            <div className="mb-3 grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label>调价触发方式</Label>
                <Select value={form.price_control_mode} onValueChange={(price_control_mode) => setForm({ ...form, price_control_mode: price_control_mode as StrategyPolicy["price_control_mode"] })}>
                  <SelectTrigger><SelectValue /></SelectTrigger>
                  <SelectContent>
                    <SelectItem value="band">超出上下限时调整</SelectItem>
                    <SelectItem value="target">持续向中心靠拢</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="space-y-1.5">
                <Label>中心死区（百分点）</Label>
                <Input
                  type="number"
                  min="0.1"
                  max="25"
                  step="0.1"
                  disabled={form.price_control_mode !== "target"}
                  value={(form.target_deadband * 100).toString()}
                  onChange={numberField("target_deadband", 100)}
                />
              </div>
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>硬底线 (%)</Label><Input type="number" step="0.1" value={(form.hard_floor * 100).toString()} onChange={numberField("hard_floor", 100)} /></div>
              <div className="space-y-1.5"><Label>目标下限 (%)</Label><Input type="number" step="0.1" value={(form.band_low * 100).toString()} onChange={numberField("band_low", 100)} /></div>
              <div className="space-y-1.5"><Label>中心目标 (%)</Label><Input type="number" step="0.1" value={(form.target_margin * 100).toString()} onChange={numberField("target_margin", 100)} /></div>
              <div className="space-y-1.5"><Label>目标上限 (%)</Label><Input type="number" step="0.1" value={(form.band_high * 100).toString()} onChange={numberField("band_high", 100)} /></div>
            </div>
            <div className="mt-4 border-t border-border pt-4">
              <div className="flex items-end justify-between gap-3">
                <div>
                  <p className="text-sm font-medium">分组中心目标</p>
                  <p className="mt-1 text-xs text-muted-foreground">未单独设置的分组使用全局中心目标。</p>
                </div>
                <Badge variant="outline">{groupOverrideCount} 个覆写</Badge>
              </div>
              <div className="mt-3 max-h-72 overflow-y-auto border-y border-border">
                {availableGroups.length === 0 ? (
                  <p className="px-3 py-5 text-center text-xs text-muted-foreground">暂未发现可配置的下游分组</p>
                ) : availableGroups.map((group) => {
                  const overridden = Object.prototype.hasOwnProperty.call(groupTargets, group)
                    || Object.prototype.hasOwnProperty.call(groupLows, group)
                    || Object.prototype.hasOwnProperty.call(groupHighs, group)
                    || groupProfitControlFields.some((key) => groupPriceControls[group]?.[key] != null)
                  const priceOverride = groupPriceControls[group] ?? {}
                  const band = groupMarginBand(form, group)
                  const upstreamPrice = groupUpstreamPrices[group] ?? "1"
                  const upstreamPriceValue = upstreamPrice.trim() === "" ? Number.NaN : Number(upstreamPrice)
                  const downstreamPrice = Number.isFinite(upstreamPriceValue) && upstreamPriceValue >= 0 && band.target < 1
                    ? upstreamPriceValue / (1 - band.target)
                    : null
                  return (
                    <div key={group} className="border-t border-border px-3 py-3 first:border-t-0">
                      <div className="flex items-center justify-between gap-3">
                        <div className="min-w-0">
                          <p className="truncate text-sm font-medium" title={group}>{group}</p>
                          <p className="text-[11px] text-muted-foreground">有效区间 {percent(band.low)} - {percent(band.high)}</p>
                        </div>
                        <Switch checked={overridden} onCheckedChange={(checked) => toggleGroupBand(group, checked)} aria-label={`${group} 单独利润区间`} />
                      </div>
                      <div className="mt-2 grid grid-cols-3 gap-2">
                        {([
                          ["group_band_lows", "下限", band.low],
                          ["group_target_margins", "中心", band.target],
                          ["group_band_highs", "上限", band.high],
                        ] as const).map(([field, label, value]) => (
                          <div key={field} className="space-y-1">
                            <Label className="text-[11px] text-muted-foreground">{label} (%)</Label>
                            <Input
                              type="number"
                              min="0.1"
                              max="99.9"
                              step="0.1"
                              disabled={!overridden}
                              value={(value * 100).toString()}
                              onChange={(event) => updateGroupBand(group, field, event)}
                              aria-label={`${group} ${label}利润率`}
                              className="h-8 text-right tabular-nums"
                            />
                          </div>
                        ))}
                      </div>
                      <div className="mt-2 grid grid-cols-2 gap-2 border-t border-border/70 pt-2 sm:grid-cols-5">
                        {([
                          ["target_deadband", "死区 (%)", (priceOverride.target_deadband ?? form.target_deadband) * 100, 100],
                          ["raise_window_minutes", "涨价窗口", priceOverride.raise_window_minutes ?? form.raise_window_minutes, 1],
                          ["lower_window_minutes", "降价窗口", priceOverride.lower_window_minutes ?? form.lower_window_minutes, 1],
                          ["lower_stable_window_minutes", "稳定窗口", priceOverride.lower_stable_window_minutes ?? form.lower_stable_window_minutes, 1],
                          ["min_revenue", "最低收入", priceOverride.min_revenue ?? form.min_revenue, 1],
                        ] as const).map(([key, label, value, divisor]) => (
                          <div key={key} className="space-y-1">
                            <Label className="text-[11px] text-muted-foreground">{label}</Label>
                            <Input
                              type="number"
                              min="0"
                              step={key === "target_deadband" ? "0.1" : "1"}
                              disabled={!overridden}
                              value={value.toString()}
                              onChange={(event) => updateGroupControl(group, key, Number(event.target.value) / divisor)}
                              className="h-8 text-right tabular-nums"
                            />
                          </div>
                        ))}
                      </div>
                      <div className="mt-2 grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-3 border-t border-border/70 pt-2">
                        <div className="space-y-1">
                          <Label className="text-[11px] text-muted-foreground">上游价格</Label>
                          <Input
                            type="number"
                            min="0"
                            step="0.000001"
                            value={upstreamPrice}
                            onChange={(event) => setGroupUpstreamPrices((current) => ({ ...current, [group]: event.target.value }))}
                            aria-label={`${group} 上游价格`}
                            className="h-8 tabular-nums"
                          />
                        </div>
                        <div className="space-y-1">
                          <Label className="flex items-center gap-1 text-[11px] text-muted-foreground"><Calculator className="size-3" />预计下游价格 · 目标 {percent(band.target)}</Label>
                          <div className="flex h-8 items-center border border-border bg-muted/40 px-3 text-sm font-semibold tabular-nums text-primary">
                            {strategyPrice(downstreamPrice)}
                          </div>
                        </div>
                      </div>
                      <p className="mt-1.5 font-mono text-[10px] text-muted-foreground">
                        {strategyPrice(upstreamPriceValue)} / (1 - {percent(band.target)}) = {strategyPrice(downstreamPrice)}
                      </p>
                    </div>
                  )
                })}
              </div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">调价节奏</p>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>涨价统计窗口 (分钟)</Label><Input type="number" min="15" max="1440" value={form.raise_window_minutes.toString()} onChange={numberField("raise_window_minutes")} /></div>
              <div className="space-y-1.5"><Label>降价统计窗口 (分钟)</Label><Input type="number" min="15" max="1440" value={form.lower_window_minutes.toString()} onChange={numberField("lower_window_minutes")} /></div>
              <div className="space-y-1.5"><Label>降价稳定窗口 (分钟)</Label><Input type="number" min="15" max="1440" value={form.lower_stable_window_minutes.toString()} onChange={numberField("lower_stable_window_minutes")} /></div>
              <div className="space-y-1.5"><Label>降价连续确认次数</Label><Input type="number" min="1" max="12" value={form.lower_confirmations.toString()} onChange={numberField("lower_confirmations")} /></div>
              <div className="space-y-1.5"><Label>最小倍率变化 (%)</Label><Input type="number" min="0" max="25" step="0.1" value={(form.min_ratio_change_pct * 100).toString()} onChange={numberField("min_ratio_change_pct", 100)} /></div>
              <div className="space-y-1.5"><Label>涨价冷却 (分钟)</Label><Input type="number" min="0" max="10080" value={form.raise_cooldown_minutes.toString()} onChange={numberField("raise_cooldown_minutes")} /></div>
              <div className="space-y-1.5"><Label>降价冷却 (分钟)</Label><Input type="number" min="0" max="10080" value={form.lower_cooldown_minutes.toString()} onChange={numberField("lower_cooldown_minutes")} /></div>
              <div className="space-y-1.5"><Label>涨价后禁止降价 (分钟)</Label><Input type="number" min="0" max="10080" value={form.raise_to_lower_lock_minutes.toString()} onChange={numberField("raise_to_lower_lock_minutes")} /></div>
              <div className="space-y-1.5"><Label>降价后禁止涨价 (分钟)</Label><Input type="number" min="0" max="10080" value={form.lower_to_raise_lock_minutes.toString()} onChange={numberField("lower_to_raise_lock_minutes")} /></div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">数据与累计限制</p>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>涨价最低成本覆盖率 (%)</Label><Input type="number" min="0" max="100" step="1" value={(form.raise_min_coverage * 100).toString()} onChange={numberField("raise_min_coverage", 100)} /></div>
              <div className="space-y-1.5"><Label>降价最低成本覆盖率 (%)</Label><Input type="number" min="0" max="100" step="1" value={(form.lower_min_coverage * 100).toString()} onChange={numberField("lower_min_coverage", 100)} /></div>
              <div className="space-y-1.5"><Label>最低有效收入</Label><Input type="number" min="0" step="0.01" value={form.min_revenue.toString()} onChange={numberField("min_revenue")} /></div>
              <div className="space-y-1.5"><Label>单日累计涨幅上限 (%)</Label><Input type="number" min="0" max="100" step="0.1" value={(form.daily_max_raise_pct * 100).toString()} onChange={numberField("daily_max_raise_pct", 100)} /></div>
              <div className="space-y-1.5"><Label>单日累计降幅上限 (%)</Label><Input type="number" min="0" max="100" step="0.1" value={(form.daily_max_lower_pct * 100).toString()} onChange={numberField("daily_max_lower_pct", 100)} /></div>
              <div className="space-y-1.5"><Label>最大连续涨价次数</Label><Input type="number" min="0" max="100" value={form.max_consecutive_raises.toString()} onChange={numberField("max_consecutive_raises")} /></div>
              <div className="space-y-1.5"><Label>最大连续降价次数</Label><Input type="number" min="0" max="100" value={form.max_consecutive_lowers.toString()} onChange={numberField("max_consecutive_lowers")} /></div>
              <div className="space-y-1.5"><Label>连续次数重置 (分钟)</Label><Input type="number" min="0" max="43200" value={(form.consecutive_reset_minutes ?? 1440).toString()} onChange={numberField("consecutive_reset_minutes")} /><p className="text-xs text-muted-foreground">距上一次同向调价超过该时长后，连续涨价/降价次数重新计数；0 表示永不重置</p></div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <div className="mb-3 flex items-center justify-between gap-3">
              <p className="text-sm font-semibold">紧急止损</p>
              <Switch checked={form.emergency_raise_enabled} onCheckedChange={(emergency_raise_enabled) => setForm({ ...form, emergency_raise_enabled })} />
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>紧急利润率 (%)</Label><Input disabled={!form.emergency_raise_enabled} type="number" min="0" step="0.1" value={(form.emergency_margin * 100).toString()} onChange={numberField("emergency_margin", 100)} /></div>
              <div className="space-y-1.5"><Label>紧急单次最大涨幅 (%)</Label><Input disabled={!form.emergency_raise_enabled} type="number" min="0" max="100" step="0.1" value={(form.emergency_max_raise_pct * 100).toString()} onChange={numberField("emergency_max_raise_pct", 100)} /></div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">路由与调价</p>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>单渠道最大份额 (%)</Label><Input type="number" value={(form.max_primary_share * 100).toString()} onChange={numberField("max_primary_share", 100)} /></div>
              <div className="space-y-1.5"><Label>主渠道数量</Label><Input type="number" value={form.min_primary_channels.toString()} onChange={numberField("min_primary_channels")} /></div>
              <div className="space-y-1.5"><Label>单次最大涨价 (%)</Label><Input type="number" step="0.1" value={(form.max_raise_pct * 100).toString()} onChange={numberField("max_raise_pct", 100)} /></div>
              <div className="space-y-1.5"><Label>单次最大降价 (%)</Label><Input type="number" step="0.1" value={(form.max_lower_pct * 100).toString()} onChange={numberField("max_lower_pct", 100)} /></div>
              <div className="space-y-1.5"><Label>价格控制增益</Label><Input type="number" step="0.05" value={form.price_gain.toString()} onChange={numberField("price_gain")} /></div>
              <div className="space-y-1.5"><Label>倍率小数位数</Label><Select value={String(form.ratio_precision || 4)} onValueChange={(value) => setForm({ ...form, ratio_precision: Number(value) })}><SelectTrigger><SelectValue /></SelectTrigger><SelectContent>{[2, 3, 4, 5, 6].map((value) => <SelectItem key={value} value={String(value)}>{value} 位（步长 0.{String(1).padStart(value - 1, "0")}1）</SelectItem>)}</SelectContent></Select></div>
              <div className="space-y-1.5"><Label>非价格动作冷却 (分钟)</Label><Input type="number" value={form.cooldown_minutes.toString()} onChange={numberField("cooldown_minutes")} /></div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">事件触发</p>
            <div className="space-y-2">
              {eventTriggerOptions.map(({ value, label, hint, icon: Icon }) => (
                <div key={value} className="flex items-center justify-between gap-3 rounded-md border border-border px-3 py-2.5">
                  <div className="flex min-w-0 items-start gap-2">
                    <Icon className="mt-0.5 size-4 shrink-0 text-muted-foreground" />
                    <div className="min-w-0"><p className="text-sm font-medium">{label}</p><p className="text-xs text-muted-foreground">{hint}</p></div>
                  </div>
                  <Switch checked={eventTriggers.includes(value)} onCheckedChange={(checked) => toggleEventTrigger(value, checked)} />
                </div>
              ))}
            </div>
            <div className="mt-3 space-y-1.5">
              <Label>事件合并等待 (秒)</Label>
              <Input type="number" min="0" max="3600" value={String(form.event_debounce_seconds ?? 30)} onChange={numberField("event_debounce_seconds")} />
              <p className="text-xs text-muted-foreground">同一时间窗口内的多个事件只生成一次策略评估。</p>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">自动权限</p>
            <div className="divide-y divide-border rounded-md border border-border">
              {[
                ["auto_weight", "Weight 小幅调整", "低风险"],
                ["auto_priority", "Priority 调整", "中风险"],
                ["auto_health_failover", "健康故障转移", "从降级或不可用主渠道切换到健康渠道"],
              ].map(([key, label, hint]) => <div key={key} className="flex items-center justify-between gap-3 px-3 py-2.5"><div><p className="text-sm font-medium">{label}</p><p className="text-xs text-muted-foreground">{hint}</p></div><Switch checked={Boolean(form[key as keyof StrategyPolicy])} onCheckedChange={(checked) => setForm({ ...form, [key]: checked })} /></div>)}
            </div>
            <div className="mt-3 space-y-3 rounded-md border border-border p-3">
              <p className="text-sm font-medium">{t("V2 dual-route decisions")}</p>
              <p className="text-xs text-warning">只查看建议请使用「V2 建议」页签。勾选并保存会让 V2 接管对应组的实际决策，策略变更后需重新授权自动执行。</p>
              <p className="text-xs text-muted-foreground">{t("Check routing, capacity and billing compatibility before opting in. Existing permissions still apply. Uncheck to restore the previous planner.")}</p>
              <div className="grid max-h-48 gap-2 overflow-y-auto sm:grid-cols-2">
                {decisionGroups.length === 0 ? <p className="text-xs text-muted-foreground">{t("No configured groups available")}</p> : decisionGroups.map((group) => (
                  <label key={group} className="flex items-center gap-2 text-sm">
                    <Checkbox checked={Boolean(groupPriceControls[group]?.decision_v2)} disabled={!paidGroups.has(group) && !groupPriceControls[group]?.decision_v2} onCheckedChange={(checked) => updateGroupControl(group, "decision_v2", checked === true)} />
                    <span className="break-all">{group}</span>
                  </label>
                ))}
              </div>
            </div>
            <div className="mt-3 space-y-3 rounded-md border border-border p-3">
              <div>
                <p className="text-sm font-medium">{t('Automatic pricing groups')}</p>
                <p className="mt-1 text-xs text-muted-foreground">{t('Select each group and direction explicitly. Unselected directions and new groups cannot change prices automatically.')}</p>
              </div>
              {([
                ["auto_raise_price", t('Automatic price increases master switch')],
                ["auto_lower_price", t('Automatic price decreases master switch')],
              ] as const).map(([key, label]) => (
                <label key={key} className="flex items-center justify-between gap-3 text-sm">
                  {label}<Switch aria-label={label} checked={Boolean(form[key])} onCheckedChange={(checked) => setForm({ ...form, [key]: checked })} />
                </label>
              ))}
              <p className="text-xs text-muted-foreground">{t('Master switches only enable selected directions; they never select groups.')}</p>
              <div className="max-h-72 overflow-y-auto">
                <Table aria-label={t('Automatic pricing groups')}>
                  <TableHeader><TableRow><TableHead>{t('Group')}</TableHead><TableHead>{t('Allow price increases')}</TableHead><TableHead>{t('Allow price decreases')}</TableHead></TableRow></TableHeader>
                  <TableBody>
                    {availableGroups.length === 0 ? <TableRow><TableCell colSpan={3}>{t('No configured groups available')}</TableCell></TableRow> : availableGroups.map((group) => (
                      <TableRow key={group}>
                        <TableCell className="max-w-48 break-words whitespace-normal">{group}{!paidGroups.has(group) ? <span className="ml-2 text-xs text-muted-foreground">{t('Free group')}</span> : null}</TableCell>
                        <TableCell><Checkbox aria-label={t('{{group}}: allow automatic price increases', { group })} checked={paidGroups.has(group) && groupPriceControls[group]?.auto_raise_price === true} disabled={!paidGroups.has(group) || !form.auto_raise_price} onCheckedChange={(checked) => updateGroupControl(group, "auto_raise_price", checked === true)} /></TableCell>
                        <TableCell><Checkbox aria-label={t('{{group}}: allow automatic price decreases', { group })} checked={paidGroups.has(group) && groupPriceControls[group]?.auto_lower_price === true} disabled={!paidGroups.has(group) || !form.auto_lower_price} onCheckedChange={(checked) => updateGroupControl(group, "auto_lower_price", checked === true)} /></TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </div>
              <p className="text-xs text-muted-foreground">{t('Save the group selections, then authorize automatic pricing with NewAPI root verification.')}</p>
            </div>
            <div className="mt-3 grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>自动执行最低成本置信度</Label><Select value={form.auto_min_cost_confidence || "high"} onValueChange={(value) => setForm({ ...form, auto_min_cost_confidence: value })}><SelectTrigger><SelectValue /></SelectTrigger><SelectContent><SelectItem value="high">高（最严格）</SelectItem><SelectItem value="medium">中</SelectItem><SelectItem value="low">低（最宽松）</SelectItem></SelectContent></Select></div>
              <div className="space-y-1.5"><Label>健康状态自动门禁</Label><p className="text-xs text-muted-foreground">以下选项会允许对应状态参与自动路由，默认全部关闭。</p></div>
            </div>
            <div className="mt-3 divide-y divide-border rounded-md border border-border">
              {[
                ["auto_allow_half_open_source", "允许移出恢复观察主渠道", "half_open 作为当前主渠道来源"],
                ["auto_allow_unknown_source", "允许移出未知状态主渠道", "unknown 作为当前主渠道来源"],
                ["auto_allow_degraded_target", "允许降级渠道成为主渠道", "degraded 作为目标主渠道"],
                ["auto_allow_half_open_target", "允许恢复观察渠道成为主渠道", "half_open 作为目标主渠道"],
                ["auto_allow_unknown_target", "允许未知状态渠道成为主渠道", "unknown 作为目标主渠道"],
              ].map(([key, label, hint]) => <div key={key} className="flex items-center justify-between gap-3 px-3 py-2.5"><div><p className="text-sm font-medium">{label}</p><p className="text-xs text-muted-foreground">{hint}</p></div><Switch checked={Boolean(form[key as keyof StrategyPolicy])} onCheckedChange={(checked) => setForm({ ...form, [key]: checked })} /></div>)}
            </div>
          </div>
        </div>
        <SheetFooter><Button onClick={save} disabled={saving}>{saving ? <Loader2 className="animate-spin" /> : <Check />}保存</Button></SheetFooter>
      </SheetContent>
    </Sheet>
  )
}

export default function StrategyPage() {
  const checkAutomation = useNativeAutomationCheck()
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const [currentGroups, setCurrentGroups] = useState<Set<string> | null>(null)
  const { nativePartialScope, can, status: authStatus } = useAuth()
  const native = isNativeAuth()
  const overview = useStrategyOverview()
  const plans = useStrategyPlans()
  const executions = useStrategyExecutions()
  const [tab, setTab] = useState("plans")
  const [evaluating, setEvaluating] = useState(false)
  const [invalidatedObservation, setInvalidatedObservation] = useState<string>()
  const advice = overview.data?.v2_advice
  const [authorizingAutomation, setAuthorizingAutomation] = useState(false)
  const [authorizingPricingAutomation, setAuthorizingPricingAutomation] = useState(false)
  const [routingNeverExpires, setRoutingNeverExpires] = useState(false)
  const [pricingNeverExpires, setPricingNeverExpires] = useState(false)
  const [selected, setSelected] = useState<StrategyPlan | null>(null)
  const [detailLoading, setDetailLoading] = useState(false)
  const [executingActionId, setExecutingActionId] = useState<number | null>(null)
  const [confirmationAction, setConfirmationAction] = useState<StrategyAction | null>(null)
  const [confirmationReason, setConfirmationReason] = useState("")
  const [policyOpen, setPolicyOpen] = useState(false)
  const { confirm, dialog } = useConfirm()
  const policy = overview.data?.policy ?? null
  const routingBlocked = native && !overview.data?.native_routing_ready
	const pricingBlocked = native && !overview.data?.native_pricing_allowed
	const hasPricing = (actions: StrategyAction[]) => actions.some((action) => action.action_type === "set_group_ratio" && action.status !== "applied")
	const pricingGroup = (plan: StrategyPlan, action: StrategyAction) => action.action_type === "set_group_ratio" || Boolean(action.execution_group && plan.actions?.some((item) => item.execution_group === action.execution_group && item.action_type === "set_group_ratio"))
  const automation = overview.data?.native_automation
  const pricingAutomation = overview.data?.native_pricing_automation
  useEffect(() => { setRoutingNeverExpires(automation?.never_expires === true) }, [automation?.never_expires])
  useEffect(() => { setPricingNeverExpires(pricingAutomation?.never_expires === true) }, [pricingAutomation?.never_expires])
  const routingValidity = automation?.never_expires ? t("Valid indefinitely") : dateTime(new Date((automation?.expires_at ?? 0) * 1000).toISOString())
  const pricingValidity = pricingAutomation?.never_expires ? t("Valid indefinitely") : dateTime(new Date((pricingAutomation?.expires_at ?? 0) * 1000).toISOString())
  const latest = overview.data?.latest_plan
  useEffect(() => {
    if (nativePartialScope || authStatus !== "authenticated") return
    let cancelled = false
    apiFetch<DownstreamRemoteChannel[]>("/downstream/channels").then((channels) => {
      if (!cancelled) setCurrentGroups(new Set(channels.flatMap(configuredChannelGroups)))
    }).catch(() => { if (!cancelled) setCurrentGroups(null) })
    return () => { cancelled = true }
  }, [overview.data, nativePartialScope, authStatus])
  const v2Labels: Record<string, string> = {
    hold: t("Keep current settings"), price: t("Adjust price"), rebalance: t("Rebalance traffic"),
    failover: t("Failover"), recovery: t("Restore or replace a route"), blocked: t("Decision blocked"),
  }
  const groups = useMemo(() => (latest?.summary?.groups ?? []).filter((group) => currentGroups?.has(group.group)), [latest?.summary?.groups, currentGroups])
  const invalidGroups = (latest?.summary?.groups ?? []).filter((group) => currentGroups && !currentGroups.has(group.group))
  const discoveredGroups = useMemo(
    () => [...new Set(groups.map((group) => group.group.trim()).filter(Boolean))].sort((left, right) => left.localeCompare(right, "zh-CN")),
    [groups],
  )

  const refreshAll = () => { overview.refetch(); plans.refetch(); executions.refetch() }

  async function evaluate() {
    setEvaluating(true)
    // Refetch keeps the previous GET visible, including when a POST fails.
    // Never present that observation as the result of the new evaluation.
    setInvalidatedObservation(advice?.observed_at)
    try {
      const plan = await apiFetch<StrategyPlan>("/strategy/evaluate", { method: "POST" })
      toast.success(plan.status === "no_change" ? "评估完成，无需变更" : "推荐计划已生成")
      setSelected(plan)
      plans.refetch()
      executions.refetch()
    } catch (error) {
      toast.error((error as Error).message || "评估失败")
    } finally {
      overview.refetch()
      setEvaluating(false)
    }
  }

  async function openPlan(plan: StrategyPlanSummary | StrategyPlan) {
    setDetailLoading(true)
    try {
      setSelected(await apiFetch<StrategyPlan>(`/strategy/plans/${plan.id}`))
    } catch (error) {
      toast.error((error as Error).message || "读取计划失败")
    } finally {
      setDetailLoading(false)
    }
  }

  async function approve(plan: StrategyPlan) {
    try {
      setSelected(await apiFetch<StrategyPlan>(`/strategy/plans/${plan.id}/approve`, { method: "POST", body: JSON.stringify({ actor: "operator" }) }))
      toast.success("计划已批准")
      refreshAll()
    } catch (error) { toast.error((error as Error).message || "审批失败") }
  }

  async function execute(plan: StrategyPlan) {
    const recovering = native && plan.status === "executing"
    let description = "系统只执行未阻断的完整策略组。组内任一动作被阻断时整组跳过，并在每一步写入后读回验证。"
    if (native) {
      description = "执行未阻断的完整策略组，分组收费倍率与 Priority、Weight 在同一事务内提交并读回验证。收费倍率调整需要 NewAPI root 权限。"
    }
    if (recovering) {
      description = "确认原命令的提交结果并补齐记录。尚未提交的命令会被取消，请重新评估；已提交的命令不会再次修改渠道。"
    }
    const ok = await confirm({ title: recovering ? "恢复执行记录" : "执行推荐计划", description, confirmLabel: recovering ? "确认执行结果" : "开始执行" })
    if (!ok || routingBlocked) return
    setExecutingActionId(0)
    try {
      if (native) {
        await executeNativeRouting(plan.id)
      } else {
        await apiFetch(`/strategy/plans/${plan.id}/execute`, { method: "POST", body: JSON.stringify({ actor: "operator" }) })
      }
      toast.success("可安全执行的策略组已完成")
      setSelected(null)
      refreshAll()
      setTab("executions")
    } catch (error) {
      toast.error((error as Error).message || "执行失败")
      if (native) await openPlan(plan)
      refreshAll()
    } finally {
      setExecutingActionId(null)
    }
  }

  async function configurePricingAutomation(enabled: boolean) {
    if (authorizingPricingAutomation) return
    setAuthorizingPricingAutomation(true)
    try {
      const current = await apiFetch<NativeAutomation>("/strategy/native-pricing-automation")
      if (!current.available || !current.can_authorize || (enabled && !current.can_enable)) throw new Error("请先保存自动执行模式及分组涨跌价权限，再由 NewAPI root 授权")
      const body = enabled ? current.enable_body : current.disable_body
      const selectedBody = enabled && pricingNeverExpires ? current.permanent_enable_body : body
      if (!selectedBody) throw new Error(t("The host does not support non-expiring authorization. Upgrade all nodes first."))
      const limits = (JSON.parse(body) as { limits: Record<string, { max_raise_pct: number; max_lower_pct: number }> }).limits
      const detail = Object.entries(limits).map(([group, limit]) => `${group}：单次涨幅 ${percent(limit.max_raise_pct)}，单次跌幅 ${percent(limit.max_lower_pct)}（0 表示禁止）`).join("；")
      const accepted = await confirm({
        title: enabled ? "授权自动调价" : "停用自动调价",
        description: enabled ? `策略版本 ${current.current_policy_version}，${t("Validity: {{validity}}", { validity: pricingNeverExpires ? t("Valid indefinitely") : t("30 days") })}。${detail}。影响用户收费倍率；仅执行完整调价及联动组，独立路由另需自动路由授权。继续执行证据、健康、冷却和每日预算门禁，生效中的临时倍率禁止调整。修改策略或分组范围后需重新授权。` : "停止新的自动调价，已提交命令仅确认回执，保留当前倍率和人工修改。",
        confirmLabel: enabled ? "确认授权" : "确认停用",
      })
      if (!accepted) return
      await apiFetch("/strategy/native-pricing-automation", { method: "POST", body: selectedBody })
      toast.success(enabled ? "自动调价已授权" : "自动调价已停用")
      checkAutomation()
      refreshAll()
    } catch (error) { toast.error((error as Error).message || "自动调价授权失败"); refreshAll() }
    finally { setAuthorizingPricingAutomation(false) }
  }

  async function configureAutomation(enabled: boolean) {
    if (authorizingAutomation) return
    setAuthorizingAutomation(true)
    try {
      const current = await apiFetch<NativeAutomation>("/strategy/native-automation")
      if (!current.available || !current.can_authorize || (enabled && !current.can_enable)) throw new Error("请先保存自动执行模式和路由自动权限，再确认授权")
      const body = enabled ? current.enable_body : current.disable_body
      const selectedBody = enabled && routingNeverExpires ? current.permanent_enable_body : body
      if (!selectedBody) throw new Error(t("The host does not support non-expiring authorization. Upgrade all nodes first."))
      const accepted = await confirm({
        title: enabled ? "授权自动路由" : "停用自动路由",
        description: enabled ? `授权策略版本 ${current.current_policy_version} 自动调整 Priority、Weight 和健康故障转移，${t("Validity: {{validity}}", { validity: routingNeverExpires ? t("Valid indefinitely") : t("30 days") })}。策略配置修改后需要重新授权；所有动作继续受健康门禁和冷却时间限制。` : "停止新的自动路由变更。已提交的命令继续确认回执并保留执行记录。",
        confirmLabel: enabled ? "确认授权" : "确认停用",
      })
      if (!accepted) return
      await apiFetch("/strategy/native-automation", {method:"POST", body: selectedBody})
      toast.success(enabled ? "自动路由已授权" : "自动路由已停用")
      checkAutomation()
      refreshAll()
    } catch (error) { toast.error((error as Error).message || "自动路由授权失败"); refreshAll() }
    finally { setAuthorizingAutomation(false) }
  }

  async function executeAction(plan: StrategyPlan, action: StrategyAction) {
    if (routingBlocked) return
    const groupSize = actionGroupSize(action)
    const grouped = groupSize > 1
    const ok = await confirm({
      title: grouped ? "执行联动策略组" : "执行动作",
      description: `${actionLabel(action)}：${actionChange(action)}。${grouped ? `该动作与另外 ${groupSize - 1} 个动作必须整体执行。` : ""}系统会写入下游 NewAPI 并立即读回验证。`,
      confirmLabel: grouped ? "执行整个策略组" : "执行此动作",
    })
    if (!ok) return
    setExecutingActionId(action.id)
    try {
      if (native) {
        await executeNativeRouting(plan.id, action.id)
      } else {
        await apiFetch(`/strategy/plans/${plan.id}/actions/${action.id}/execute`, { method: "POST", body: JSON.stringify({ actor: "operator" }) })
      }
      toast.success(grouped ? "联动策略组执行完成" : "动作执行完成")
      setSelected(await apiFetch<StrategyPlan>(`/strategy/plans/${plan.id}`))
      refreshAll()
    } catch (error) {
      toast.error((error as Error).message || "动作执行失败")
      if (native) await openPlan(plan)
      refreshAll()
    } finally {
      setExecutingActionId(null)
    }
  }

  function openActionConfirmation(action: StrategyAction) {
    setConfirmationAction(action)
    setConfirmationReason(action.confirmation_reason || "已人工核验当前主渠道和候选渠道状态，同意承担本次调整风险")
  }

  async function confirmAndExecuteAction() {
    if (!selected || !confirmationAction) return
    const reason = confirmationReason.trim()
    if (!reason) {
      toast.error("请填写人工确认理由")
      return
    }
    const planID = selected.id
    const actionID = confirmationAction.id
    setExecutingActionId(actionID)
    try {
      if (native) {
        await executeNativeRouting(planID, actionID, reason)
      } else {
        await apiFetch(`/strategy/plans/${planID}/actions/${actionID}/confirm-execute`, {
          method: "POST",
          body: JSON.stringify({ actor: "operator", reason }),
        })
      }
      toast.success("动作已人工确认并执行")
      setConfirmationAction(null)
      setSelected(await apiFetch<StrategyPlan>(`/strategy/plans/${planID}`))
      refreshAll()
    } catch (error) {
      toast.error((error as Error).message || "人工确认执行失败")
      if (native) {
        setConfirmationAction(null)
        await openPlan(selected)
        refreshAll()
      }
    } finally {
      setExecutingActionId(null)
    }
  }

  async function reject(plan: StrategyPlan) {
    const ok = await confirm({ title: "拒绝该计划", description: "该计划将不再允许执行。", confirmLabel: "拒绝", destructive: true })
    if (!ok) return
    try {
      await apiFetch(`/strategy/plans/${plan.id}/reject`, { method: "POST", body: JSON.stringify({ reason: "人工拒绝" }) })
      toast.success("计划已拒绝")
      setSelected(null)
      refreshAll()
    } catch (error) { toast.error((error as Error).message || "操作失败") }
  }

  const latestStatus = latest?.status || "no_change"
  const planRows = plans.data ?? []
  const executionRows = executions.data ?? []
  const pending = overview.data?.pending_approvals ?? 0
  const selectedActions = selected?.actions ?? []
  const selectedScenarios = selected?.scenarios ?? []
  const actionGroupSize = (action: StrategyAction) => selectedActions.filter((item) => item.execution_group && item.execution_group === action.execution_group && item.action_type !== "notify_only" && item.status !== "applied").length
  const showRecovery = native && !nativePartialScope && selected?.status === "executing"
  const canExecuteAll = !nativePartialScope && selected && ["ready", "approved", "approval_required", "partially_applied", "applied_with_blocks", "failed", "compensated"].includes(selected.status) && selectedActions.some((action) => canExecuteAction(selected, action))
  let controlMode = "人工审批"
  if (policy?.mode === "observe") controlMode = "仅观察"
  if (policy?.mode === "execute") controlMode = native && !automation?.enabled ? "人工执行（集成）" : "自动执行"
  if (native && routingBlocked && policy?.mode === "execute") controlMode = "本地执行未启用"

  return (
    <div className="mx-auto w-full max-w-7xl space-y-3">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div><div className="flex items-center gap-2"><Route className="size-5" /><h1 className="text-lg font-semibold">策略控制台</h1><StatusBadge status={policy?.mode || "recommend"} /></div><p className="mt-1 text-sm text-muted-foreground">基于渠道健康、已结算利润、模型覆盖和 NewAPI 静态路由生成建议。</p></div>
        <div className="flex gap-2">{!nativePartialScope && <><Button variant="outline" onClick={() => setPolicyOpen(true)}><Settings2 />策略配置</Button><Button onClick={evaluate} disabled={evaluating}>{evaluating ? <Loader2 className="animate-spin" /> : <RefreshCw />}立即评估</Button></>}</div>
      </div>

      {native ? <p className="text-sm text-muted-foreground" role="status">{routingBlocked ? "本地路由执行尚未启用。" : "集成模式支持人工路由及授权后的自动路由。"}{overview.data?.native_pricing_ready ? "分组收费倍率及联动策略组可由 NewAPI root 人工执行；生效中的临时倍率需要先取消。" : "策略调价尚未启用。"}自动调价需单独授权；人工覆盖阻断尚未接通。</p> : null}

      <div className="overflow-hidden rounded-md border border-border bg-background">
        <div className="grid sm:grid-cols-2 lg:grid-cols-5">
          <Metric label="控制模式" value={controlMode} detail={`策略版本 ${policy?.version ?? "-"}`} />
          <Metric label="待审批" value={String(pending)} detail="需要人工决定的计划" tone={pending > 0 ? "text-warning" : undefined} />
          <Metric label="目标毛利带" value={`${percent(policy?.band_low)} - ${percent(policy?.band_high)}`} detail={`中心 ${percent(policy?.target_margin)} · ${groupMarginOverrideGroups(policy).length} 个分组覆写`} />
          <Metric label="目标方案毛利" value={percent(latest?.expected_margin)} detail={latest && ["partially_applied", "applied_with_blocks"].includes(latest.status) ? "完整方案未全部应用" : `最差 ${percent(latest?.worst_margin)}`} tone={(latest?.worst_margin ?? 1) < (policy?.hard_floor ?? 0) ? "text-danger" : "text-success"} />
          <Metric label="最近计划" value={statusText[latestStatus] || latestStatus} detail={latest ? `${relativeTime(latest.created_at)} · ${latest.summary.action_count ?? latest.actions?.length ?? 0} 个动作` : "尚未评估"} />
        </div>
      </div>

      {native && automation?.available ? <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-border p-3" aria-label="自动路由授权">
        <div><p className="text-sm font-medium">自动路由{automation.enabled ? "已授权" : "未启用"}</p><p className="text-xs text-muted-foreground">{automation.enabled ? t("Authorization validity: {{validity}}; policy changes require authorization again.", { validity: routingValidity }) : "先保存自动执行模式和自动权限，再通过 NewAPI 安全验证授权。"}</p></div>
        <div className="flex flex-wrap items-center gap-2">
          {automation.permanent_enable_body ? <Label className="flex items-center gap-2 text-sm"><Checkbox checked={routingNeverExpires} onCheckedChange={(checked) => setRoutingNeverExpires(checked === true)} disabled={authorizingAutomation || routingBlocked || !automation.can_authorize || !automation.can_enable} aria-label={t("Automatic routing authorization never expires")} />{t("Valid indefinitely")}</Label> : null}
          <Button variant="outline" disabled={authorizingAutomation || routingBlocked || !automation.can_authorize || !automation.can_enable} onClick={() => void configureAutomation(true)}>{authorizingAutomation ? <Loader2 className="animate-spin" /> : <ShieldCheck />}{automation.enabled ? "重新授权自动路由" : "授权自动路由"}</Button>{automation.configured && automation.can_authorize ? <Button variant="outline" disabled={authorizingAutomation} onClick={() => void configureAutomation(false)}>停用自动路由</Button> : null}
        </div>
      </div> : null}

      {native && pricingAutomation?.available ? <div className="flex flex-wrap items-center justify-between gap-3 rounded-md border border-border p-3" aria-label="自动调价授权">
        <div><p className="text-sm font-medium">自动调价{pricingAutomation.enabled ? "已授权" : "未启用"}</p><p className="text-xs text-muted-foreground">{pricingAutomation.enabled ? t("Authorization validity: {{validity}}; policy or group scope changes require authorization again.", { validity: pricingValidity }) : "保存自动执行模式及分组涨跌价权限后，由 NewAPI root 安全验证并确认范围和幅度。"}</p></div>
        <div className="flex flex-wrap items-center gap-2">
          {pricingAutomation.permanent_enable_body ? <Label className="flex items-center gap-2 text-sm"><Checkbox checked={pricingNeverExpires} onCheckedChange={(checked) => setPricingNeverExpires(checked === true)} disabled={authorizingPricingAutomation || pricingBlocked || !pricingAutomation.can_authorize || !pricingAutomation.can_enable} aria-label={t("Automatic pricing authorization never expires")} />{t("Valid indefinitely")}</Label> : null}
          <Button variant="outline" disabled={authorizingPricingAutomation || pricingBlocked || !pricingAutomation.can_authorize || !pricingAutomation.can_enable} onClick={() => void configurePricingAutomation(true)}>{authorizingPricingAutomation ? <Loader2 className="animate-spin" /> : <ShieldCheck />}{pricingAutomation.enabled ? "重新授权自动调价" : "授权自动调价"}</Button>{pricingAutomation.configured && pricingAutomation.can_authorize ? <Button variant="outline" disabled={authorizingPricingAutomation} onClick={() => void configurePricingAutomation(false)}>停用自动调价</Button> : null}
        </div>
      </div> : null}

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList><TabsTrigger value="plans">建议队列</TabsTrigger><TabsTrigger value="matrix">路由矩阵</TabsTrigger>{!nativePartialScope && <TabsTrigger value="advice">V2 建议</TabsTrigger>}<TabsTrigger value="executions">执行记录</TabsTrigger></TabsList>
        <TabsContent value="plans" className="mt-3">
          <div className="overflow-x-auto rounded-md border border-border">
            <Table className="min-w-[850px]"><TableHeader><TableRow><TableHead>计划</TableHead><TableHead>状态</TableHead><TableHead>预期 / 最差毛利</TableHead><TableHead>动作</TableHead><TableHead>可信度</TableHead><TableHead>生成时间</TableHead></TableRow></TableHeader><TableBody>
              {plans.loading ? <TableRow><TableCell colSpan={6} className="h-28 text-center"><Loader2 className="mx-auto animate-spin" /></TableCell></TableRow> : null}
              {!plans.loading && planRows.length === 0 ? <TableRow><TableCell colSpan={6} className="h-28 text-center text-muted-foreground">尚未生成推荐计划</TableCell></TableRow> : null}
              {!plans.loading ? planRows.map((plan) => <TableRow key={plan.id} className="cursor-pointer" onClick={() => void openPlan(plan)}><TableCell><p className="font-medium">#{plan.id}</p><p className="text-xs text-muted-foreground">{planTriggerLabel(plan.trigger)}</p></TableCell><TableCell><StatusBadge status={plan.status} /></TableCell><TableCell className="tabular-nums">{percent(plan.expected_margin)} / <span className={(plan.worst_margin ?? 1) < (policy?.hard_floor ?? 0) ? "text-danger" : "text-muted-foreground"}>{percent(plan.worst_margin)}</span></TableCell><TableCell>{plan.executable_count} 可执行{plan.blocked_count ? ` · ${plan.blocked_count} 阻断` : ""}</TableCell><TableCell>{plan.confidence}</TableCell><TableCell>{dateTime(plan.created_at)}</TableCell></TableRow>) : null}
            </TableBody></Table>
          </div>
        </TabsContent>
        <TabsContent value="matrix" className="mt-3">
          {invalidGroups.length > 0 ? <p className="mb-3 text-xs text-warning">{t("Invalid references")}: {invalidGroups.map((group) => group.group).join("、")} · {t("Not configured")}</p> : null}
          <div className="overflow-x-auto rounded-md border border-border"><Table className="min-w-[980px]"><TableHeader><TableRow><TableHead>分组</TableHead><TableHead>历史实绩 / 当前路由 / 建议毛利</TableHead><TableHead>倍率</TableHead><TableHead>建议路由</TableHead><TableHead>最差场景</TableHead></TableRow></TableHeader><TableBody>
            {groups.length === 0 ? <TableRow><TableCell colSpan={5} className="h-28 text-center text-muted-foreground">生成计划后显示路由矩阵</TableCell></TableRow> : groups.map((group) => { const precision = group.ratio_precision || policy?.ratio_precision || 4; const channels = group.channels ?? []; return <TableRow key={group.group}><TableCell><p className="font-medium">{group.group}</p>{group.decision_v2 ? <Badge variant="outline">V2 · {v2Labels[group.decision_kind ?? ""] ?? group.decision_kind}</Badge> : null}<p className="text-xs text-muted-foreground">目标 {percent(group.target_margin)} · {group.blocked_reason || group.confidence}</p></TableCell><TableCell className="tabular-nums"><span title="过去 24 小时实际毛利">{percent(group.current_margin)}</span>{" -> "}<span title="建议路由保持当前倍率时的毛利">{percent(group.current_route_margin)}</span>{" -> "}<span className="font-semibold" title="应用建议路由和建议倍率后的毛利">{percent(group.proposed_margin)}</span></TableCell><TableCell>{strategyRatio(group.current_ratio, precision)}{" -> "}{strategyRatio(group.proposed_ratio, precision)}</TableCell><TableCell><div className="flex flex-wrap gap-1">{channels.length === 0 ? <span className="text-xs text-danger">{group.blocked_reason || "暂无可用渠道"}</span> : channels.map((channel) => <Badge key={channel.id} variant="outline" className={healthClass(channel.health_state)} title={channel.health_reason}>{channel.name} · {healthText[channel.health_state] || channel.health_state} · {percent(channel.share, 0)} · W{channel.weight}</Badge>)}</div>{group.decision_v2 && group.first_share_range?.length === 2 ? <p className="mt-1 text-xs text-muted-foreground">{t("First route share")} {percent(group.first_share_range[0], 2)} – {percent(group.first_share_range[1], 2)}</p> : null}</TableCell><TableCell className={group.passed ? "text-success" : "text-danger"}>{percent(group.worst_margin)}</TableCell></TableRow> })}
          </TableBody></Table></div>
        </TabsContent>
        {!nativePartialScope && (
          <TabsContent value="advice" className="mt-3">
            <StrategyAdvice
              advice={evaluating || advice?.observed_at === invalidatedObservation ? undefined : advice}
              policy={policy}
              labels={v2Labels}
              error={Boolean(overview.error)}
            />
          </TabsContent>
        )}
        <TabsContent value="executions" className="mt-3">
          <div className="overflow-x-auto rounded-md border border-border"><Table><TableHeader><TableRow><TableHead>执行</TableHead><TableHead>计划</TableHead><TableHead>状态</TableHead><TableHead>补偿</TableHead><TableHead>时间</TableHead></TableRow></TableHeader><TableBody>
            {executionRows.length === 0 ? <TableRow><TableCell colSpan={5} className="h-28 text-center text-muted-foreground">暂无执行记录</TableCell></TableRow> : executionRows.map((run: StrategyExecution) => <TableRow key={run.id}><TableCell className="font-medium">#{run.id}</TableCell><TableCell>#{run.plan_id}</TableCell><TableCell><StatusBadge status={run.status} /></TableCell><TableCell>{run.compensation_state || "-"}</TableCell><TableCell>{dateTime(run.started_at)}</TableCell></TableRow>)}
          </TableBody></Table></div>
        </TabsContent>
      </Tabs>

      <Sheet open={Boolean(selected)} onOpenChange={(open) => { if (!open) setSelected(null) }}>
        <SheetContent className="w-full overflow-y-auto sm:max-w-2xl">
          <SheetHeader><SheetTitle>推荐计划 {selected ? `#${selected.id}` : ""}</SheetTitle><SheetDescription>{selected ? `${dateTime(selected.observation_at)} · ${selected.confidence} 可信度` : ""}</SheetDescription></SheetHeader>
          {detailLoading ? <div className="flex flex-1 items-center justify-center"><Loader2 className="animate-spin" /></div> : null}
          {!detailLoading && selected ? <div className="space-y-5 px-4 pb-4">
            <div className="flex items-center justify-between rounded-md border border-border px-3 py-2"><StatusBadge status={selected.status} /><div className="text-right"><p className="text-sm font-semibold">{percent(selected.expected_margin)}</p><p className="text-xs text-muted-foreground">{["partially_applied", "applied_with_blocks"].includes(selected.status) ? "完整目标方案预期，当前未全部应用" : `目标方案最差 ${percent(selected.worst_margin)}`}</p></div></div>
            {selected.blocked_reason ? <div className="flex gap-2 rounded-md border border-warning/30 bg-warning/10 p-3 text-sm text-warning"><AlertTriangle className="mt-0.5 size-4 shrink-0" />{selected.blocked_reason}</div> : null}
            <section>
              <h3 className="mb-2 text-sm font-semibold">动作</h3>
              <div className="divide-y divide-border rounded-md border border-border">
                {selectedActions.length === 0 ? <p className="p-4 text-sm text-muted-foreground">无需变更</p> : selectedActions.map((action) => {
                  const executable = canExecuteAction(selected, action) || (native && nativePartialScope && selected.status === "executing" && action.status !== "applied")
                  const automationReasons = automationBlockReasons(action.impact?.automation_block_reasons)
                  const confirmable = !executable && !nativePartialScope && canConfirmAction(selected, action)
                  return (
                  <div key={action.id} className="flex items-start justify-between gap-3 p-3">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="text-sm font-medium">{actionLabel(action)}</p>
                        <StatusBadge status={action.status || "pending"} />
                        <Badge variant="outline">L{action.risk_level}</Badge>
                        {actionGroupSize(action) > 1 ? <Badge variant="outline">联动 {actionGroupSize(action)}</Badge> : null}
                        {action.auto_eligible && !native ? <Badge variant="outline" className="border-success/30 text-success">可自动</Badge> : null}
                      </div>
                      <p className="mt-1 text-xs text-muted-foreground">{action.scope_type} · {action.scope_id}</p>
                      <p className="mt-1 text-sm tabular-nums">{actionChange(action)}</p>
                      {routingChangeDetails(action).length > 0 ? <div className="mt-2 space-y-1 border-l-2 border-border pl-2">{routingChangeDetails(action).map((change) => <p key={change.id} className="text-xs"><span className="text-muted-foreground">{change.name}</span><span className="ml-2 font-mono tabular-nums">{change.changes}</span></p>)}</div> : null}
                      {action.blocked_reason ? <p className="mt-1 text-xs text-danger">{action.blocked_reason}</p> : automationReasons && action.status !== "applied" ? <p className="mt-1 text-xs text-warning">未自动执行的原因包括{automationReasons}</p> : null}
                      {action.confirmed_at ? <p className="mt-1 text-xs text-muted-foreground">已由 {action.confirmed_by || "operator"} 于 {dateTime(action.confirmed_at)} 确认{action.confirmation_reason ? `：${action.confirmation_reason}` : ""}</p> : null}
                    </div>
                    {executable ? (
                      <Button size="sm" variant="outline" disabled={executingActionId !== null || routingBlocked || (nativePartialScope && !can("strategy:execute")) || (pricingBlocked && pricingGroup(selected, action))} onClick={() => void executeAction(selected, action)}>
                        {executingActionId === action.id ? <Loader2 className="animate-spin" /> : <Play />}
                        {routingButtonLabel(selected, actionGroupSize(action), nativePartialScope)}
                      </Button>
                    ) : null}
                    {confirmable ? (
                      <Button size="sm" variant="outline" disabled={executingActionId !== null || routingBlocked || (nativePartialScope && !can("strategy:execute")) || (pricingBlocked && pricingGroup(selected, action))} onClick={() => openActionConfirmation(action)}>
                        {executingActionId === action.id ? <Loader2 className="animate-spin" /> : <ShieldCheck />}
                        人工确认并执行
                      </Button>
                    ) : null}
                    {!executable && !confirmable && action.blocked_reason ? <ShieldAlert className="size-4 shrink-0 text-danger" /> : null}
                    {!executable && !confirmable && !action.blocked_reason ? <Check className="size-4 shrink-0 text-success" /> : null}
                  </div>
                )})}
              </div>
            </section>
            <section><h3 className="mb-2 text-sm font-semibold">压力场景</h3><div className="overflow-x-auto rounded-md border border-border"><Table><TableHeader><TableRow><TableHead>分组</TableHead><TableHead>场景</TableHead><TableHead>毛利率</TableHead><TableHead>结果</TableHead></TableRow></TableHeader><TableBody>{selectedScenarios.map((scenario) => <TableRow key={scenario.id}><TableCell>{scenario.scope_id}</TableCell><TableCell>{scenario.scenario_code}</TableCell><TableCell>{percent(scenario.margin)}</TableCell><TableCell>{scenario.passed ? <Check className="size-4 text-success" /> : <X className="size-4 text-danger" />}</TableCell></TableRow>)}</TableBody></Table></div></section>
          </div> : null}
          {selected ? <SheetFooter className="border-t border-border">
            <div className="flex flex-wrap justify-end gap-2">
              {!nativePartialScope && ["ready", "approval_required"].includes(selected.status) ? <Button variant="outline" disabled={executingActionId !== null} onClick={() => void approve(selected)}><Check />批准</Button> : null}
              {showRecovery ? <Button disabled={executingActionId !== null || routingBlocked} onClick={() => void execute(selected)}><Play />恢复执行记录</Button> : null}
              {canExecuteAll ? <Button disabled={executingActionId !== null || routingBlocked || (pricingBlocked && hasPricing(selectedActions))} onClick={() => void execute(selected)}><Play />执行全部安全策略组</Button> : null}
              {!nativePartialScope && !["applied", "executing", "rejected", "partially_applied", "applied_with_blocks"].includes(selected.status) ? <Button variant="ghost" disabled={executingActionId !== null} className="text-danger" onClick={() => void reject(selected)}><X />拒绝</Button> : null}
            </div>
          </SheetFooter> : null}
        </SheetContent>
      </Sheet>
      <AlertDialog open={Boolean(confirmationAction)} onOpenChange={(open) => { if (!open && executingActionId === null) setConfirmationAction(null) }}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>人工确认并执行</AlertDialogTitle>
            <AlertDialogDescription>
              该动作所属策略组被门禁阻断。确认后将整体放行该原子策略组，系统仍会校验计划有效期、下游配置版本和压力场景，并在写入后读回验证。
            </AlertDialogDescription>
          </AlertDialogHeader>
          {confirmationAction ? <div className="space-y-3 text-sm">
            <div className="rounded-md border border-danger/30 bg-danger/5 p-3">
              <p className="font-medium text-danger">{confirmationAction.blocked_reason}</p>
              <p className="mt-1 text-muted-foreground">{actionLabel(confirmationAction)}：{actionChange(confirmationAction)}</p>
            </div>
            {selectedActions.filter((action) => action.id !== confirmationAction.id && action.execution_group && action.execution_group === confirmationAction.execution_group && action.status !== "applied").map((action) => <p key={action.id} className="text-muted-foreground">联动动作：{actionLabel(action)}：{actionChange(action)}</p>)}
            {native && selected && pricingGroup(selected, confirmationAction) ? <p className="text-danger">该策略组包含收费倍率调整，需要 NewAPI root 权限和本次安全验证。</p> : null}
            <div className="space-y-1.5">
              <Label htmlFor="strategy-confirmation-reason">确认理由</Label>
              <Textarea
                id="strategy-confirmation-reason"
                value={confirmationReason}
                onChange={(event) => setConfirmationReason(event.target.value)}
                placeholder="说明已核验的状态和接受该风险的原因"
                maxLength={2000}
                disabled={executingActionId !== null}
              />
            </div>
          </div> : null}
          <AlertDialogFooter>
            <AlertDialogCancel disabled={executingActionId !== null}>取消</AlertDialogCancel>
            <AlertDialogAction
              disabled={executingActionId !== null || !confirmationReason.trim()}
              onClick={(event) => {
                event.preventDefault()
                void confirmAndExecuteAction()
              }}
            >
              {executingActionId === confirmationAction?.id ? <Loader2 className="animate-spin" /> : <ShieldCheck />}
              确认风险并执行
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      <PolicySheet policy={policy} discoveredGroups={discoveredGroups} open={policyOpen} onOpenChange={setPolicyOpen} onSaved={() => { refreshAll(); checkAutomation() }} />
      {dialog}
    </div>
  )
}
