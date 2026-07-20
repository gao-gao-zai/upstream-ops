"use client"

import { useEffect, useState, type ChangeEvent } from "react"
import { AlertTriangle, Check, Loader2, Play, RefreshCw, Route, Settings2, ShieldAlert, X } from "lucide-react"
import { toast } from "sonner"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Sheet, SheetContent, SheetDescription, SheetFooter, SheetHeader, SheetTitle } from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { apiFetch } from "@/lib/api"
import type { StrategyAction, StrategyExecution, StrategyPlan, StrategyPlanSummary, StrategyPolicy } from "@/lib/api-types"
import { useStrategyExecutions, useStrategyOverview, useStrategyPlans } from "@/lib/queries"
import { dateTime, formatRatio, percent, relativeTime } from "@/lib/format"
import { cn } from "@/lib/utils"

const statusText: Record<string, string> = {
  ready: "可执行",
  approval_required: "待审批",
  approved: "已批准",
  executing: "执行中",
  applied: "已应用",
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
  if (["approval_required", "executing", "running", "partially_applied", "pending"].includes(status)) return "border-warning/30 bg-warning/10 text-warning"
  if (["blocked", "conflicted", "failed", "verification_failed"].includes(status)) return "border-danger/30 bg-danger/10 text-danger"
  return "border-border bg-muted text-muted-foreground"
}

function StatusBadge({ status }: { status: string }) {
  return <Badge variant="outline" className={statusClass(status)}>{statusText[status] || status}</Badge>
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
  if (action.action_type === "set_group_ratio") return `${formatRatio(Number(action.before.ratio))} -> ${formatRatio(Number(action.after.ratio))}`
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
  return ["ready", "approved", "approval_required", "partially_applied", "failed", "compensated"].includes(plan.status)
    && action.action_type !== "notify_only"
    && !action.blocked_reason
    && action.status !== "applied"
}

function PolicySheet({ policy, open, onOpenChange, onSaved }: { policy: StrategyPolicy | null; open: boolean; onOpenChange: (open: boolean) => void; onSaved: () => void }) {
  const [form, setForm] = useState<StrategyPolicy | null>(policy)
  const [saving, setSaving] = useState(false)
  useEffect(() => setForm(policy), [policy, open])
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

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="w-full overflow-y-auto sm:max-w-xl">
        <SheetHeader>
          <SheetTitle>策略配置</SheetTitle>
          <SheetDescription>控制利润目标、变更幅度和动作级自动权限。</SheetDescription>
        </SheetHeader>
        <div className="space-y-5 px-4 pb-4">
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5"><Label>模式</Label><Select value={form.mode} onValueChange={(mode) => setForm({ ...form, mode: mode as StrategyPolicy["mode"] })}><SelectTrigger><SelectValue /></SelectTrigger><SelectContent><SelectItem value="observe">仅观察</SelectItem><SelectItem value="recommend">生成建议</SelectItem><SelectItem value="execute">允许自动执行</SelectItem></SelectContent></Select></div>
            <div className="flex items-center justify-between rounded-md border border-border px-3 py-2"><div><Label>启用策略</Label><p className="text-xs text-muted-foreground">关闭后定时评估不运行</p></div><Switch checked={form.enabled} onCheckedChange={(enabled) => setForm({ ...form, enabled })} /></div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">利润区间</p>
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5"><Label>硬底线 (%)</Label><Input type="number" step="0.1" value={(form.hard_floor * 100).toString()} onChange={numberField("hard_floor", 100)} /></div>
              <div className="space-y-1.5"><Label>目标下限 (%)</Label><Input type="number" step="0.1" value={(form.band_low * 100).toString()} onChange={numberField("band_low", 100)} /></div>
              <div className="space-y-1.5"><Label>中心目标 (%)</Label><Input type="number" step="0.1" value={(form.target_margin * 100).toString()} onChange={numberField("target_margin", 100)} /></div>
              <div className="space-y-1.5"><Label>目标上限 (%)</Label><Input type="number" step="0.1" value={(form.band_high * 100).toString()} onChange={numberField("band_high", 100)} /></div>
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
              <div className="space-y-1.5"><Label>冷却时间 (分钟)</Label><Input type="number" value={form.cooldown_minutes.toString()} onChange={numberField("cooldown_minutes")} /></div>
            </div>
          </div>

          <div className="border-t border-border pt-4">
            <p className="mb-3 text-sm font-semibold">自动权限</p>
            <div className="divide-y divide-border rounded-md border border-border">
              {[
                ["auto_weight", "Weight 小幅调整", "低风险"],
                ["auto_priority", "Priority 调整", "中风险"],
                ["auto_raise_price", "止损涨价", "中风险"],
                ["auto_lower_price", "自动降价", "高风险"],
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
  const overview = useStrategyOverview()
  const plans = useStrategyPlans()
  const executions = useStrategyExecutions()
  const [tab, setTab] = useState("plans")
  const [evaluating, setEvaluating] = useState(false)
  const [selected, setSelected] = useState<StrategyPlan | null>(null)
  const [detailLoading, setDetailLoading] = useState(false)
  const [executingActionId, setExecutingActionId] = useState<number | null>(null)
  const [policyOpen, setPolicyOpen] = useState(false)
  const { confirm, dialog } = useConfirm()
  const policy = overview.data?.policy ?? null
  const latest = overview.data?.latest_plan
  const groups = latest?.summary.groups ?? []

  const refreshAll = () => { overview.refetch(); plans.refetch(); executions.refetch() }

  async function evaluate() {
    setEvaluating(true)
    try {
      const plan = await apiFetch<StrategyPlan>("/strategy/evaluate", { method: "POST" })
      toast.success(plan.status === "no_change" ? "评估完成，无需变更" : "推荐计划已生成")
      setSelected(plan)
      refreshAll()
    } catch (error) {
      toast.error((error as Error).message || "评估失败")
    } finally {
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
    const ok = await confirm({ title: "执行推荐计划", description: "系统将按计划逐步修改下游 NewAPI，并在每一步读回验证。", confirmLabel: "开始执行" })
    if (!ok) return
    try {
      await apiFetch(`/strategy/plans/${plan.id}/execute`, { method: "POST", body: JSON.stringify({ actor: "operator" }) })
      toast.success("计划执行完成")
      setSelected(null)
      refreshAll()
      setTab("executions")
    } catch (error) { toast.error((error as Error).message || "执行失败") }
  }

  async function executeAction(plan: StrategyPlan, action: StrategyAction) {
    const ok = await confirm({ title: "执行单个动作", description: `${actionLabel(action)}：${actionChange(action)}。系统会写入下游 NewAPI 并立即读回验证。`, confirmLabel: "执行此动作" })
    if (!ok) return
    setExecutingActionId(action.id)
    try {
      await apiFetch(`/strategy/plans/${plan.id}/actions/${action.id}/execute`, { method: "POST", body: JSON.stringify({ actor: "operator" }) })
      toast.success("动作执行完成")
      setSelected(await apiFetch<StrategyPlan>(`/strategy/plans/${plan.id}`))
      refreshAll()
    } catch (error) {
      toast.error((error as Error).message || "动作执行失败")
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

  return (
    <div className="mx-auto w-full max-w-7xl space-y-3">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
        <div><div className="flex items-center gap-2"><Route className="size-5" /><h1 className="text-lg font-semibold">策略控制台</h1><StatusBadge status={policy?.mode || "recommend"} /></div><p className="mt-1 text-sm text-muted-foreground">基于渠道健康、已结算利润、模型覆盖和 NewAPI 静态路由生成建议。</p></div>
        <div className="flex gap-2"><Button variant="outline" onClick={() => setPolicyOpen(true)}><Settings2 />策略配置</Button><Button onClick={evaluate} disabled={evaluating}>{evaluating ? <Loader2 className="animate-spin" /> : <RefreshCw />}立即评估</Button></div>
      </div>

      <div className="overflow-hidden rounded-md border border-border bg-background">
        <div className="grid sm:grid-cols-2 lg:grid-cols-5">
          <Metric label="控制模式" value={policy?.mode === "execute" ? "自动执行" : policy?.mode === "observe" ? "仅观察" : "人工审批"} detail={`策略版本 ${policy?.version ?? "-"}`} />
          <Metric label="待审批" value={String(pending)} detail="需要人工决定的计划" tone={pending > 0 ? "text-warning" : undefined} />
          <Metric label="目标毛利带" value={`${percent(policy?.band_low)} - ${percent(policy?.band_high)}`} detail={`中心 ${percent(policy?.target_margin)}`} />
          <Metric label="建议后毛利" value={percent(latest?.expected_margin)} detail={`最差 ${percent(latest?.worst_margin)}`} tone={(latest?.worst_margin ?? 1) < (policy?.hard_floor ?? 0) ? "text-danger" : "text-success"} />
          <Metric label="最近计划" value={statusText[latestStatus] || latestStatus} detail={latest ? `${relativeTime(latest.created_at)} · ${latest.summary.action_count ?? latest.actions?.length ?? 0} 个动作` : "尚未评估"} />
        </div>
      </div>

      <Tabs value={tab} onValueChange={setTab}>
        <TabsList><TabsTrigger value="plans">建议队列</TabsTrigger><TabsTrigger value="matrix">路由矩阵</TabsTrigger><TabsTrigger value="executions">执行记录</TabsTrigger></TabsList>
        <TabsContent value="plans" className="mt-3">
          <div className="overflow-x-auto rounded-md border border-border">
            <Table className="min-w-[850px]"><TableHeader><TableRow><TableHead>计划</TableHead><TableHead>状态</TableHead><TableHead>预期 / 最差毛利</TableHead><TableHead>动作</TableHead><TableHead>可信度</TableHead><TableHead>生成时间</TableHead></TableRow></TableHeader><TableBody>
              {plans.loading ? <TableRow><TableCell colSpan={6} className="h-28 text-center"><Loader2 className="mx-auto animate-spin" /></TableCell></TableRow> : planRows.length === 0 ? <TableRow><TableCell colSpan={6} className="h-28 text-center text-muted-foreground">尚未生成推荐计划</TableCell></TableRow> : planRows.map((plan) => <TableRow key={plan.id} className="cursor-pointer" onClick={() => void openPlan(plan)}><TableCell><p className="font-medium">#{plan.id}</p><p className="text-xs text-muted-foreground">{plan.trigger === "scheduler" ? "定时评估" : "人工评估"}</p></TableCell><TableCell><StatusBadge status={plan.status} /></TableCell><TableCell className="tabular-nums">{percent(plan.expected_margin)} / <span className={(plan.worst_margin ?? 1) < (policy?.hard_floor ?? 0) ? "text-danger" : "text-muted-foreground"}>{percent(plan.worst_margin)}</span></TableCell><TableCell>{plan.executable_count} 可执行{plan.blocked_count ? ` · ${plan.blocked_count} 阻断` : ""}</TableCell><TableCell>{plan.confidence}</TableCell><TableCell>{dateTime(plan.created_at)}</TableCell></TableRow>)}
            </TableBody></Table>
          </div>
        </TabsContent>
        <TabsContent value="matrix" className="mt-3">
          <div className="overflow-x-auto rounded-md border border-border"><Table className="min-w-[900px]"><TableHeader><TableRow><TableHead>分组</TableHead><TableHead>当前 / 建议毛利</TableHead><TableHead>倍率</TableHead><TableHead>建议路由</TableHead><TableHead>最差场景</TableHead></TableRow></TableHeader><TableBody>
            {groups.length === 0 ? <TableRow><TableCell colSpan={5} className="h-28 text-center text-muted-foreground">生成计划后显示路由矩阵</TableCell></TableRow> : groups.map((group) => <TableRow key={group.group}><TableCell><p className="font-medium">{group.group}</p><p className="text-xs text-muted-foreground">{group.confidence}</p></TableCell><TableCell>{percent(group.current_margin)}{" -> "}<span className="font-semibold">{percent(group.proposed_margin)}</span></TableCell><TableCell>{formatRatio(group.current_ratio)}{" -> "}{formatRatio(group.proposed_ratio)}</TableCell><TableCell><div className="flex flex-wrap gap-1">{group.channels.map((channel) => <Badge key={channel.id} variant="outline" className={healthClass(channel.health_state)} title={channel.health_reason}>{channel.name} · {healthText[channel.health_state] || channel.health_state} · {percent(channel.share, 0)} · W{channel.weight}</Badge>)}</div></TableCell><TableCell className={group.passed ? "text-success" : "text-danger"}>{percent(group.worst_margin)}</TableCell></TableRow>)}
          </TableBody></Table></div>
        </TabsContent>
        <TabsContent value="executions" className="mt-3">
          <div className="overflow-x-auto rounded-md border border-border"><Table><TableHeader><TableRow><TableHead>执行</TableHead><TableHead>计划</TableHead><TableHead>状态</TableHead><TableHead>补偿</TableHead><TableHead>时间</TableHead></TableRow></TableHeader><TableBody>
            {executionRows.length === 0 ? <TableRow><TableCell colSpan={5} className="h-28 text-center text-muted-foreground">暂无执行记录</TableCell></TableRow> : executionRows.map((run: StrategyExecution) => <TableRow key={run.id}><TableCell className="font-medium">#{run.id}</TableCell><TableCell>#{run.plan_id}</TableCell><TableCell><StatusBadge status={run.status} /></TableCell><TableCell>{run.compensation_state || "-"}</TableCell><TableCell>{dateTime(run.started_at)}</TableCell></TableRow>)}
          </TableBody></Table></div>
        </TabsContent>
      </Tabs>

      <Sheet open={Boolean(selected)} onOpenChange={(open) => { if (!open) setSelected(null) }}>
        <SheetContent className="w-full overflow-y-auto sm:max-w-2xl">
          <SheetHeader><SheetTitle>推荐计划 {selected ? `#${selected.id}` : ""}</SheetTitle><SheetDescription>{selected ? `${dateTime(selected.observation_at)} · ${selected.confidence} 可信度` : ""}</SheetDescription></SheetHeader>
          {detailLoading ? <div className="flex flex-1 items-center justify-center"><Loader2 className="animate-spin" /></div> : selected ? <div className="space-y-5 px-4 pb-4">
            <div className="flex items-center justify-between rounded-md border border-border px-3 py-2"><StatusBadge status={selected.status} /><div className="text-right"><p className="text-sm font-semibold">{percent(selected.expected_margin)}</p><p className="text-xs text-muted-foreground">最差 {percent(selected.worst_margin)}</p></div></div>
            {selected.blocked_reason ? <div className="flex gap-2 rounded-md border border-warning/30 bg-warning/10 p-3 text-sm text-warning"><AlertTriangle className="mt-0.5 size-4 shrink-0" />{selected.blocked_reason}</div> : null}
            <section>
              <h3 className="mb-2 text-sm font-semibold">动作</h3>
              <div className="divide-y divide-border rounded-md border border-border">
                {selected.actions.length === 0 ? <p className="p-4 text-sm text-muted-foreground">无需变更</p> : selected.actions.map((action) => (
                  <div key={action.id} className="flex items-start justify-between gap-3 p-3">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <p className="text-sm font-medium">{actionLabel(action)}</p>
                        <StatusBadge status={action.status || "pending"} />
                        <Badge variant="outline">L{action.risk_level}</Badge>
                        {action.auto_eligible ? <Badge variant="outline" className="border-success/30 text-success">可自动</Badge> : null}
                      </div>
                      <p className="mt-1 text-xs text-muted-foreground">{action.scope_type} · {action.scope_id}</p>
                      <p className="mt-1 text-sm tabular-nums">{actionChange(action)}</p>
                      {routingChangeDetails(action).length > 0 ? <div className="mt-2 space-y-1 border-l-2 border-border pl-2">{routingChangeDetails(action).map((change) => <p key={change.id} className="text-xs"><span className="text-muted-foreground">{change.name}</span><span className="ml-2 font-mono tabular-nums">{change.changes}</span></p>)}</div> : null}
                      {action.blocked_reason ? <p className="mt-1 text-xs text-danger">{action.blocked_reason}</p> : null}
                    </div>
                    {canExecuteAction(selected, action) ? (
                      <Button size="sm" variant="outline" disabled={executingActionId !== null} onClick={() => void executeAction(selected, action)}>
                        {executingActionId === action.id ? <Loader2 className="animate-spin" /> : <Play />}
                        执行
                      </Button>
                    ) : action.blocked_reason ? <ShieldAlert className="size-4 shrink-0 text-danger" /> : <Check className="size-4 shrink-0 text-success" />}
                  </div>
                ))}
              </div>
            </section>
            <section><h3 className="mb-2 text-sm font-semibold">压力场景</h3><div className="overflow-x-auto rounded-md border border-border"><Table><TableHeader><TableRow><TableHead>分组</TableHead><TableHead>场景</TableHead><TableHead>毛利率</TableHead><TableHead>结果</TableHead></TableRow></TableHeader><TableBody>{selected.scenarios.map((scenario) => <TableRow key={scenario.id}><TableCell>{scenario.scope_id}</TableCell><TableCell>{scenario.scenario_code}</TableCell><TableCell>{percent(scenario.margin)}</TableCell><TableCell>{scenario.passed ? <Check className="size-4 text-success" /> : <X className="size-4 text-danger" />}</TableCell></TableRow>)}</TableBody></Table></div></section>
          </div> : null}
          {selected ? <SheetFooter className="border-t border-border"><div className="flex flex-wrap justify-end gap-2">{["ready", "approval_required"].includes(selected.status) ? <Button variant="outline" onClick={() => void approve(selected)}><Check />批准</Button> : null}{["ready", "approved", "approval_required", "partially_applied", "failed", "compensated"].includes(selected.status) && selected.actions.some((action) => canExecuteAction(selected, action)) ? <Button onClick={() => void execute(selected)}><Play />执行全部剩余动作</Button> : null}{!["applied", "executing", "rejected", "partially_applied"].includes(selected.status) ? <Button variant="ghost" className="text-danger" onClick={() => void reject(selected)}><X />拒绝</Button> : null}</div></SheetFooter> : null}
        </SheetContent>
      </Sheet>
      <PolicySheet policy={policy} open={policyOpen} onOpenChange={setPolicyOpen} onSaved={refreshAll} />
      {dialog}
    </div>
  )
}
