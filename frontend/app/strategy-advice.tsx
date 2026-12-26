"use client"

import { useEffect, useState } from "react"
import { Badge } from "@/components/ui/badge"
import { Input } from "@/components/ui/input"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import type { StrategyPolicy, V2Advice } from "@/lib/api-types"
import { dateTime, percent, strategyRatio } from "@/lib/format"

const unavailable = {
  computing: "正在用新一轮评估数据计算建议，请稍后刷新页面。",
  changed: "策略、下游或计划基线已变化，等待下一轮评估。",
  expired: "上次建议已过期，等待下一轮评估。",
  busy: "上一轮仍在计算。本轮已跳过，等待下一轮评估。",
  capacity_limit: "输入规模超过建议计算上限，本轮未生成建议。",
  unavailable: "本轮建议不可用，等待下一轮评估。",
}

export function StrategyAdvice({ advice, policy, labels, error }: {
  advice?: V2Advice
  policy: Pick<StrategyPolicy, "version" | "ratio_precision" | "enabled"> | null
  labels: Record<string, string>
  error: boolean
}) {
  const [filter, setFilter] = useState("")
  const [expiredAt, setExpiredAt] = useState<number>()
  const deadline = Date.parse(advice?.valid_until ?? "")
  useEffect(() => {
    if (!Number.isFinite(deadline)) return
    const timer = window.setTimeout(() => setExpiredAt(deadline), Math.max(0, deadline - Date.now()))
    return () => window.clearTimeout(timer)
  }, [deadline])

  function unavailableReason() {
    if (error) return "策略概览读取失败，已隐藏缓存建议。"
    if (!policy) return "正在读取策略概览…"
    if (!policy.enabled) return "策略已停用，暂无建议。"
    if (!advice) return "尚无本轮 V2 建议。服务重启后需等待下一次评估，历史计划不会补算。"
    if (advice.status !== "ready") return unavailable[advice.status] ?? unavailable.unavailable
    if (policy.version !== advice.policy_version) return unavailable.changed
    if (!Number.isFinite(deadline) || deadline <= Date.now() || deadline === expiredAt) return unavailable.expired
    return ""
  }

  const reason = unavailableReason()
  const rows = advice?.groups ?? []
  const shown = rows.filter((row) => row.group.toLowerCase().includes(filter.trim().toLowerCase()))
  const ratio = (n?: number) => strategyRatio(n, policy?.ratio_precision)
  return (
    <section aria-label="V2 分组建议" className="space-y-3">
      <div className="space-y-1">
        <div className="flex items-center gap-2"><h2 className="text-sm font-medium">V2 双路建议</h2><Badge variant="outline">只读</Badge></div>
        <p className="text-xs text-muted-foreground">复用评估时的渠道、成本和健康记录，不生成动作，不改变现有自动策略。接管容量、共享额度和请求过滤仍需人工核实。</p>
      </div>
      {reason || !advice ? <p role="status" className="rounded-md border p-4 text-sm text-muted-foreground">{reason}</p> : (
        <>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <p className="text-xs text-muted-foreground">观测于 {dateTime(advice.observed_at)} · 策略 v{advice.policy_version} · 关联计划 #{advice.plan_id} · {dateTime(advice.valid_until)} 到期</p>
            <Input className="h-8 w-full sm:w-52" type="search" aria-label="筛选建议分组" placeholder={`搜索 ${rows.length} 个分组`} value={filter} onChange={(event) => setFilter(event.target.value)} />
          </div>
          {advice.execution_since_observation && <p className="text-xs text-warning">观测后已有策略执行或正在执行。下方显示执行前的推演，当前配置可能已变化。</p>}
          {Boolean(advice.omitted_groups) && <p className="text-xs text-warning">受容量或数据格式限制，另有 {advice.omitted_groups} 个分组未显示。</p>}
          <div className="overflow-hidden rounded-md border">
            <Table className="min-w-[830px]">
              <TableHeader><TableRow>
                <TableHead>分组 / 观测主路</TableHead><TableHead>V2 判断</TableHead><TableHead>建议双路 / 权重</TableHead>
                <TableHead>观测倍率 → 建议倍率</TableHead><TableHead>基线 → 预计毛利</TableHead><TableHead>最差毛利</TableHead>
              </TableRow></TableHeader>
              <TableBody>
                {shown.length === 0 && <TableRow><TableCell colSpan={6} className="h-24 text-center text-muted-foreground">{rows.length ? "未找到匹配分组" : "本轮没有可显示的分组"}</TableCell></TableRow>}
                {shown.map((row) => {
                  const proposal = row.decision_kind === "blocked" ? undefined : row.proposal
                  return (
                    <TableRow key={row.group}>
                      <TableCell className="max-w-56 whitespace-normal break-all">
                        <p className="font-medium">{row.group}</p>
                        <p className="text-xs text-muted-foreground">{row.current_primary?.map((id) => `#${id}`).join(" · ") || "无启用主路"}</p>
                        {row.live_v2 && <Badge variant="outline">已由 V2 接管</Badge>}
                      </TableCell>
                      <TableCell>
                        <p className={proposal ? "font-medium" : "text-warning"}>{proposal ? labels[row.decision_kind] ?? row.decision_kind : "暂不建议调整"}</p>
                        {proposal && <p className="text-xs text-muted-foreground">已检查 {proposal.pairs_checked} 对{!proposal.search_complete && " · 未穷尽"}</p>}
                      </TableCell>
                      {!proposal ? <TableCell colSpan={4} className="whitespace-normal text-sm text-muted-foreground">{row.blocked_reason || row.reason_code || "缺少完整的双路建议"}</TableCell> : (
                        <>
                          <TableCell>
                            <p className="tabular-nums">{proposal.channels.map((id, i) => `#${id} W${proposal.weights[i]}`).join(" · ")}</p>
                            <p className="text-xs text-muted-foreground">首路份额 {percent(proposal.first_share_range[0], 2)} – {percent(proposal.first_share_range[1], 2)}</p>
                            {!row.model_check && <p className="text-xs text-warning">仅按组推演，未验证逐模型覆盖</p>}
                          </TableCell>
                          <TableCell className="tabular-nums">{ratio(row.current_ratio)} → {ratio(proposal.ratio)}<p className="text-xs text-muted-foreground">保底 {ratio(proposal.minimum_ratio)}</p></TableCell>
                          <TableCell className="tabular-nums">{percent(row.current_margin)} → {percent(proposal.proposed_margin)}</TableCell>
                          <TableCell className="tabular-nums">{percent(proposal.worst_margin)}</TableCell>
                        </>
                      )}
                    </TableRow>
                  )
                })}
              </TableBody>
            </Table>
          </div>
        </>
      )}
    </section>
  )
}
