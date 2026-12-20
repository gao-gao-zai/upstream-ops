"use client"

import { useEffect, useMemo, useState } from "react"
import { AlertCircle, ChevronLeft, ChevronRight, CircleDot, Radio, RefreshCw, Search } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { apiFetch, captureRequestSession, notifyUnauthorized } from "@/lib/api"
import type { DomainEvent, DomainEventPage, EventSeverity } from "@/lib/api-types"
import { dateTime, relativeTime } from "@/lib/format"
import { nativeFetch } from "@/lib/native-auth"
import { cn } from "@/lib/utils"

const severityText: Record<EventSeverity, string> = {
  info: "信息",
  warning: "警告",
  error: "错误",
  critical: "严重",
}

function severityClass(severity: EventSeverity) {
  if (severity === "critical" || severity === "error") return "border-danger/30 bg-danger/10 text-danger"
  if (severity === "warning") return "border-warning/30 bg-warning/10 text-warning"
  return "border-border bg-muted text-muted-foreground"
}

export default function EventsPage() {
  const [page, setPage] = useState(1)
  const [data, setData] = useState<DomainEventPage | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [selected, setSelected] = useState<DomainEvent | null>(null)
  const [searchInput, setSearchInput] = useState("")
  const [search, setSearch] = useState("")
  const [source, setSource] = useState("all")
  const [severity, setSeverity] = useState("all")
  const [live, setLive] = useState(false)

  const path = useMemo(() => {
    const query = new URLSearchParams({ page: String(page), page_size: "50" })
    if (search) query.set("search", search)
    if (source !== "all") query.set("source", source)
    if (severity !== "all") query.set("severity", severity)
    return `/events?${query.toString()}`
  }, [page, search, source, severity])

  async function load(silent = false) {
    if (!silent) setLoading(true)
    setError(null)
    try {
      setData(await apiFetch<DomainEventPage>(path))
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : "读取事件失败")
    } finally {
      if (!silent) setLoading(false)
    }
  }

  useEffect(() => {
    void load()
  }, [path])

  useEffect(() => {
    if (!live) return
    const controller = new AbortController()
    const isCurrent = captureRequestSession(controller.signal)
    const headers = new Headers({ Accept: "text/event-stream" })
    nativeFetch(`${import.meta.env.BASE_URL}api/events/stream`, {
      headers,
      signal: controller.signal,
      credentials: "same-origin",
    })
      .then(async (response) => {
        if (response.status === 401 && isCurrent()) notifyUnauthorized()
        if (!response.ok || !response.body) throw new Error(`HTTP ${response.status}`)
        const reader = response.body.getReader()
        const decoder = new TextDecoder()
        let buffer = ""
        while (true) {
          const result = await reader.read()
          if (result.done) break
          buffer += decoder.decode(result.value, { stream: true })
          const frames = buffer.split("\n\n")
          buffer = frames.pop() ?? ""
          for (const frame of frames) {
            const line = frame.split("\n").find((value) => value.startsWith("data: "))
            if (!line) continue
            const event = JSON.parse(line.slice(6)) as DomainEvent
            setData((current) => {
              if (!current || page !== 1) return current
              const visible = (source === "all" || event.source === source)
                && (severity === "all" || event.severity === severity)
                && (!search || `${event.type} ${event.source} ${event.summary ?? ""} ${event.aggregate_id ?? ""}`.toLowerCase().includes(search.toLowerCase()))
              if (!visible || current.items.some((item) => item.id === event.id)) return current
              return {
                ...current,
                total: current.total + 1,
                items: [event, ...current.items].slice(0, current.page_size),
              }
            })
          }
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setLive(false)
      })
    return () => controller.abort()
  }, [live, page, search, source, severity])

  const sources = ["all", "system", "security", "scheduler", "monitor", "channel", "downstream", "strategy", "margin"]

  return (
    <section className="space-y-4">
      <header className="flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <div className="flex items-center gap-2">
            <Radio className="size-5" />
            <h1 className="text-lg font-semibold text-foreground">事件中心</h1>
          </div>
          <p className="mt-1 text-xs text-muted-foreground">
            内部领域事件、运行状态和安全审计预览。普通用户业务界面不会主动展示这些事件。
          </p>
        </div>
        <div className="flex gap-2">
          <Button variant={live ? "default" : "outline"} size="sm" onClick={() => setLive((value) => !value)}>
            <CircleDot className={cn("size-3.5", live && "animate-pulse")} />
            {live ? "实时接收中" : "实时预览"}
          </Button>
          <Button variant="outline" size="sm" onClick={() => void load()} disabled={loading}>
            <RefreshCw className={cn("size-3.5", loading && "animate-spin")} />
            刷新
          </Button>
        </div>
      </header>

      <div className="grid gap-2 rounded-lg border border-border bg-card p-3 sm:grid-cols-[minmax(220px,1fr)_160px_160px_auto]">
        <div className="flex gap-2">
          <Input
            value={searchInput}
            onChange={(event) => setSearchInput(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                setPage(1)
                setSearch(searchInput.trim())
              }
            }}
            placeholder="搜索类型、摘要、对象 ID"
          />
          <Button variant="outline" size="icon" onClick={() => { setPage(1); setSearch(searchInput.trim()) }}>
            <Search className="size-4" />
          </Button>
        </div>
        <Select value={source} onValueChange={(value) => { setPage(1); setSource(value) }}>
          <SelectTrigger><SelectValue placeholder="来源" /></SelectTrigger>
          <SelectContent>
            {sources.map((value) => <SelectItem key={value} value={value}>{value === "all" ? "全部来源" : value}</SelectItem>)}
          </SelectContent>
        </Select>
        <Select value={severity} onValueChange={(value) => { setPage(1); setSeverity(value) }}>
          <SelectTrigger><SelectValue placeholder="级别" /></SelectTrigger>
          <SelectContent>
            <SelectItem value="all">全部级别</SelectItem>
            <SelectItem value="info">信息</SelectItem>
            <SelectItem value="warning">警告</SelectItem>
            <SelectItem value="error">错误</SelectItem>
            <SelectItem value="critical">严重</SelectItem>
          </SelectContent>
        </Select>
        <div className="flex items-center justify-end text-xs text-muted-foreground">
          共 {data?.total ?? 0} 条
        </div>
      </div>

      <div className="overflow-hidden rounded-lg border border-border bg-card">
        {error ? <div className="border-b border-danger/20 bg-danger/5 px-3 py-2 text-sm text-danger">{error}</div> : null}
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>时间</TableHead>
              <TableHead>级别</TableHead>
              <TableHead>事件类型</TableHead>
              <TableHead>来源</TableHead>
              <TableHead>对象</TableHead>
              <TableHead>摘要</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {loading && !data ? (
              <TableRow><TableCell colSpan={6} className="h-32 text-center text-muted-foreground">加载事件中…</TableCell></TableRow>
            ) : data?.items.length ? data.items.map((event) => (
              <TableRow key={event.id} className="cursor-pointer" onClick={() => setSelected(event)}>
                <TableCell title={dateTime(event.occurred_at)}>
                  <div>{relativeTime(event.occurred_at)}</div>
                  <div className="text-[11px] text-muted-foreground">{dateTime(event.occurred_at)}</div>
                </TableCell>
                <TableCell><Badge variant="outline" className={severityClass(event.severity)}>{severityText[event.severity]}</Badge></TableCell>
                <TableCell className="font-mono text-xs">{event.type}</TableCell>
                <TableCell>{event.source}</TableCell>
                <TableCell className="max-w-48 truncate">{event.aggregate_type ? `${event.aggregate_type}/${event.aggregate_id || "-"}` : "—"}</TableCell>
                <TableCell className="max-w-md truncate">{event.summary || "—"}</TableCell>
              </TableRow>
            )) : (
              <TableRow>
                <TableCell colSpan={6} className="h-32 text-center text-muted-foreground">
                  <AlertCircle className="mx-auto mb-2 size-5" />
                  暂无匹配事件
                </TableCell>
              </TableRow>
            )}
          </TableBody>
        </Table>
        <div className="flex items-center justify-between border-t border-border px-3 py-2">
          <span className="text-xs text-muted-foreground">第 {data?.page ?? page} / {data?.pages ?? 1} 页</span>
          <div className="flex gap-1">
            <Button variant="outline" size="icon" disabled={page <= 1} onClick={() => setPage((value) => value - 1)}><ChevronLeft className="size-4" /></Button>
            <Button variant="outline" size="icon" disabled={page >= (data?.pages ?? 1)} onClick={() => setPage((value) => value + 1)}><ChevronRight className="size-4" /></Button>
          </div>
        </div>
      </div>

      <Dialog open={Boolean(selected)} onOpenChange={(open) => { if (!open) setSelected(null) }}>
        <DialogContent className="sm:max-w-3xl">
          <DialogHeader>
            <DialogTitle className="font-mono text-base">{selected?.type}</DialogTitle>
            <DialogDescription>{selected?.summary || "事件详情"}</DialogDescription>
          </DialogHeader>
          {selected ? (
            <div className="space-y-4 text-sm">
              <dl className="grid gap-3 rounded-md border border-border p-3 sm:grid-cols-2">
                <div><dt className="text-xs text-muted-foreground">事件 ID</dt><dd className="break-all font-mono text-xs">{selected.id}</dd></div>
                <div><dt className="text-xs text-muted-foreground">发生时间</dt><dd>{dateTime(selected.occurred_at)}</dd></div>
                <div><dt className="text-xs text-muted-foreground">来源 / 级别 / 可见性</dt><dd>{selected.source} / {selected.severity} / {selected.visibility}</dd></div>
                <div><dt className="text-xs text-muted-foreground">聚合对象</dt><dd>{selected.aggregate_type ? `${selected.aggregate_type}/${selected.aggregate_id || "-"}` : "—"}</dd></div>
                <div><dt className="text-xs text-muted-foreground">Actor</dt><dd>{selected.actor?.id || "—"} {selected.actor?.ip ? `(${selected.actor.ip})` : ""}</dd></div>
                <div><dt className="text-xs text-muted-foreground">Trace / Correlation</dt><dd className="break-all font-mono text-xs">{selected.trace_id || "—"}<br />{selected.correlation_id || "—"}</dd></div>
              </dl>
              <div>
                <p className="mb-2 text-xs font-medium text-muted-foreground">Data</p>
                <pre className="max-h-96 overflow-auto rounded-md border border-border bg-muted/40 p-3 font-mono text-xs whitespace-pre-wrap break-words">
                  {JSON.stringify(selected.data ?? {}, null, 2)}
                </pre>
              </div>
            </div>
          ) : null}
        </DialogContent>
      </Dialog>
    </section>
  )
}
