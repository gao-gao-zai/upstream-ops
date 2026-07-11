"use client"

import { useEffect, useState } from "react"
import { ArrowDownRight, ArrowUpRight } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { ScrollArea } from "@/components/ui/scroll-area"
import { apiFetch } from "@/lib/api"
import type { RateChangeLog, RateChangeLogPage, RateScope } from "@/lib/api-types"
import { absoluteTime, channelTypeLabel, formatRatio, ratioDelta, relativeTime } from "@/lib/format"
import { useRateChanges } from "@/lib/queries"
import { cn } from "@/lib/utils"
import {
  defaultRateChangeFields,
  RateChangeFieldMenu,
  RateScopeControl,
  type RateChangeField,
} from "@/components/monitor/rate-view-controls"

const DIALOG_SIZE = 20

export function MultiplierChanges() {
  const [scope, setScope] = useState<RateScope>(() => {
    if (typeof window === "undefined") return "all"
    const saved = window.localStorage.getItem("rate-changes.scope")
    return saved === "with_key" || saved === "bound" ? saved : "all"
  })
  const [fields, setFields] = useState<RateChangeField[]>(() => {
    if (typeof window === "undefined") return defaultRateChangeFields
    try {
      const saved = JSON.parse(window.localStorage.getItem("rate-changes.fields.v1") ?? "null")
      return Array.isArray(saved) && saved.length > 0 ? saved : defaultRateChangeFields
    } catch {
      return defaultRateChangeFields
    }
  })
  const [detailOpen, setDetailOpen] = useState(false)
  const [page, setPage] = useState(1)
  const [feed, setFeed] = useState<RateChangeLog[]>([])
  const [feedMeta, setFeedMeta] = useState<{ total: number; pages: number }>({
    total: 0,
    pages: 1,
  })
  const [feedLoading, setFeedLoading] = useState(false)
  const [feedError, setFeedError] = useState<string | null>(null)

  const preview = useRateChanges(1, 10, undefined, scope)
  const items = preview.data?.items ?? []

  useEffect(() => {
    window.localStorage.setItem("rate-changes.scope", scope)
  }, [scope])

  useEffect(() => {
    window.localStorage.setItem("rate-changes.fields.v1", JSON.stringify(fields))
  }, [fields])

  useEffect(() => {
    if (!detailOpen) return
    setFeed([])
    setFeedMeta({ total: 0, pages: 1 })
    setPage(1)
  }, [detailOpen, scope])

  function loadNextPage() {
    if (feedLoading || page >= feedMeta.pages) return
    setPage((prev) => prev + 1)
  }

  useEffect(() => {
    if (!detailOpen) return
    let cancelled = false
    setFeedLoading(true)
    setFeedError(null)
    apiFetch<RateChangeLogPage>(`/rate-changes?page=${page}&page_size=${DIALOG_SIZE}&scope=${scope}`)
      .then((res) => {
        if (cancelled) return
        const next = Array.isArray(res?.items) ? res.items : []
        setFeed((prev) => (page === 1 ? next : [...prev, ...next]))
        setFeedMeta({
          total: res?.total ?? 0,
          pages: Math.max(1, res?.pages ?? 1),
        })
      })
      .catch((e) => {
        if (cancelled) return
        const err = e as Error
        setFeedError(err.message || "加载倍率变动记录失败")
      })
      .finally(() => {
        if (!cancelled) setFeedLoading(false)
      })
    return () => {
      cancelled = true
    }
  }, [detailOpen, page, scope])

  function openDetail() {
    setFeed([])
    setFeedMeta({ total: items.length, pages: 1 })
    setFeedError(null)
    setPage(1)
    setDetailOpen(true)
  }

  return (
    <>
      <Card className="min-h-0 overflow-hidden border border-border shadow-none lg:h-100">
        <CardHeader className="flex shrink-0 flex-col gap-2 px-4 pb-2 sm:px-6">
          <div className="flex w-full items-center justify-between gap-2">
          <CardTitle className="text-base font-semibold">{"最近倍率变动"}</CardTitle>
          <div className="flex items-center gap-3">
            <span className="text-xs text-muted-foreground">{items.length > 0 ? `${items.length} 条` : ""}</span>
            <RateChangeFieldMenu value={fields} onChange={setFields} />
            <Button size="sm" variant="ghost" className="h-7 px-2 text-xs" onClick={openDetail}>
              {"查看更多"}
            </Button>
          </div>
          </div>
          <RateScopeControl value={scope} onValueChange={setScope} />
        </CardHeader>
        <CardContent className="min-h-0 flex-1 px-0">
          {preview.loading ? (
            <p className="px-6 py-6 text-xs text-muted-foreground">{"加载中…"}</p>
          ) : items.length === 0 ? (
            <p className="px-6 py-6 text-xs text-muted-foreground">{"暂无倍率变动记录"}</p>
          ) : (
            <ScrollArea type="hover" className="max-h-80 lg:h-full lg:max-h-none">
              <ul className="divide-y divide-border">
                {items.map((item) => (
                  <MultiplierChangeRow key={item.id} item={item} fields={fields} />
                ))}
              </ul>
            </ScrollArea>
          )}
        </CardContent>
      </Card>

      <Dialog open={detailOpen} onOpenChange={setDetailOpen}>
        <DialogContent className="max-h-[85vh] overflow-hidden sm:max-w-3xl">
          <DialogHeader>
            <div className="flex items-center justify-between gap-2">
              <DialogTitle>{"最近倍率变动"}</DialogTitle>
              <RateChangeFieldMenu value={fields} onChange={setFields} />
            </div>
          </DialogHeader>
          <RateScopeControl value={scope} onValueChange={setScope} />
          <div
            className="max-h-[60vh] overflow-y-auto rounded-md border border-border"
            onScroll={(e) => {
              const target = e.currentTarget
              if (target.scrollTop + target.clientHeight >= target.scrollHeight - 32) {
                loadNextPage()
              }
            }}
          >
            <ul className="divide-y divide-border">
              {feed.map((item) => (
                <MultiplierChangeRow key={item.id} item={item} fields={fields} compact />
              ))}
              {feedLoading && feed.length === 0 ? (
                <li className="px-4 py-6 text-sm text-muted-foreground">{"加载中…"}</li>
              ) : null}
              {!feedLoading && feed.length === 0 ? (
                <li className="px-4 py-6 text-sm text-muted-foreground">{"暂无倍率变动记录"}</li>
              ) : null}
              {feedLoading && feed.length > 0 ? (
                <li className="px-4 py-3 text-xs text-muted-foreground">{"加载更多中…"}</li>
              ) : null}
            </ul>
          </div>
          {feedError ? <p className="text-sm text-danger">{feedError}</p> : null}
          <div className="flex items-center justify-between">
            <span className="text-xs text-muted-foreground">
              {feedMeta.total > 0 ? `已加载 ${feed.length} / ${feedMeta.total} 条` : ""}
            </span>
            <Button
              variant="outline"
              size="sm"
              disabled={feedLoading || page >= feedMeta.pages}
              onClick={loadNextPage}
            >
              {feedLoading && page > 1 ? "加载中…" : "查看更多"}
            </Button>
          </div>
        </DialogContent>
      </Dialog>
    </>
  )
}

function MultiplierChangeRow({
  item,
  fields,
  compact = false,
}: {
  item: RateChangeLog
  fields: RateChangeField[]
  compact?: boolean
}) {
  const delta = ratioDelta(item.old_ratio, item.new_ratio)
  const isUp = delta.direction === "up"
  const visible = new Set(fields)
  const showTime = visible.has("relative_time") || visible.has("absolute_time")
  const downstreamGroups = Array.from(new Set((item.bindings ?? []).flatMap((binding) => binding.groups)))

  return (
    <li className={cn("flex items-start gap-2.5 sm:gap-3", compact ? "px-4 py-3" : "px-4 py-3.5 sm:px-6")}>
      <div className="flex flex-col items-center gap-0.5 pt-1">
        <span className={cn("size-2 rounded-full", isUp ? "bg-danger" : "bg-success")} />
      </div>
      {showTime ? (
        <div className="w-24 shrink-0 text-[11px] leading-relaxed text-muted-foreground sm:text-xs">
          {visible.has("relative_time") ? <p>{relativeTime(item.changed_at)}</p> : null}
          {visible.has("absolute_time") ? <p className="whitespace-normal">{absoluteTime(item.changed_at)}</p> : null}
        </div>
      ) : null}

      <div className="min-w-0 flex-1">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          {visible.has("upstream_group") ? (
            <span className="truncate text-sm font-semibold text-foreground">{item.model_name}</span>
          ) : null}
          {visible.has("upstream_name") ? (
            <span
              className={cn(
                "inline-flex items-center rounded-md px-1.5 py-0.5 text-[10px] font-medium ring-1 ring-inset",
                item.upstream_type === "newapi"
                  ? "bg-brand/10 text-brand ring-brand/20"
                  : "bg-foreground/5 text-foreground ring-border",
              )}
            >
              {item.upstream_name || `#${item.channel_id}`}
              {item.upstream_type ? <span className="ml-1 opacity-60">{channelTypeLabel(item.upstream_type)}</span> : null}
            </span>
          ) : null}
        </div>
        {visible.has("downstream_channels") ? (
          <div className="mt-1 flex flex-wrap gap-1">
            {(item.bindings ?? []).length > 0 ? (item.bindings ?? []).map((binding) => (
              <span key={binding.downstream_channel_id} className="rounded bg-muted px-1.5 py-0.5 text-[11px] text-muted-foreground">
                {binding.downstream_channel_name}
              </span>
            )) : <span className="text-[11px] text-muted-foreground">未绑定下游</span>}
          </div>
        ) : null}
        {visible.has("downstream_channel_groups") ? (
          <div className="mt-1 flex flex-wrap gap-1 text-[11px] text-muted-foreground">
            {downstreamGroups.length > 0 ? downstreamGroups.map((group) => (
              <span key={group} className="rounded border border-border px-1.5 py-0.5">{group}</span>
            )) : <span>无下游分组</span>}
          </div>
        ) : null}
        {visible.has("initial_ratio") || visible.has("current_ratio") ? (
          <div className="mt-1.5 flex flex-wrap gap-x-4 gap-y-1 text-xs tabular-nums">
            {visible.has("initial_ratio") ? (
              <span><span className="text-muted-foreground">初始 </span>{formatRatio(item.initial_ratio)}</span>
            ) : null}
            {visible.has("current_ratio") ? (
              <span><span className="text-muted-foreground">当前 </span><span className="font-medium text-primary">{formatRatio(item.current_ratio)}</span></span>
            ) : null}
          </div>
        ) : null}
      </div>

      {visible.has("change_value") ? <div className="shrink-0 pt-0.5">
        <span
          className={cn(
            "inline-flex items-center gap-0.5 rounded-md px-2 py-1 text-xs font-semibold",
            isUp ? "bg-danger/10 text-danger" : "bg-success/10 text-success",
          )}
          title={`${formatRatio(item.old_ratio)} → ${formatRatio(item.new_ratio)}`}
        >
          {isUp ? <ArrowUpRight className="size-3" /> : <ArrowDownRight className="size-3" />}
          {delta.pct}
        </span>
      </div> : null}
    </li>
  )
}
