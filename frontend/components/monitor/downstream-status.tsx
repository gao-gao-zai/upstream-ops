"use client"

import { CheckCircle2, CircleOff, Network, Settings2, XCircle } from "lucide-react"
import { useNavigate } from "react-router-dom"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { useDownstream } from "@/lib/queries"
import { relativeTime } from "@/lib/format"
import { cn } from "@/lib/utils"

export function DownstreamStatus() {
  const navigate = useNavigate()
  const downstream = useDownstream()
  const item = downstream.data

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
    <Card className="flex min-h-16 flex-col gap-3 border border-border px-4 py-3 shadow-none sm:flex-row sm:items-center sm:justify-between">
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
      <Button type="button" variant="outline" size="sm" className="self-end sm:self-auto" onClick={() => navigate("/downstream")}>
        <Settings2 className="size-3.5" />
        {item ? "管理下游" : "添加下游"}
      </Button>
    </Card>
  )
}
