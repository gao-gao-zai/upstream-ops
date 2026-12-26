import { AlertTriangle, CheckCircle2, Clock3, HelpCircle } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import type { MarginQuality } from "@/lib/api-types"
import { cn } from "@/lib/utils"

const labels: Record<MarginQuality, string> = {
  exact: "精确",
  cost_only_exact: "已对账 · 仅成本",
  estimated: "估算",
  backfilled_estimate: "回填估算",
  incomplete: "数据不完整",
  unavailable: "不可核算",
}

export function MarginQualityBadge({ quality, pending, className }: { quality: MarginQuality; pending?: boolean; className?: string }) {
  if (pending) {
    return <Badge variant="outline" className={cn("border-warning/25 bg-warning/10 text-warning", className)}><Clock3 />未结算</Badge>
  }
  const verified = quality === "exact" || quality === "cost_only_exact"
  const Icon = verified ? CheckCircle2 : quality === "unavailable" ? HelpCircle : AlertTriangle
  return (
    <Badge
      variant="outline"
      className={cn(
        verified && "border-success/25 bg-success/10 text-success",
        (quality === "estimated" || quality === "backfilled_estimate") && "border-warning/25 bg-warning/10 text-warning",
        quality === "incomplete" && "border-danger/25 bg-danger/10 text-danger",
        quality === "unavailable" && "bg-muted text-muted-foreground",
        className,
      )}
    >
      <Icon />{labels[quality]}
    </Badge>
  )
}
