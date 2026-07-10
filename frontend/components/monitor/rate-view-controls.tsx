"use client"

import { SlidersHorizontal } from "lucide-react"
import { Button } from "@/components/ui/button"
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu"
import { ToggleGroup, ToggleGroupItem } from "@/components/ui/toggle-group"
import type { RateScope } from "@/lib/api-types"

export type RateChangeField =
  | "absolute_time"
  | "relative_time"
  | "initial_ratio"
  | "current_ratio"
  | "change_value"
  | "upstream_name"
  | "upstream_group"
  | "downstream_channels"
  | "downstream_channel_groups"

export const defaultRateChangeFields: RateChangeField[] = [
  "relative_time",
  "change_value",
  "current_ratio",
  "upstream_group",
  "downstream_channels",
]

const fieldLabels: Record<RateChangeField, string> = {
  absolute_time: "绝对时间",
  relative_time: "相对时间",
  initial_ratio: "初始值",
  current_ratio: "当前值",
  change_value: "变化值",
  upstream_name: "上游名",
  upstream_group: "上游分组名",
  downstream_channels: "下游渠道名",
  downstream_channel_groups: "下游渠道分组",
}

export function RateScopeControl({
  value,
  onValueChange,
}: {
  value: RateScope
  onValueChange: (value: RateScope) => void
}) {
  return (
    <ToggleGroup
      type="single"
      variant="outline"
      size="sm"
      value={value}
      onValueChange={(next) => {
        if (next) onValueChange(next as RateScope)
      }}
      aria-label="倍率分组范围"
      className="max-w-full"
    >
      <ToggleGroupItem value="all" className="h-7 px-2 text-[11px]">全部</ToggleGroupItem>
      <ToggleGroupItem value="with_key" className="h-7 px-2 text-[11px]">有密钥</ToggleGroupItem>
      <ToggleGroupItem value="bound" className="h-7 px-2 text-[11px]">已绑定下游</ToggleGroupItem>
    </ToggleGroup>
  )
}

export function RateChangeFieldMenu({
  value,
  onChange,
}: {
  value: RateChangeField[]
  onChange: (value: RateChangeField[]) => void
}) {
  const selected = new Set(value)
  function toggle(field: RateChangeField, checked: boolean) {
    const next = new Set(value)
    if (checked) next.add(field)
    else next.delete(field)
    if (next.size > 0) onChange(Array.from(next))
  }

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button
          type="button"
          size="icon-sm"
          variant="ghost"
          aria-label="配置倍率变动显示字段"
          title="显示字段"
        >
          <SlidersHorizontal className="size-3.5" />
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end" className="w-48">
        <DropdownMenuLabel className="text-xs">显示字段</DropdownMenuLabel>
        <DropdownMenuSeparator />
        {(Object.keys(fieldLabels) as RateChangeField[]).map((field) => (
          <DropdownMenuCheckboxItem
            key={field}
            checked={selected.has(field)}
            onCheckedChange={(checked) => toggle(field, checked === true)}
            onSelect={(event) => event.preventDefault()}
            className="text-xs"
          >
            {fieldLabels[field]}
          </DropdownMenuCheckboxItem>
        ))}
        <DropdownMenuSeparator />
        <Button
          type="button"
          variant="ghost"
          size="sm"
          className="h-7 w-full justify-start px-2 text-xs"
          onClick={() => onChange(defaultRateChangeFields)}
        >
          恢复默认
        </Button>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}
