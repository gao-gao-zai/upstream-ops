"use client"

import { Fragment, useCallback, useEffect, useMemo, useState, type FormEvent } from "react"
import { useSearchParams } from "react-router-dom"
import { useTranslation } from "react-i18next"
import { rechargeI18n } from "@/lib/i18n"
import { configuredChannelGroups, invalidChannelGroups } from "@/lib/downstream-groups"
import {
  AlertTriangle,
  ArrowRight,
  ArrowUpDown,
  Check,
  CheckCircle2,
  Clock3,
  Filter,
  KeyRound,
  Link2,
  Loader2,
  PlugZap,
  RefreshCw,
  Save,
  Search,
  Settings2,
  SlidersHorizontal,
  Trash2,
  Unlink,
  XCircle,
} from "lucide-react"
import { toast } from "sonner"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { Textarea } from "@/components/ui/textarea"
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs"
import { DownstreamMarginAnalytics } from "@/components/downstream/margin-analytics"
import { NativeGroupRatioControl, NativeGroupRatioButton } from "@/components/downstream/native-group-ratio-control"
import { NativeChannelControl } from "@/components/downstream/native-channel-control"
import { NativeAssociationControl } from "@/components/downstream/native-association-control"
import { NativeRelayKeyControl } from "@/components/downstream/native-relay-key-control"
import { openNativeChannelEditor } from "@/lib/native-auth"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { apiFetch } from "@/lib/api"
import { useAuth } from "@/lib/auth-context"
import type {
  Downstream,
  DownstreamKeyOption,
  DownstreamKeyBinding,
  DownstreamKeyOptionsResponse,
  DownstreamProbeResult,
  DownstreamRemoteChannel,
  DownstreamChannelsWithOrphans,
  OrphanDownstreamBinding,
  TemporaryGroupRatio,
} from "@/lib/api-types"
import { absoluteTime, channelTypeLabel, formatRatio } from "@/lib/format"
import { cn } from "@/lib/utils"

interface FormState {
  name: string
  site_url: string
  user_id: string
  access_token: string
  enabled: boolean
  excluded_user_ids: string
  exclude_period_consumed: boolean
  exclude_total_balance: boolean
  exclude_total_consumed: boolean
  exclude_margin: boolean
}

const emptyForm: FormState = {
  name: "下游 NewAPI",
  site_url: "",
  user_id: "",
  access_token: "",
  enabled: true,
  excluded_user_ids: "",
  exclude_period_consumed: false,
  exclude_total_balance: false,
  exclude_total_consumed: false,
  exclude_margin: false,
}

type KeyStatusFilter = "all" | "active" | "abnormal"
type BindingSort = "name" | "price" | "priority"
type RatioOverrideMode = "until_change" | "always"
type TemporaryMarginMode = "never" | "negative" | "threshold"

function nativeAssociationLabel(reason: string) {
  const labels: Record<string, string> = {
    matched: "已自动关联",
    mixed: "多 Key 归属或倍率不同",
    pending: "待关联",
    unavailable: "关联比对暂不可用",
    no_active_keys: "没有有效 Key",
    duplicate_key: "存在重复 Key",
    inventory_missing: "缺少当前授权密钥库存",
    candidate_conflict: "上游归属候选冲突",
    masked_or_structured_key: "密钥遮盖或凭据格式未支持",
    unsupported_provider: "渠道类型暂不支持自动关联",
    cost_only_v1: "仅用于成本核对",
    cost_inventory_missing: "授权库存中没有与转发地址和凭据一致的账单来源",
    cost_candidate_conflict: "有多个可能的账单来源，无法确定归属",
    cost_endpoint_unverified: "无法核实实际转发地址",
    cost_credential_unverified: "无法确认唯一的转发凭据",
    cost_custom_headers: "自定义请求头影响凭据核对",
    cost_channel_inactive: "渠道未启用，暂停成本匹配",
    cost_binding_conflict: "已有绑定或倍率覆写与成本证据冲突",
    unknown_endpoint: "上游端点身份不明",
    credential_limit: "密钥数量或长度超出比对上限",
  }
  return labels[reason] ?? "待关联确认"
}

function keyOptionID(option: DownstreamKeyOption) {
  return `${option.upstream_channel_id}:${option.key.id}`
}

function keyStatusLabel(status: string) {
  switch (status) {
    case "active":
      return "启用"
    case "disabled":
      return "停用"
    case "expired":
      return "已过期"
    case "quota_exhausted":
      return "额度耗尽"
    case "unknown":
      return "未知"
    default:
      return status || "未知"
  }
}

function keyStatusClass(status: string) {
  switch (status) {
    case "active":
      return "bg-success/10 text-success border-success/20"
    case "disabled":
      return "bg-muted text-muted-foreground border-border"
    case "expired":
    case "quota_exhausted":
      return "bg-warning/10 text-warning border-warning/20"
    default:
      return "bg-muted text-muted-foreground border-border"
  }
}

function groupDisplay(option: DownstreamKeyOption) {
  return option.key.group_name || option.key.group || (option.key.group_id != null ? `#${option.key.group_id}` : "—")
}

function bindingUpstreamRatio(binding: DownstreamKeyBinding, options: DownstreamKeyOption[]) {
  return options.find((option) => (
    option.upstream_channel_id === binding.upstream_channel_id && option.key.id === binding.upstream_key_id
  ))?.key.group_ratio ?? binding.upstream_ratio ?? null
}

function bindingEffectiveRatio(binding: DownstreamKeyBinding, options: DownstreamKeyOption[]) {
  return binding.upstream_ratio_override ?? bindingUpstreamRatio(binding, options)
}

function bindingGroupDescription(binding: DownstreamKeyBinding, options: DownstreamKeyOption[]) {
  return options.find((option) => (
    option.upstream_channel_id === binding.upstream_channel_id && option.key.id === binding.upstream_key_id
  ))?.key.group_description || binding.upstream_group_description || ""
}

function channelStatusLabel(status: number) {
  return status === 1 ? "启用" : "停用"
}

function downstreamGroupName(group: string) {
  return group.trim() || "未分组"
}

function downstreamChannelGroups(channel: DownstreamRemoteChannel) {
  const groups: string[] = []
  const seen = new Set<string>()
  const add = (value?: string | null) => {
    const name = value?.trim()
    if (!name || seen.has(name)) return
    seen.add(name)
    groups.push(name)
  }

  for (const group of channel.groups ?? []) add(group)
  add(channel.group)
  return groups
}

function parseExcludedUserIDs(value: string) {
  const seen = new Set<string>()
  const ids: string[] = []
  for (const item of value.split(/[\s,，]+/)) {
    const id = item.trim()
    if (!id || seen.has(id)) continue
    seen.add(id)
    ids.push(id)
  }
  return ids
}

function dateTimeLocalValue(value?: string | null) {
  if (!value) return ""
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return ""
  const pad = (number: number) => String(number).padStart(2, "0")
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`
}

function temporaryMarginLabel(item: TemporaryGroupRatio) {
  if (item.margin_threshold == null) return "仅手动"
  if (item.margin_threshold === 0) return "利润率 < 0"
  return `利润率 < ${(item.margin_threshold * 100).toFixed(1)}%`
}

export default function DownstreamPage() {
  const { nativePartialScope, status } = useAuth()
  if (status === "loading") return <div className="flex h-40 items-center justify-center"><Loader2 className="animate-spin" /></div>
  if (nativePartialScope) return <div className="mx-auto w-full max-w-6xl space-y-3"><h1 className="text-lg font-semibold">渠道经营分析</h1><p className="text-xs text-muted-foreground">按当前授权的渠道范围汇总</p><DownstreamMarginAnalytics enabled readOnly /></div>
  return <ConfiguredDownstreamPage />
}

function ConfiguredDownstreamPage() {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const [searchParams, setSearchParams] = useSearchParams()
  const activeTab = searchParams.get("tab") || "analytics"
  const { confirm, dialog: confirmDialog } = useConfirm()
  const [item, setItem] = useState<Downstream | null>(null)
  const [form, setForm] = useState<FormState>(emptyForm)
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [testing, setTesting] = useState(false)
  const [channels, setChannels] = useState<DownstreamRemoteChannel[]>([])
  const [orphanBindings, setOrphanBindings] = useState<OrphanDownstreamBinding[]>([])
  const [cleaningBinding, setCleaningBinding] = useState<number | null>(null)
  const [keyOptions, setKeyOptions] = useState<DownstreamKeyOptionsResponse>({ items: [], errors: {} })
  const [channelsLoading, setChannelsLoading] = useState(false)
  const [keyOptionsLoading, setKeyOptionsLoading] = useState(false)
  const [selectorOpen, setSelectorOpen] = useState(false)
  const [selectedChannel, setSelectedChannel] = useState<DownstreamRemoteChannel | null>(null)
  const [selectedOptionID, setSelectedOptionID] = useState("")
  const [keySearch, setKeySearch] = useState("")
  const [keyStatus, setKeyStatus] = useState<KeyStatusFilter>("all")
  const [bindingSaving, setBindingSaving] = useState(false)
  const [statsSheetOpen, setStatsSheetOpen] = useState(false)
  const [bindingSort, setBindingSort] = useState<BindingSort>("name")
  const [ratioChannel, setRatioChannel] = useState<DownstreamRemoteChannel | null>(null)
  const [ratioOverride, setRatioOverride] = useState("")
  const [ratioOverrideMode, setRatioOverrideMode] = useState<RatioOverrideMode>("until_change")
  const [ratioSaving, setRatioSaving] = useState(false)
  const [temporaryRatios, setTemporaryRatios] = useState<TemporaryGroupRatio[]>([])
  const [temporaryGroup, setTemporaryGroup] = useState<string | null>(null)
  const [temporaryRatio, setTemporaryRatio] = useState("")
  const [temporaryMarginMode, setTemporaryMarginMode] = useState<TemporaryMarginMode>("never")
  const [temporaryMarginThreshold, setTemporaryMarginThreshold] = useState("")
  const [temporaryExpiryEnabled, setTemporaryExpiryEnabled] = useState(false)
  const [temporaryExpiresAt, setTemporaryExpiresAt] = useState("")
  const [temporarySaving, setTemporarySaving] = useState(false)
  const [pricingGroup, setPricingGroup] = useState<string | null>(null)
 const [nativeTemporaryGroup, setNativeTemporaryGroup] = useState<string | null>(null)
  const [controlChannel, setControlChannel] = useState<DownstreamRemoteChannel | null>(null)
  const [associationChannel, setAssociationChannel] = useState<DownstreamRemoteChannel | null>(null)
  const [relayKeyChannel, setRelayKeyChannel] = useState<DownstreamRemoteChannel | null>(null)

  async function load() {
    setLoading(true)
    try {
      const data = await apiFetch<Downstream | null>("/downstream")
      setItem(data)
      setForm(data ? {
        name: data.name,
        site_url: data.site_url,
        user_id: data.user_id,
        access_token: "",
        enabled: data.enabled,
        excluded_user_ids: (data.excluded_user_ids ?? []).join("\n"),
        exclude_period_consumed: data.exclude_period_consumed,
        exclude_total_balance: data.exclude_total_balance,
        exclude_total_consumed: data.exclude_total_consumed,
        exclude_margin: data.exclude_margin,
      } : emptyForm)
      if (!data?.enabled) {
        setChannels([])
        setOrphanBindings([])
        setKeyOptions({ items: [], errors: {} })
        setTemporaryRatios([])
      }
    } catch (error) {
      toast.error((error as Error).message || "加载下游配置失败")
    } finally {
      setLoading(false)
    }
  }

  const loadBindings = useCallback(async () => {
    setChannelsLoading(true)
    setKeyOptionsLoading(true)
    const channelsRequest = apiFetch<DownstreamChannelsWithOrphans | DownstreamRemoteChannel[]>("/downstream/channels?include_orphans=true")
      .then((data) => {
        setChannels(Array.isArray(data) ? data : data.items)
        setOrphanBindings(Array.isArray(data) ? [] : data.orphan_bindings ?? [])
      })
      .catch((error) => {
        setOrphanBindings([])
        toast.error((error as Error).message || "加载下游渠道失败")
      })
      .finally(() => setChannelsLoading(false))
    let keyOptionsRequest: Promise<void>
    if (item?.native_data_enabled) {
      setKeyOptions({ items: [], errors: {} })
      setKeyOptionsLoading(false)
      keyOptionsRequest = Promise.resolve()
    } else {
      keyOptionsRequest = apiFetch<DownstreamKeyOptionsResponse>("/downstream/key-options")
      .then(setKeyOptions)
      .catch((error) => {
        setKeyOptions({ items: [], errors: {} })
        toast.error((error as Error).message || "加载上游 Key 失败")
      })
      .finally(() => setKeyOptionsLoading(false))
    }
    const temporaryRatiosRequest = apiFetch<TemporaryGroupRatio[]>("/downstream/temporary-group-ratios")
      .then(setTemporaryRatios)
      .catch((error) => toast.error((error as Error).message || "加载临时倍率失败"))
    await Promise.all([channelsRequest, keyOptionsRequest, temporaryRatiosRequest])
  }, [item?.native_data_enabled])

  useEffect(() => {
    void load()
  }, [])

  useEffect(() => {
    if (!item?.enabled) return
    void loadBindings()
  }, [item?.id, item?.enabled, loadBindings])

  const selectedOption = useMemo(
    () => keyOptions.items.find((option) => keyOptionID(option) === selectedOptionID) ?? null,
    [keyOptions.items, selectedOptionID],
  )

  const filteredOptions = useMemo(() => {
    const keyword = keySearch.trim().toLowerCase()
    return keyOptions.items.filter((option) => {
      if (keyStatus === "active" && option.key.status !== "active") return false
      if (keyStatus === "abnormal" && option.key.status === "active") return false
      if (!keyword) return true
      return [
        option.key.name,
        option.upstream_channel_name,
        option.upstream_type,
        groupDisplay(option),
      ].some((value) => String(value ?? "").toLowerCase().includes(keyword))
    })
  }, [keyOptions.items, keySearch, keyStatus])

  const groupedChannels = useMemo(() => {
    const groups: Array<{ key: string; name: string; channels: DownstreamRemoteChannel[]; ungrouped: boolean }> = []
    const indexes = new Map<string, number>()

    const sortedChannels = [...channels].sort((left, right) => {
      if (bindingSort === "priority") {
        return right.priority - left.priority || left.name.localeCompare(right.name, "zh-CN")
      }
      if (bindingSort === "price") {
        const leftRatio = left.binding ? bindingEffectiveRatio(left.binding, keyOptions.items) : Number.POSITIVE_INFINITY
        const rightRatio = right.binding ? bindingEffectiveRatio(right.binding, keyOptions.items) : Number.POSITIVE_INFINITY
        return (leftRatio ?? Number.POSITIVE_INFINITY) - (rightRatio ?? Number.POSITIVE_INFINITY) || left.name.localeCompare(right.name, "zh-CN")
      }
      return left.name.localeCompare(right.name, "zh-CN")
    })

    for (const channel of sortedChannels) {
      const channelGroups = configuredChannelGroups(channel)
      const names = channelGroups.length > 0 ? channelGroups : [""]
      for (const rawGroup of names) {
        const key = rawGroup || "__ungrouped__"
        let index = indexes.get(key)
        if (index == null) {
          index = groups.length
          indexes.set(key, index)
          groups.push({ key, name: rawGroup ? downstreamGroupName(rawGroup) : t("Invalid references"), channels: [], ungrouped: !rawGroup })
        }
        groups[index].channels.push(channel)
      }
    }

    return groups.sort((a, b) => Number(a.ungrouped) - Number(b.ungrouped))
  }, [bindingSort, channels, keyOptions.items, t])

  const groupedKeyOptions = useMemo(() => {
    const groups: Array<{ key: string; name: string; type: string; options: DownstreamKeyOption[] }> = []
    const indexes = new Map<string, number>()

    for (const option of filteredOptions) {
      const key = String(option.upstream_channel_id)
      let index = indexes.get(key)
      if (index == null) {
        index = groups.length
        indexes.set(key, index)
        groups.push({
          key,
          name: option.upstream_channel_name || `#${option.upstream_channel_id}`,
          type: option.upstream_type,
          options: [],
        })
      }
      groups[index].options.push(option)
    }

    return groups
  }, [filteredOptions])

  const excludedUserIDs = useMemo(() => parseExcludedUserIDs(form.excluded_user_ids), [form.excluded_user_ids])
  const excludedMetricLabels = useMemo(() => {
    const labels: string[] = []
    if (form.exclude_period_consumed) labels.push("今日消费")
    if (form.exclude_total_balance) labels.push("用户总额度")
    if (form.exclude_total_consumed) labels.push("累计消费")
    if (form.exclude_margin) labels.push("毛利计算")
    return labels
  }, [form.exclude_period_consumed, form.exclude_total_balance, form.exclude_total_consumed, form.exclude_margin])

  async function persist() {
    if (!item && !form.access_token.trim()) {
      toast.error("首次保存必须填写系统访问令牌")
      return false
    }
    setSaving(true)
    try {
      const saved = await apiFetch<Downstream>("/downstream", {
        method: "PUT",
        body: JSON.stringify({
          ...form,
          excluded_user_ids: parseExcludedUserIDs(form.excluded_user_ids),
        }),
      })
      setItem(saved)
      setForm((current) => ({ ...current, access_token: "" }))
      toast.success("下游配置已保存")
      if (saved.enabled) await loadBindings()
      return true
    } catch (error) {
      toast.error((error as Error).message || "保存下游配置失败")
      return false
    } finally {
      setSaving(false)
    }
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    await persist()
  }

  async function testConnection() {
    setTesting(true)
    try {
      const result = await apiFetch<DownstreamProbeResult>("/downstream/test", { method: "POST" })
      toast.success(`连接正常${result.version ? ` · ${result.version}` : ""}`)
      await load()
    } catch (error) {
      toast.error((error as Error).message || "下游连接测试失败")
      await load()
    } finally {
      setTesting(false)
    }
  }

  async function remove() {
    const accepted = await confirm({
      title: "删除下游配置",
      description: "下游凭据和已有绑定关系会一并删除。",
      confirmLabel: "删除",
      destructive: true,
    })
    if (!accepted) return
    await apiFetch("/downstream", { method: "DELETE" })
    toast.success("下游配置已删除")
    await load()
  }

  function openSelector(channel: DownstreamRemoteChannel) {
    setSelectedChannel(channel)
    setSelectedOptionID(channel.binding ? `${channel.binding.upstream_channel_id}:${channel.binding.upstream_key_id}` : "")
    setKeySearch("")
    setKeyStatus("all")
    setSelectorOpen(true)
  }

  async function bindSelectedKey() {
    if (!selectedChannel || !selectedOption) return
    const oldBinding = selectedChannel.binding ?? null
    setBindingSaving(true)
    try {
      const binding = await apiFetch<DownstreamKeyBinding>(`/downstream/channels/${selectedChannel.id}/binding`, {
        method: "PUT",
        body: JSON.stringify({
          downstream_channel_name: selectedChannel.name,
          upstream_channel_id: selectedOption.upstream_channel_id,
          upstream_key_id: selectedOption.key.id,
        }),
      })
      setChannels((current) => current.map((channel) => (
        channel.id === selectedChannel.id ? { ...channel, binding } : channel
      )))
      setKeyOptions((current) => ({
        ...current,
        items: current.items.map((option) => {
          const isOld = oldBinding && option.upstream_channel_id === oldBinding.upstream_channel_id && option.key.id === oldBinding.upstream_key_id
          const isNew = option.upstream_channel_id === binding.upstream_channel_id && option.key.id === binding.upstream_key_id
          if (isOld && !isNew) {
            return { ...option, bound_channel_count: Math.max(0, option.bound_channel_count - 1) }
          }
          if (isNew && (!oldBinding || oldBinding.upstream_channel_id !== binding.upstream_channel_id || oldBinding.upstream_key_id !== binding.upstream_key_id)) {
            return { ...option, bound_channel_count: option.bound_channel_count + 1 }
          }
          return option
        }),
      }))
      toast.success("绑定已保存")
      setSelectorOpen(false)
      setSelectedChannel(null)
      setSelectedOptionID("")
    } catch (error) {
      toast.error((error as Error).message || "保存绑定失败")
    } finally {
      setBindingSaving(false)
    }
  }

  function openRatioOverride(channel: DownstreamRemoteChannel) {
    if (!channel.binding || item?.local_writes_ready === false || item?.native_data_enabled) return
    setRatioChannel(channel)
    setRatioOverride(channel.binding.upstream_ratio_override?.toString() ?? "")
    setRatioOverrideMode(channel.binding.upstream_ratio_override_mode === "always" ? "always" : "until_change")
  }

  function openTemporaryRatio(group: string, currentRatio: number) {
    const existing = temporaryRatios.find((item) => item.group === group)
    setTemporaryGroup(group)
    setTemporaryRatio(String(existing?.temporary_ratio ?? currentRatio))
    if (existing?.margin_threshold == null) {
      setTemporaryMarginMode("never")
      setTemporaryMarginThreshold("")
    } else if (existing.margin_threshold === 0) {
      setTemporaryMarginMode("negative")
      setTemporaryMarginThreshold("")
    } else {
      setTemporaryMarginMode("threshold")
      setTemporaryMarginThreshold(String(existing.margin_threshold * 100))
    }
    setTemporaryExpiryEnabled(Boolean(existing?.expires_at))
    setTemporaryExpiresAt(dateTimeLocalValue(existing?.expires_at))
  }

  async function saveTemporaryRatio() {
    if (!temporaryGroup) return
    const ratio = Number(temporaryRatio)
    if (!Number.isFinite(ratio) || ratio <= 0) {
      toast.error("临时倍率必须大于 0")
      return
    }
    let marginThreshold: number | null = null
    if (temporaryMarginMode === "negative") {
      marginThreshold = 0
    } else if (temporaryMarginMode === "threshold") {
      const percent = Number(temporaryMarginThreshold)
      if (!Number.isFinite(percent)) {
        toast.error("请输入有效的利润率阈值")
        return
      }
      marginThreshold = percent / 100
    }
    let expiresAt: string | null = null
    if (temporaryExpiryEnabled) {
      if (!temporaryExpiresAt) {
        toast.error("请选择取消时间")
        return
      }
      const date = new Date(temporaryExpiresAt)
      if (Number.isNaN(date.getTime()) || date.getTime() <= Date.now()) {
        toast.error("取消时间必须晚于当前时间")
        return
      }
      expiresAt = date.toISOString()
    }
    setTemporarySaving(true)
    try {
      const saved = await apiFetch<TemporaryGroupRatio>(`/downstream/groups/${encodeURIComponent(temporaryGroup)}/temporary-ratio`, {
        method: "PUT",
        body: JSON.stringify({ ratio, margin_threshold: marginThreshold, expires_at: expiresAt }),
      })
      setTemporaryRatios((current) => [...current.filter((item) => item.group !== saved.group), saved])
      setTemporaryGroup(null)
      toast.success("临时分组倍率已保存")
      await loadBindings()
    } catch (error) {
      toast.error((error as Error).message || "保存临时倍率失败")
    } finally {
      setTemporarySaving(false)
    }
  }

  async function cancelTemporaryRatio() {
    if (!temporaryGroup) return
    setTemporarySaving(true)
    try {
      await apiFetch(`/downstream/groups/${encodeURIComponent(temporaryGroup)}/temporary-ratio`, { method: "DELETE" })
      setTemporaryRatios((current) => current.filter((item) => item.group !== temporaryGroup))
      setTemporaryGroup(null)
      toast.success("临时分组倍率已取消")
      await loadBindings()
    } catch (error) {
      toast.error((error as Error).message || "取消临时倍率失败")
    } finally {
      setTemporarySaving(false)
    }
  }

  async function saveRatioOverride(clear = false) {
    if (!ratioChannel?.binding || item?.local_writes_ready === false || item?.native_data_enabled) return
    const currentRatio = bindingUpstreamRatio(ratioChannel.binding, keyOptions.items)
    const value = Number(ratioOverride)
    if (!clear && (!Number.isFinite(value) || value <= 0)) {
      toast.error("覆写倍率必须大于 0")
      return
    }
    if (!clear && (!currentRatio || currentRatio <= 0)) {
      toast.error("无法读取当前上游倍率")
      return
    }
    setRatioSaving(true)
    try {
      const binding = await apiFetch<DownstreamKeyBinding>(`/downstream/channels/${ratioChannel.id}/ratio-override`, {
        method: "PUT",
        body: JSON.stringify({ ratio: clear ? null : value, mode: clear ? "" : ratioOverrideMode, current_ratio: currentRatio ?? 0 }),
      })
      setChannels((current) => current.map((channel) => channel.id === ratioChannel.id ? { ...channel, binding } : channel))
      setRatioChannel(null)
      toast.success(clear ? "倍率覆写已清除" : "倍率覆写已保存")
    } catch (error) {
      toast.error((error as Error).message || "保存倍率覆写失败")
    } finally {
      setRatioSaving(false)
    }
  }

  async function unbind(channel: DownstreamRemoteChannel) {
    const accepted = await confirm({
      title: "解除 Key 绑定",
      description: `${channel.name} 的下游渠道 Key 会被清空，该渠道可能无法继续转发请求。`,
      confirmLabel: "解除绑定",
      destructive: true,
    })
    if (!accepted) return
    try {
      await apiFetch(`/downstream/channels/${channel.id}/binding`, { method: "DELETE" })
      setChannels((current) => current.map((item) => (
        item.id === channel.id ? { ...item, binding: null } : item
      )))
      if (channel.binding) {
        setKeyOptions((current) => ({
          ...current,
          items: current.items.map((option) => (
            option.upstream_channel_id === channel.binding?.upstream_channel_id && option.key.id === channel.binding?.upstream_key_id
              ? { ...option, bound_channel_count: Math.max(0, option.bound_channel_count - 1) }
              : option
          )),
        }))
      }
      toast.success("绑定已解除")
    } catch (error) {
      toast.error((error as Error).message || "解除绑定失败")
    }
  }

  async function cleanOrphanBinding(binding: OrphanDownstreamBinding) {
    if (cleaningBinding !== null) return
    const accepted = await confirm({
      title: t('Clean orphan binding'),
      description: t('The channel has been deleted. Clean this binding while retaining ownership history, monitoring and audit records. The supplier key is retained.'),
      confirmLabel: t('Clean orphan binding'),
      destructive: true,
    })
    if (!accepted) return
    setCleaningBinding(binding.id)
    try {
      await apiFetch(`/downstream/channels/${binding.downstream_channel_id}/binding`, {
        method: 'DELETE',
        body: JSON.stringify({ expected_version: binding.cleanup_version }),
      })
      setOrphanBindings(current => current.filter(item => item.id !== binding.id))
      setKeyOptions(current => ({
        ...current,
        items: current.items.map(option => option.upstream_channel_id === binding.upstream_channel_id && option.key.id === binding.upstream_key_id
          ? { ...option, bound_channel_count: Math.max(0, option.bound_channel_count - 1) }
          : option),
      }))
      toast.success(t('Orphan binding cleaned; supplier key retained.'))
    } catch (error) {
      toast.error(error instanceof Error ? error.message : t('Could not clean orphan binding.'))
    } finally {
      setCleaningBinding(null)
    }
  }

  const boundCount = channels.filter((channel) => channel.binding).length
  const optionErrorCount = Object.keys(keyOptions.errors ?? {}).length
  const bindingsLoading = channelsLoading || keyOptionsLoading
  let connectionClass = "text-muted-foreground"
  let connectionLabel = "尚未测试"
  if (item?.native_data_enabled) {
    connectionClass = "text-success"
    connectionLabel = "本地直连"
  } else if (item?.last_error) {
    connectionClass = "text-danger"
    connectionLabel = "连接异常"
  } else if (item?.last_test_at) {
    connectionClass = "text-success"
    connectionLabel = "连接正常"
  }
  let roleLabel = ""
  if (item?.remote_role != null) {
    roleLabel = item.remote_role >= 100 ? " · Root" : ` · 角色 ${item.remote_role}`
  }
  let bindingDescription = `${boundCount} / ${channels.length} 个渠道已绑定`
  if (!item) {
    bindingDescription = "先保存下游 NewAPI 实例后再绑定渠道"
  } else if (!item.enabled) {
    bindingDescription = "启用下游实例后可以读取渠道并绑定 Key"
  } else if (channelsLoading) {
    bindingDescription = "正在读取下游渠道"
  } else if (keyOptionsLoading) {
    bindingDescription += " · 正在读取上游 Key"
  }

  return (
    <div className="mx-auto w-full max-w-6xl space-y-3">
      <div className="flex items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold text-foreground">下游 NewAPI</h1>
          <p className="text-xs text-muted-foreground">当前安装仅管理一套下游实例</p>
        </div>
        {item ? (
          <Badge variant="outline" className={connectionClass}>
            {item.last_error ? <XCircle className="size-3" /> : <CheckCircle2 className="size-3" />}
            {connectionLabel}
          </Badge>
        ) : null}
      </div>

      <Tabs value={activeTab} onValueChange={(value) => setSearchParams({ tab: value })}>
        <TabsList className="w-full justify-start sm:w-auto">
          <TabsTrigger value="analytics">经营分析</TabsTrigger>
          <TabsTrigger value="bindings">渠道绑定</TabsTrigger>
          <TabsTrigger value="settings">实例设置</TabsTrigger>
        </TabsList>
      </Tabs>

      {item?.native_data_enabled ? (
        <Card className="border border-border shadow-none">
          <CardContent className="py-3 text-sm text-muted-foreground">
            已自动接入当前 NewAPI，无需填写站点连接凭据。渠道、请求日志及经营统计直接读取本地数据；渠道操作与策略执行使用 NewAPI 权限及安全验证。
          </CardContent>
        </Card>
      ) : null}

      {activeTab === "analytics" ? <DownstreamMarginAnalytics enabled={Boolean(item?.enabled)} /> : null}

      {activeTab === "settings" ? <Card className="border border-border shadow-none">
        <CardHeader className="pb-3">
          <CardTitle className="text-base">实例配置</CardTitle>
        </CardHeader>
        <CardContent>
          {loading ? (
            <div className="flex h-40 items-center justify-center text-muted-foreground"><Loader2 className="size-5 animate-spin" /></div>
          ) : (
            <form onSubmit={save} className="space-y-4">
              <div className="grid gap-4 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label htmlFor="downstream-name">名称</Label>
                  <Input id="downstream-name" value={form.name} onChange={(event) => setForm({ ...form, name: event.target.value })} required />
                </div>
                {!item?.native_data_enabled ? <div className="space-y-1.5">
                  <Label htmlFor="downstream-user-id">Root User ID</Label>
                  <Input id="downstream-user-id" value={form.user_id} onChange={(event) => setForm({ ...form, user_id: event.target.value })} required />
                </div> : null}
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="downstream-url">站点地址</Label>
                <Input id="downstream-url" type="url" placeholder="https://newapi.example.com" value={form.site_url} onChange={(event) => setForm({ ...form, site_url: event.target.value })} disabled={item?.native_data_enabled} required />
              </div>
              {!item?.native_data_enabled ? <div className="space-y-1.5">
                <Label htmlFor="downstream-token">系统访问令牌</Label>
                <Input id="downstream-token" type="password" autoComplete="new-password" placeholder={item?.has_access_token ? "留空表示不修改" : "填写 Root 用户的系统访问令牌"} value={form.access_token} onChange={(event) => setForm({ ...form, access_token: event.target.value })} />
              </div> : null}
              <div className="flex flex-col gap-3 rounded-md border border-border px-3 py-2.5 sm:flex-row sm:items-center sm:justify-between">
                <div className="min-w-0">
                  <div className="flex items-center gap-2">
                    <SlidersHorizontal className="size-3.5 text-muted-foreground" />
                    <Label className="text-sm">统计口径</Label>
                  </div>
                  <p className="mt-1 truncate text-xs text-muted-foreground">
                    {excludedUserIDs.length > 0 ? `排除 ${excludedUserIDs.length} 个用户` : "未设置排除用户"}
                    {excludedMetricLabels.length > 0 ? ` · ${excludedMetricLabels.join("、")}` : " · 未应用到统计项"}
                  </p>
                </div>
                <Button type="button" variant="outline" size="sm" onClick={() => setStatsSheetOpen(true)}>
                  <SlidersHorizontal className="size-3.5" />
                  编辑
                </Button>
              </div>
              <div className="flex items-center justify-between rounded-md border border-border px-3 py-2.5">
                <Label htmlFor="downstream-enabled">启用下游</Label>
                <Switch id="downstream-enabled" checked={form.enabled} onCheckedChange={(enabled) => setForm({ ...form, enabled })} />
              </div>

              {item?.last_test_at ? (
                <div className="rounded-md bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                  最近测试：{absoluteTime(item.last_test_at)}
                  {item.remote_version ? ` · ${item.remote_version}` : ""}
                  {roleLabel}
                  {item.last_error ? <p className="mt-1 text-danger">{item.last_error}</p> : null}
                </div>
              ) : null}

              <div className="flex flex-wrap justify-end gap-2">
                {item && !item.native_data_enabled ? (
                  <Button type="button" variant="ghost" className="mr-auto text-danger" onClick={remove}>
                    <Trash2 />删除
                  </Button>
                ) : null}
                <Button type="button" variant="outline" disabled={!item || testing || saving} onClick={testConnection}>
                  {testing ? <Loader2 className="animate-spin" /> : <PlugZap />}测试连接
                </Button>
                <Button type="submit" disabled={saving || testing}>
                  {saving ? <Loader2 className="animate-spin" /> : <Save />}保存
                </Button>
              </div>
            </form>
          )}
        </CardContent>
      </Card> : null}

      {activeTab === "bindings" ? <Card className="border border-border shadow-none">
        <CardHeader className="flex flex-col gap-3 pb-3 sm:flex-row sm:items-center sm:justify-between">
          <div>
            <CardTitle className="text-base">下游渠道绑定</CardTitle>
            <p className="mt-1 text-xs text-muted-foreground">
              {bindingDescription}
              {item?.enabled && optionErrorCount > 0 ? ` · ${optionErrorCount} 个上游 Key 读取失败` : ""}
            </p>
          </div>
          <div className="flex items-center gap-2">
            <Select value={bindingSort} onValueChange={(value) => setBindingSort(value as BindingSort)}>
              <SelectTrigger className="w-36" aria-label="绑定渠道排序">
                <ArrowUpDown className="size-3.5" />
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="name">按名称排序</SelectItem>
                <SelectItem value="price">按价格排序</SelectItem>
                <SelectItem value="priority">按优先级排序</SelectItem>
              </SelectContent>
            </Select>
            <Button type="button" variant="outline" size="sm" onClick={loadBindings} disabled={!item?.enabled || bindingsLoading}>
              {bindingsLoading ? <Loader2 className="animate-spin" /> : <RefreshCw />}
              刷新
            </Button>
          </div>
        </CardHeader>
        <CardContent>
          {!item || !item.enabled ? (
            <div className="flex h-28 items-center justify-center rounded-md border border-dashed border-border text-sm text-muted-foreground">
              {!item ? "请先填写并保存上方下游实例配置。" : "请先打开“启用下游”开关并保存。"}
            </div>
          ) : (
            <>
            {orphanBindings.length > 0 ? (
              <section className="mb-4 space-y-2" aria-label={t('Orphan bindings')}>
                <p className="text-sm font-medium">{t('Orphan bindings')}</p>
                <p className="text-xs text-muted-foreground">{t('These channels were deleted. Their manual bindings can be cleaned without deleting supplier keys or historical records.')}</p>
                <div className="overflow-x-auto rounded-md border border-border">
                  <Table>
                    <TableHeader>
                      <TableRow>
                        <TableHead>{t('Deleted channel')}</TableHead>
                        <TableHead>{t('Supplier key')}</TableHead>
                        <TableHead className="text-right">{t('Actions')}</TableHead>
                      </TableRow>
                    </TableHeader>
                    <TableBody>
                      {orphanBindings.map(binding => (
                        <TableRow key={binding.id}>
                          <TableCell>
                            <span className="break-words">{binding.downstream_channel_name || `#${binding.downstream_channel_id}`}</span>
                            <span className="ml-2 text-xs text-muted-foreground">#{binding.downstream_channel_id}</span>
                          </TableCell>
                          <TableCell>
                            <p className="break-words">{binding.upstream_key_name || `#${binding.upstream_key_id}`}</p>
                            <p className="text-xs text-muted-foreground">{binding.upstream_channel_name}</p>
                          </TableCell>
                          <TableCell className="text-right">
                            <Button type="button" variant="outline" size="sm" disabled={cleaningBinding !== null || channelsLoading} onClick={() => void cleanOrphanBinding(binding)}>
                              {cleaningBinding === binding.id ? <Loader2 className="animate-spin" /> : <Unlink />}
                              {t('Clean orphan binding')}
                            </Button>
                          </TableCell>
                        </TableRow>
                      ))}
                    </TableBody>
                  </Table>
                </div>
              </section>
            ) : null}
            {optionErrorCount > 0 ? (
              <div className="mb-3 rounded-md border border-warning/30 bg-warning/10 px-3 py-2 text-xs text-warning">
                {Object.entries(keyOptions.errors).map(([name, message]) => (
                  <p key={name} className="truncate">{name}: {message}</p>
                ))}
              </div>
            ) : null}
            <div className="overflow-x-auto">
            <Table className="min-w-[900px]">
              <TableHeader>
                <TableRow>
                  <TableHead>下游渠道</TableHead>
                  <TableHead>当前绑定</TableHead>
                  <TableHead>上游倍率</TableHead>
                  <TableHead>Key 状态</TableHead>
                  <TableHead className="text-right">操作</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {channels.length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={5} className="h-28 text-center text-muted-foreground">
                      {channelsLoading ? <Loader2 className="mx-auto size-5 animate-spin" /> : "暂无下游渠道"}
                    </TableCell>
                  </TableRow>
                ) : groupedChannels.map((group) => (
                  <Fragment key={group.key}>
                    <TableRow className="bg-muted/40 hover:bg-muted/40">
                      <TableCell colSpan={5} className="py-2">
                        <div className="flex flex-wrap items-center gap-2">
                          <span className="text-xs font-medium text-foreground">{group.name}</span>
                          <Badge variant="outline" className="h-5 px-1.5 text-[10px]">{group.channels.length} 个渠道</Badge>
                          {!group.ungrouped ? (
                            <>
                              <Badge variant="outline" className="h-5 px-1.5 text-[10px] tabular-nums">
                                下游倍率 {formatRatio(group.channels[0]?.downstream_group_ratios?.[group.key] ?? 0)}
                              </Badge>
                              {(() => {
                                const temporary = temporaryRatios.find((item) => item.group === group.key)
                                if (!temporary) { return null }
                                return (
                                  <Badge variant="outline" className="h-5 border-warning/30 bg-warning/10 px-1.5 text-[10px] text-warning" title={temporary.last_margin_rate != null ? `最近利润率 ${(temporary.last_margin_rate * 100).toFixed(1)}%` : undefined}>
                                    临时 {formatRatio(temporary.temporary_ratio)} · {temporaryMarginLabel(temporary)}
                                    {temporary.expires_at ? ` · ${absoluteTime(temporary.expires_at)}` : ""}
                                  </Badge>
                                )
                              })()}
                              {item?.native_data_enabled && item.group_ratio_controls_ready && (
                                <NativeGroupRatioButton onClick={() => setPricingGroup(group.key)} />
                              )}
                              {item?.native_data_enabled && item.temporary_ratio_controls_ready && <NativeGroupRatioButton temporary onClick={() => setNativeTemporaryGroup(group.key)} />}
                              <Button type="button" variant="ghost" size="icon-sm" title="设置临时分组倍率" disabled={item?.local_writes_ready === false || group.channels[0]?.downstream_group_ratios?.[group.key] === 0} onClick={() => openTemporaryRatio(group.key, group.channels[0]?.downstream_group_ratios?.[group.key] ?? 0)}>
                                <Settings2 className="size-3.5" />
                              </Button>
                            </>
                          ) : null}
                        </div>
                      </TableCell>
                    </TableRow>
                    {group.channels.map((channel) => {
                      const costStatus = channel.native_association_status?.startsWith("cost_") ? channel.native_association_status : undefined
                      const diagnostics = costStatus ? undefined : channel.native_key_diagnostics
                      return <TableRow key={channel.id}>
                        <TableCell>
                          <div className="min-w-0">
                            <div className="flex items-center gap-2">
                              <p className="max-w-56 truncate font-medium text-foreground">{channel.name}</p>
                              <Badge variant="outline" className="h-5 px-1.5 text-[10px]">{channelStatusLabel(channel.status)}</Badge>
                            </div>
                            <p className="mt-0.5 max-w-72 truncate text-xs text-muted-foreground">
                              #{channel.id} · 优先级 {channel.priority} · 权重 {channel.weight}{channel.models ? ` · ${channel.models}` : ""}
                            </p>
                            {invalidChannelGroups(channel).length > 0 ? <p className="text-xs text-warning">{t("Invalid references")}: {invalidChannelGroups(channel).join("、")} · {t("Not configured")}</p> : null}
                          </div>
                        </TableCell>
                        <TableCell>
                          {channel.binding ? (
                            <div className="min-w-0">
                              <div className="flex items-center gap-2">
                                <KeyRound className="size-3.5 text-muted-foreground" />
                                <p className="max-w-56 truncate font-medium">{channel.binding.upstream_key_name}</p>
                              </div>
                              <p className="mt-0.5 max-w-72 truncate text-xs text-muted-foreground">
                                {channel.binding.upstream_channel_name}
                                {channel.binding.upstream_key_group ? ` · ${channel.binding.upstream_key_group}` : ""}
                              </p>
                              {bindingGroupDescription(channel.binding, keyOptions.items) ? (
                                <p className="mt-0.5 max-w-72 truncate text-xs text-muted-foreground" title={bindingGroupDescription(channel.binding, keyOptions.items)}>
                                  {bindingGroupDescription(channel.binding, keyOptions.items)}
                                </p>
                              ) : null}
                            </div>
                          ) : (
                            !channel.native_association_status && <Badge variant="outline" className="bg-muted text-muted-foreground">未绑定</Badge>
                          )}
                          {costStatus ? (
                            <div className="max-w-72 space-y-1 whitespace-normal">
                              <p className="text-xs font-medium">{nativeAssociationLabel(costStatus)}</p>
                              {costStatus === "cost_only_v1" && (
                                <p className="text-xs text-muted-foreground">已匹配账单来源，仍需逐笔核实请求并对账。此匹配不授权探测或换钥。</p>
                              )}
                            </div>
                          ) : !channel.binding && channel.native_association_status && (
                            <div className="space-y-1">
                              <Badge variant="outline">{nativeAssociationLabel(channel.native_association_status)}</Badge>
                              {[...new Map((diagnostics ?? []).map(diagnostic => [
                                JSON.stringify([diagnostic.upstream_channel_id, diagnostic.upstream_key_name, diagnostic.group_name ?? "", diagnostic.upstream_key_status, diagnostic.group_description ?? ""]),
                                diagnostic,
                              ] as const))].map(([diagnosticID, diagnostic]) => (
                                <div key={diagnosticID} className="text-xs text-muted-foreground">
                                  <p>{diagnostic.upstream_channel_name} · {diagnostic.upstream_key_name} · {diagnostic.group_name} · {keyStatusLabel(diagnostic.upstream_key_status)}</p>
                                  {diagnostic.group_description && <p>{diagnostic.group_description}</p>}
                                </div>
                              ))}
                              {channel.native_associations?.map((association) => (
                                <p key={association.id} className="max-w-72 text-xs text-muted-foreground">
                                  {association.reason === "matched" ? `${association.upstream_channel_name} · ${association.upstream_key_name} · ${association.group_name} · 倍率 ${formatRatio(association.ratio ?? null)}` : nativeAssociationLabel(association.reason)}
                                  {!association.active && association.reason === "matched" && " · Key 已停用"}
                                  {association.manual && " · 人工确认"}
                                </p>
                              ))}
                            </div>
                          )}
                        </TableCell>
                        <TableCell>
                          {channel.binding ? (
                            <div className="flex items-center gap-2">
                              <div>
                                <span className="text-xs font-medium tabular-nums">{formatRatio(bindingEffectiveRatio(channel.binding, keyOptions.items))}</span>
                                {channel.binding.upstream_ratio_override != null ? (
                                  <p className="mt-0.5 text-[10px] text-warning">
                                    已覆写 · {channel.binding.upstream_ratio_override_mode === "always" ? "永久" : "变动时撤销"}
                                  </p>
                                ) : null}
                              </div>
                              {!item?.native_data_enabled && item?.local_writes_ready !== false && <Button type="button" variant="ghost" size="icon-sm" title="设置上游倍率覆写" onClick={() => openRatioOverride(channel)}>
                                <Settings2 className="size-3.5" />
                              </Button>}
                            </div>
                          ) : (
                            <span className="text-xs text-muted-foreground">—</span>
                          )}
                        </TableCell>
                        <TableCell>
                          {channel.binding && (
                            <Badge variant="outline" className={cn("h-6", keyStatusClass(channel.binding.upstream_key_status))}>
                              {keyStatusLabel(channel.binding.upstream_key_status)}
                            </Badge>
                          )}
                          {!channel.binding && Boolean(diagnostics?.length) && (
                            <div className="flex flex-wrap gap-1">
                              {[...new Set(diagnostics?.map(diagnostic => diagnostic.upstream_key_status))].map(status => (
                                <Badge key={status} variant="outline" className={cn("h-6", keyStatusClass(status))}>{keyStatusLabel(status)}</Badge>
                              ))}
                            </div>
                          )}
                          {!channel.binding && !diagnostics?.length && (
                            <span className="text-xs text-muted-foreground">—</span>
                          )}
                        </TableCell>
                        <TableCell className="text-right">
                          <div className="flex justify-end gap-2">
                            {!costStatus && <>
                              {item?.native_association_confirmation_allowed && !channel.binding && <Button type="button" variant="outline" size="sm" onClick={() => setAssociationChannel(channel)}>确认归属</Button>}
                              {item?.native_key_control_allowed && <Button type="button" variant="outline" size="sm" onClick={() => setRelayKeyChannel(channel)}>替换 Key</Button>}
                            </>}
                            {item?.native_data_enabled && <Button type="button" variant="outline" size="sm" onClick={() => openNativeChannelEditor(channel.id)}>编辑 NewAPI 渠道</Button>}
                            {item?.channel_controls_ready && <Button type="button" variant="outline" size="sm" disabled={channel.status !== 1} onClick={() => setControlChannel(channel)}>
                              <SlidersHorizontal className="size-3.5" aria-hidden="true" />调度设置
                            </Button>}
                            <Button type="button" variant="outline" size="sm" disabled={item?.local_writes_ready === false} onClick={() => openSelector(channel)}>
                              <Link2 className="size-3.5" />
                              {channel.binding ? "更换" : "绑定"}
                            </Button>
                            {channel.binding ? (
                              <Button type="button" variant="ghost" size="sm" className="text-danger" disabled={item?.local_writes_ready === false} onClick={() => unbind(channel)}>
                                <Unlink className="size-3.5" />
                                解除
                              </Button>
                            ) : null}
                          </div>
                        </TableCell>
                      </TableRow>
                    })}
                  </Fragment>
                ))}
              </TableBody>
            </Table>
            </div>
            </>
          )}
        </CardContent>
      </Card> : null}

      {nativeTemporaryGroup && <NativeGroupRatioControl temporary key={`temporary:${nativeTemporaryGroup}`} group={nativeTemporaryGroup} legacy={temporaryRatios.find(entry => entry.group === nativeTemporaryGroup)} onClose={() => setNativeTemporaryGroup(null)} onUpdated={() => void loadBindings()} />}
      {pricingGroup && <NativeGroupRatioControl key={pricingGroup} group={pricingGroup} onClose={() => setPricingGroup(null)} onUpdated={() => void loadBindings()} />}
      {controlChannel && <NativeChannelControl key={controlChannel.id} channel={controlChannel} onClose={() => setControlChannel(null)} onUpdated={() => void loadBindings()} />}
      {associationChannel && <NativeAssociationControl key={associationChannel.id} channel={associationChannel} onClose={() => setAssociationChannel(null)} onUpdated={() => void loadBindings()} />}
      {relayKeyChannel && <NativeRelayKeyControl key={relayKeyChannel.id} channel={relayKeyChannel} onClose={() => setRelayKeyChannel(null)} onUpdated={() => void loadBindings()} />}

      <Sheet open={statsSheetOpen} onOpenChange={setStatsSheetOpen}>
        <SheetContent className="w-full sm:max-w-md">
          <SheetHeader>
            <SheetTitle>统计口径</SheetTitle>
            <SheetDescription>维护下游统计时需要排除的用户，并选择应用到哪些指标。</SheetDescription>
          </SheetHeader>

          <div className="space-y-4 px-4">
            <div className="space-y-1.5">
              <Label htmlFor="downstream-excluded-users">排除用户 ID</Label>
              <Textarea
                id="downstream-excluded-users"
                className="min-h-32 resize-y font-mono text-sm"
                placeholder="例如 1"
                value={form.excluded_user_ids}
                onChange={(event) => setForm({ ...form, excluded_user_ids: event.target.value })}
              />
              <p className="text-xs text-muted-foreground">支持换行、空格或逗号分隔。</p>
            </div>

            <div className="space-y-2">
              <div className="flex items-center justify-between gap-4 rounded-md border border-border px-3 py-2.5">
                <div>
                  <Label htmlFor="downstream-exclude-period">今日消费</Label>
                  <p className="mt-0.5 text-xs text-muted-foreground">首页下游消费卡片的当前周期消费。</p>
                </div>
                <Switch id="downstream-exclude-period" checked={form.exclude_period_consumed} onCheckedChange={(exclude_period_consumed) => setForm({ ...form, exclude_period_consumed })} />
              </div>
              <div className="flex items-center justify-between gap-4 rounded-md border border-border px-3 py-2.5">
                <div>
                  <Label htmlFor="downstream-exclude-balance">用户总额度</Label>
                  <p className="mt-0.5 text-xs text-muted-foreground">下游用户剩余额度汇总。</p>
                </div>
                <Switch id="downstream-exclude-balance" checked={form.exclude_total_balance} onCheckedChange={(exclude_total_balance) => setForm({ ...form, exclude_total_balance })} />
              </div>
              <div className="flex items-center justify-between gap-4 rounded-md border border-border px-3 py-2.5">
                <div>
                  <Label htmlFor="downstream-exclude-consumed">累计消费</Label>
                  <p className="mt-0.5 text-xs text-muted-foreground">下游用户历史已用额度汇总。</p>
                </div>
                <Switch id="downstream-exclude-consumed" checked={form.exclude_total_consumed} onCheckedChange={(exclude_total_consumed) => setForm({ ...form, exclude_total_consumed })} />
              </div>
              <div className="flex items-center justify-between gap-4 rounded-md border border-border px-3 py-2.5">
                <div>
                  <Label htmlFor="downstream-exclude-margin">毛利计算</Label>
                  <p className="mt-0.5 text-xs text-muted-foreground">毛利收入日志中的排除用户；上游成本仍会单独发生。</p>
                </div>
                <Switch id="downstream-exclude-margin" checked={form.exclude_margin} onCheckedChange={(exclude_margin) => setForm({ ...form, exclude_margin })} />
              </div>
            </div>
          </div>

          <SheetFooter>
            <Button
              type="button"
              onClick={async () => {
                if (await persist()) setStatsSheetOpen(false)
              }}
              disabled={saving || testing}
            >
              {saving ? <Loader2 className="animate-spin" /> : <Save />}
              保存统计口径
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <Sheet open={ratioChannel != null} onOpenChange={(open) => { if (!open) setRatioChannel(null) }}>
        <SheetContent className="w-full sm:max-w-md">
          <SheetHeader>
            <SheetTitle>上游倍率覆写</SheetTitle>
            <SheetDescription>
              {ratioChannel?.binding ? `${ratioChannel.name} · 当前上游倍率 ${formatRatio(bindingUpstreamRatio(ratioChannel.binding, keyOptions.items))}` : "设置绑定渠道使用的上游倍率"}
            </SheetDescription>
          </SheetHeader>
          <div className="space-y-4 px-4">
            <div className="space-y-1.5">
              <Label htmlFor="upstream-ratio-override">覆写倍率</Label>
              <Input
                id="upstream-ratio-override"
                type="number"
                min="0.0001"
                step="0.0001"
                value={ratioOverride}
                onChange={(event) => setRatioOverride(event.target.value)}
                placeholder="例如 1.25"
              />
            </div>
            <div className="space-y-1.5">
              <Label>覆写方式</Label>
              <Select value={ratioOverrideMode} onValueChange={(value) => setRatioOverrideMode(value as RatioOverrideMode)}>
                <SelectTrigger><SelectValue /></SelectTrigger>
                <SelectContent>
                  <SelectItem value="until_change">上游倍率变动时撤销</SelectItem>
                  <SelectItem value="always">一直覆写</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>
          <SheetFooter className="flex-row justify-between sm:justify-between">
            <Button type="button" variant="ghost" onClick={() => void saveRatioOverride(true)} disabled={ratioSaving || ratioChannel?.binding?.upstream_ratio_override == null}>
              清除覆写
            </Button>
            <Button type="button" onClick={() => void saveRatioOverride()} disabled={ratioSaving}>
              {ratioSaving ? <Loader2 className="animate-spin" /> : <Save />}
              保存覆写
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <Sheet open={temporaryGroup != null} onOpenChange={(open) => { if (!open) setTemporaryGroup(null) }}>
        <SheetContent className="w-full sm:max-w-md">
          <SheetHeader>
            <SheetTitle>临时分组倍率</SheetTitle>
            <SheetDescription>
              {temporaryGroup ? `${temporaryGroup} · 当前倍率 ${formatRatio(channels.find((channel) => downstreamChannelGroups(channel).includes(temporaryGroup))?.downstream_group_ratios?.[temporaryGroup] ?? null)}` : "设置下游分组的临时倍率"}
            </SheetDescription>
          </SheetHeader>
          <div className="space-y-4 px-4">
            <div className="space-y-1.5">
              <Label htmlFor="temporary-group-ratio">临时倍率</Label>
              <Input id="temporary-group-ratio" type="number" min="0.0001" step="0.0001" value={temporaryRatio} onChange={(event) => setTemporaryRatio(event.target.value)} placeholder="例如 1.25" />
            </div>
            <div className="space-y-1.5">
              <Label>利润率取消条件</Label>
              <Select value={temporaryMarginMode} onValueChange={(value) => setTemporaryMarginMode(value as TemporaryMarginMode)}>
                <SelectTrigger><SelectValue /></SelectTrigger>
                <SelectContent>
                  <SelectItem value="never">仅手动取消</SelectItem>
                  <SelectItem value="negative">利润率低于 0 时取消</SelectItem>
                  <SelectItem value="threshold">低于指定利润率时取消</SelectItem>
                </SelectContent>
              </Select>
            </div>
            {temporaryMarginMode === "threshold" ? (
              <div className="space-y-1.5">
                <Label htmlFor="temporary-margin-threshold">利润率阈值（百分比）</Label>
                <Input id="temporary-margin-threshold" type="number" step="0.1" value={temporaryMarginThreshold} onChange={(event) => setTemporaryMarginThreshold(event.target.value)} placeholder="例如 20" />
              </div>
            ) : null}
            <div className="flex items-center justify-between rounded-md border border-border px-3 py-2.5">
              <div className="flex items-center gap-2">
                <Clock3 className="size-3.5 text-muted-foreground" />
                <Label htmlFor="temporary-expiry-enabled">定时取消</Label>
              </div>
              <Switch id="temporary-expiry-enabled" checked={temporaryExpiryEnabled} onCheckedChange={setTemporaryExpiryEnabled} />
            </div>
            {temporaryExpiryEnabled ? (
              <div className="space-y-1.5">
                <Label htmlFor="temporary-expires-at">取消时间</Label>
                <Input id="temporary-expires-at" type="datetime-local" value={temporaryExpiresAt} onChange={(event) => setTemporaryExpiresAt(event.target.value)} />
              </div>
            ) : null}
            <p className="text-xs text-muted-foreground">利润率条件和定时条件同时设置时，任一条件满足都会恢复原倍率。NewAPI 中被外部修改时任务会自动结束，不会覆盖外部修改。</p>
          </div>
          <SheetFooter className="flex-row justify-between sm:justify-between">
            <Button type="button" variant="ghost" className="text-danger" onClick={() => void cancelTemporaryRatio()} disabled={temporarySaving || !temporaryRatios.some((item) => item.group === temporaryGroup)}>
              取消临时倍率
            </Button>
            <Button type="button" onClick={() => void saveTemporaryRatio()} disabled={temporarySaving}>
              {temporarySaving ? <Loader2 className="animate-spin" /> : <Save />}
              保存临时倍率
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <Sheet open={selectorOpen} onOpenChange={setSelectorOpen}>
        <SheetContent className="w-full sm:max-w-2xl">
          <SheetHeader>
            <SheetTitle>{selectedChannel?.binding ? "更换上游 Key" : "绑定上游 Key"}</SheetTitle>
            <SheetDescription>
              {selectedChannel ? `${selectedChannel.name} 只能选择一个 Key；同一个 Key 可以被多个下游渠道复用。` : "选择一个上游 Key"}
            </SheetDescription>
          </SheetHeader>

          <div className="space-y-3 overflow-hidden px-4">
            <div className="grid gap-2 sm:grid-cols-[1fr_150px]">
              <div className="relative">
                <Search className="pointer-events-none absolute left-2.5 top-2.5 size-4 text-muted-foreground" />
                <Input value={keySearch} onChange={(event) => setKeySearch(event.target.value)} className="pl-8" placeholder="搜索 Key、上游或分组" />
              </div>
              <Select value={keyStatus} onValueChange={(value) => setKeyStatus(value as KeyStatusFilter)}>
                <SelectTrigger>
                  <Filter className="size-3.5" />
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="all">全部状态</SelectItem>
                  <SelectItem value="active">仅启用</SelectItem>
                  <SelectItem value="abnormal">异常状态</SelectItem>
                </SelectContent>
              </Select>
            </div>

            <div className="max-h-[52vh] overflow-y-auto rounded-md border border-border">
              {groupedKeyOptions.length === 0 ? (
                <div className="flex h-40 items-center justify-center text-sm text-muted-foreground">
                  {keyOptionsLoading && keyOptions.items.length === 0 ? <><Loader2 className="mr-2 size-4 animate-spin" />正在读取上游 Key</> : "没有匹配的 Key"}
                </div>
              ) : groupedKeyOptions.map((group) => (
                <div key={group.key} className="border-b border-border last:border-b-0">
                  <div className="sticky top-0 z-10 flex items-center justify-between gap-3 border-b border-border bg-background/95 px-3 py-2 backdrop-blur">
                    <div className="min-w-0">
                      <p className="truncate text-xs font-medium text-foreground">{group.name}</p>
                      <p className="truncate text-[11px] text-muted-foreground">{channelTypeLabel(group.type)}</p>
                    </div>
                    <Badge variant="outline" className="h-5 shrink-0 px-1.5 text-[10px]">{group.options.length} 个 Key</Badge>
                  </div>
                  {group.options.map((option) => {
                    const active = keyOptionID(option) === selectedOptionID
                    return (
                      <button
                        key={keyOptionID(option)}
                        type="button"
                        onClick={() => setSelectedOptionID(keyOptionID(option))}
                        className={cn(
                          "flex w-full items-start gap-3 border-b border-border px-3 py-3 text-left last:border-b-0 hover:bg-muted/50",
                          active && "bg-muted",
                        )}
                      >
                        <div className={cn("mt-0.5 flex size-5 shrink-0 items-center justify-center rounded-full border", active ? "border-foreground bg-foreground text-background" : "border-border")}>
                          {active ? <Check className="size-3.5" /> : null}
                        </div>
                        <div className="min-w-0 flex-1">
                          <div className="flex flex-wrap items-center gap-2">
                            <p className="max-w-64 truncate text-sm font-medium">{option.key.name}</p>
                            <Badge variant="outline" className={cn("h-5 px-1.5 text-[10px]", keyStatusClass(option.key.status))}>
                              {keyStatusLabel(option.key.status)}
                            </Badge>
                            <Badge variant="outline" className="h-5 px-1.5 text-[10px]">
                              {option.bound_channel_count} 个渠道
                            </Badge>
                          </div>
                          <p className="mt-1 truncate text-xs text-muted-foreground">
                            {groupDisplay(option)} · 上游倍率 {formatRatio(option.key.group_ratio)}
                          </p>
                          {option.key.group_description ? (
                            <p className="mt-1 line-clamp-2 text-xs text-muted-foreground">{option.key.group_description}</p>
                          ) : null}
                          {option.key.model_limits_enabled && option.key.model_limits ? (
                            <p className="mt-1 line-clamp-1 text-xs text-muted-foreground">模型限制：{option.key.model_limits}</p>
                          ) : null}
                        </div>
                      </button>
                    )
                  })}
                </div>
              ))}
            </div>

            {selectedChannel && selectedOption ? (
              <div className="rounded-md border border-border bg-muted/30 px-3 py-2 text-xs">
                <div className="flex flex-wrap items-center gap-2">
                  <span className="font-medium text-foreground">{selectedChannel.name}</span>
                  <ArrowRight className="size-3.5 text-muted-foreground" />
                  <span className="font-medium text-foreground">{selectedOption.key.name}</span>
                </div>
                <p className="mt-1 text-muted-foreground">
                  原绑定：{selectedChannel.binding?.upstream_key_name || "未绑定"}。其他复用原 Key 的渠道不会被修改。
                </p>
                <p className="mt-1 text-muted-foreground">
                  上游倍率 {formatRatio(selectedOption.key.group_ratio)} · 下游分组 {downstreamChannelGroups(selectedChannel).map((group) => `${group} ${Object.hasOwn(selectedChannel.downstream_group_ratios ?? {}, group) ? formatRatio(selectedChannel.downstream_group_ratios?.[group]) : t("Not configured")}`).join("、") || "—"}
                </p>
                {selectedOption.key.status !== "active" ? (
                  <p className="mt-1 flex items-center gap-1 text-warning">
                    <AlertTriangle className="size-3.5" />
                    选中的 Key 当前不是启用状态。
                  </p>
                ) : null}
              </div>
            ) : null}
          </div>

          <SheetFooter>
            <Button type="button" onClick={bindSelectedKey} disabled={!selectedOption || bindingSaving}>
              {bindingSaving ? <Loader2 className="animate-spin" /> : <Save />}
              保存绑定
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      {confirmDialog}
    </div>
  )
}
