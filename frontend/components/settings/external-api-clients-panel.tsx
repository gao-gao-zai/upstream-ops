"use client"

import { useEffect, useState, type FormEvent } from "react"
import {
  Check,
  Clipboard,
  KeyRound,
  PencilLine,
  Plus,
  RotateCw,
  ShieldCheck,
  Trash2,
  Wifi,
} from "lucide-react"
import { toast } from "sonner"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { useConfirm } from "@/components/ui/confirm-dialog"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Checkbox } from "@/components/ui/checkbox"
import { Switch } from "@/components/ui/switch"
import { apiFetch } from "@/lib/api"
import type {
  ExternalAPIClient,
  ExternalAPIClientCreateResult,
  ExternalAPIClientInput,
  ExternalAPIKeyResult,
} from "@/lib/api-types"
import { relativeTime } from "@/lib/format"
import { useExternalAPIClients, useExternalAPIScopes } from "@/lib/queries"
import { cn } from "@/lib/utils"

interface FormState {
  name: string
  enabled: boolean
  maxConnections: string
  expiresAt: string
  scopes: string[]
}

function initialForm(
  client: ExternalAPIClient | null | undefined,
  defaultScopes: string[],
): FormState {
  return {
    name: client?.name ?? "",
    enabled: client?.enabled ?? true,
    maxConnections: String(client?.max_connections ?? 1),
    expiresAt: toDateTimeLocal(client?.expires_at),
    scopes: client?.scopes?.length ? client.scopes : defaultScopes,
  }
}

export function ExternalAPIClientsPanel() {
  const clients = useExternalAPIClients()
  const scopes = useExternalAPIScopes()
  const { confirm, dialog: confirmDialog } = useConfirm()
  const [formOpen, setFormOpen] = useState(false)
  const [editing, setEditing] = useState<ExternalAPIClient | null>(null)
  const [secret, setSecret] = useState<{ title: string; value: string } | null>(
    null,
  )
  const [busyID, setBusyID] = useState<number | null>(null)

  const enabledCount =
    clients.data?.filter((client) => client.enabled && !client.revoked_at)
      .length ?? 0
  const recentlyUsed =
    clients.data?.filter((client) => client.last_used_at).length ?? 0

  function openCreate() {
    setEditing(null)
    setFormOpen(true)
  }

  function openEdit(client: ExternalAPIClient) {
    setEditing(client)
    setFormOpen(true)
  }

  async function revoke(client: ExternalAPIClient) {
    const ok = await confirm({
      title: `撤销 ${client.name}？`,
      description:
        "撤销后该 API Key 将不能建立新连接，现有连接会在下一次心跳检查时关闭。",
      confirmLabel: "撤销",
      destructive: true,
    })
    if (!ok) return
    setBusyID(client.id)
    try {
      await apiFetch(`/external-clients/${client.id}`, { method: "DELETE" })
      toast.success(`已撤销 ${client.name}`)
      clients.refetch()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "撤销失败")
    } finally {
      setBusyID(null)
    }
  }

  async function rotate(client: ExternalAPIClient) {
    const ok = await confirm({
      title: `轮换 ${client.name} 的密钥？`,
      description:
        "旧密钥会立即失效。新密钥只显示一次，请先准备好更新外部程序配置。",
      confirmLabel: "轮换密钥",
      destructive: true,
    })
    if (!ok) return
    setBusyID(client.id)
    try {
      const result = await apiFetch<ExternalAPIKeyResult>(
        `/external-clients/${client.id}/rotate`,
        { method: "POST" },
      )
      setSecret({ title: `${client.name} 的新 API Key`, value: result.api_key })
      toast.success("密钥已轮换")
      clients.refetch()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "轮换失败")
    } finally {
      setBusyID(null)
    }
  }

  return (
    <section className="rounded-3xl border border-border/80 bg-muted/20 p-5">
      <div className="mb-5 flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
        <div className="space-y-1.5">
          <div className="flex items-center gap-2 text-sm font-semibold text-foreground">
            <KeyRound className="size-4 text-amber-600" />
            外部 API 客户端
          </div>
          <p className="max-w-3xl text-sm leading-6 text-muted-foreground">
            为外部程序创建独立机器凭据，可调用业务 REST API 或通过{" "}
            <code className="rounded bg-muted px-1 py-0.5 text-xs">
              /v1/events/ws
            </code>{" "}
            订阅事件。健康数据可从{" "}
            <code className="rounded bg-muted px-1 py-0.5 text-xs">
              /v1/health/overview
            </code>{" "}
            获取，具体调用能力由客户端权限决定。
          </p>
        </div>
        <Button
          size="sm"
          variant="outline"
          className="border-border bg-background"
          onClick={openCreate}
        >
          <Plus className="size-3.5" />
          新建客户端
        </Button>
      </div>

      <div className="mb-4 grid gap-3 md:grid-cols-3">
        <Metric title="客户端总数" value={String(clients.data?.length ?? 0)} />
        <Metric title="当前启用" value={String(enabledCount)} />
        <Metric
          title="已有连接记录"
          value={String(recentlyUsed)}
          hint="至少成功鉴权过一次"
        />
      </div>

      <div className="mb-4 rounded-2xl border border-sky-200 bg-sky-50/70 px-4 py-3 text-sm text-sky-950">
        <div className="flex items-start gap-2">
          <ShieldCheck className="mt-0.5 size-4 shrink-0 text-sky-700" />
          <p className="leading-6">
            新建和轮换后，完整 API Key
            只显示一次。服务端仅保存摘要，关闭密钥窗口后无法再次查看，只能重新轮换。
          </p>
        </div>
      </div>

      {clients.loading && !clients.data ? (
        <p className="text-sm text-muted-foreground">客户端加载中...</p>
      ) : clients.error && !clients.data ? (
        <p className="text-sm text-destructive">{clients.error}</p>
      ) : !clients.data || clients.data.length === 0 ? (
        <div className="rounded-2xl border border-dashed border-border bg-background/70 px-4 py-8 text-center">
          <KeyRound className="mx-auto size-6 text-muted-foreground" />
          <p className="mt-3 text-sm font-medium text-foreground">
            还没有外部 API 客户端
          </p>
          <p className="mt-1 text-xs text-muted-foreground">
            新建客户端并复制一次性 API Key，然后配置到外部订阅程序。
          </p>
          <Button className="mt-4" size="sm" onClick={openCreate}>
            <Plus className="size-3.5" />
            新建客户端
          </Button>
        </div>
      ) : (
        <div className="space-y-3">
          {clients.data.map((client) => (
            <ClientCard
              key={client.id}
              client={client}
              busy={busyID === client.id}
              onEdit={() => openEdit(client)}
              onRotate={() => rotate(client)}
              onRevoke={() => revoke(client)}
            />
          ))}
        </div>
      )}

      <ExternalClientFormDialog
        open={formOpen}
        onOpenChange={(open) => {
          setFormOpen(open)
          if (!open) setEditing(null)
        }}
        client={editing}
        scopeDefinitions={scopes.data ?? defaultScopeDefinitions}
        onSaved={(result) => {
          clients.refetch()
          if (result) {
            setSecret({
              title: `${result.client.name} 的 API Key`,
              value: result.api_key,
            })
          }
        }}
      />

      <SecretDialog secret={secret} onClose={() => setSecret(null)} />
      {confirmDialog}
    </section>
  )
}

function ClientCard({
  client,
  busy,
  onEdit,
  onRotate,
  onRevoke,
}: {
  client: ExternalAPIClient
  busy: boolean
  onEdit: () => void
  onRotate: () => void
  onRevoke: () => void
}) {
  const expired = client.expires_at
    ? new Date(client.expires_at).getTime() <= Date.now()
    : false
  const active = client.enabled && !client.revoked_at && !expired
  return (
    <div className="rounded-2xl border border-border bg-background/80 p-4">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
        <div className="min-w-0 space-y-3">
          <div className="flex items-start gap-3">
            <div
              className={cn(
                "mt-0.5 flex size-9 shrink-0 items-center justify-center rounded-xl border",
                active
                  ? "border-emerald-200 bg-emerald-50 text-emerald-700"
                  : "border-border bg-muted/40 text-muted-foreground",
              )}
            >
              <Wifi className="size-4" />
            </div>
            <div className="min-w-0">
              <div className="flex flex-wrap items-center gap-2">
                <p className="truncate text-sm font-semibold text-foreground">
                  {client.name}
                </p>
                <Badge
                  variant="outline"
                  className={cn(
                    "border-transparent",
                    active
                      ? "bg-emerald-50 text-emerald-700"
                      : "bg-slate-100 text-slate-500",
                  )}
                >
                  {client.revoked_at
                    ? "已撤销"
                    : expired
                      ? "已过期"
                      : client.enabled
                        ? "启用中"
                        : "已禁用"}
                </Badge>
                <Badge variant="outline" className="border-border bg-muted/40">
                  最多 {client.max_connections} 个连接
                </Badge>
              </div>
              <p className="mt-1 font-mono text-[11px] text-muted-foreground">
                Key ID: {client.key_id}
              </p>
            </div>
          </div>

          <div className="grid gap-x-6 gap-y-1 text-xs text-muted-foreground sm:grid-cols-2">
            <p>
              最近使用：
              {client.last_used_at ? relativeTime(client.last_used_at) : "从未"}
            </p>
            <p>
              过期时间：
              {client.expires_at
                ? new Date(client.expires_at).toLocaleString()
                : "永不过期"}
            </p>
          </div>
          <div className="flex flex-wrap gap-1.5">
            {client.scopes.map((scope) => (
              <Badge key={scope} variant="outline" className="bg-muted/30 font-mono text-[10px]">
                {scope}
              </Badge>
            ))}
          </div>
        </div>

        <div className="flex shrink-0 flex-wrap items-center gap-2">
          <Button size="sm" variant="outline" onClick={onEdit} disabled={busy}>
            <PencilLine className="size-3.5" />
            编辑
          </Button>
          <Button size="sm" variant="outline" onClick={onRotate} disabled={busy}>
            <RotateCw className={cn("size-3.5", busy && "animate-spin")} />
            轮换
          </Button>
          <Button
            size="sm"
            variant="ghost"
            className="text-destructive hover:bg-destructive/10 hover:text-destructive"
            onClick={onRevoke}
            disabled={busy || !!client.revoked_at}
          >
            <Trash2 className="size-3.5" />
            撤销
          </Button>
        </div>
      </div>
    </div>
  )
}

function ExternalClientFormDialog({
  open,
  onOpenChange,
  client,
  scopeDefinitions,
  onSaved,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  client: ExternalAPIClient | null
  scopeDefinitions: { scope: string; name: string; description: string }[]
  onSaved: (created?: ExternalAPIClientCreateResult) => void
}) {
  const [form, setForm] = useState<FormState>(() =>
    initialForm(
      client,
      defaultExternalScopes,
    ),
  )
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const isEdit = !!client

  useEffect(() => {
    if (open) {
      setForm(
        initialForm(
          client,
          defaultExternalScopes,
        ),
      )
      setError(null)
    }
  }, [open, client])

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    setError(null)
    const maxConnections = Number(form.maxConnections)
    if (!Number.isInteger(maxConnections) || maxConnections < 1 || maxConnections > 100) {
      setError("最大连接数必须是 1 到 100 的整数")
      return
    }
    if (form.scopes.length === 0) {
      setError("至少选择一个 API 权限")
      return
    }
    setSubmitting(true)
    try {
      const payload: ExternalAPIClientInput = {
        name: form.name.trim(),
        enabled: form.enabled,
        scopes: form.scopes,
        max_connections: maxConnections,
        expires_at: form.expiresAt
          ? new Date(form.expiresAt).toISOString()
          : null,
      }
      if (isEdit) {
        await apiFetch<ExternalAPIClient>(`/external-clients/${client.id}`, {
          method: "PUT",
          body: JSON.stringify(payload),
        })
        toast.success(`已更新 ${payload.name}`)
        onSaved()
      } else {
        const result = await apiFetch<ExternalAPIClientCreateResult>(
          "/external-clients",
          { method: "POST", body: JSON.stringify(payload) },
        )
        toast.success(`已创建 ${payload.name}`)
        onSaved(result)
      }
      onOpenChange(false)
    } catch (submitError) {
      setError(submitError instanceof Error ? submitError.message : "保存失败")
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-2xl">
        <DialogHeader>
          <DialogTitle>{isEdit ? "编辑外部 API 客户端" : "新建外部 API 客户端"}</DialogTitle>
          <DialogDescription>
            API Key 管理身份、权限、启用状态、过期时间和并发连接数。权限决定该客户端可以访问哪些外部 API。
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={submit} className="space-y-5">
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="external-client-name">客户端名称</Label>
              <Input
                id="external-client-name"
                value={form.name}
                onChange={(event) =>
                  setForm((current) => ({
                    ...current,
                    name: event.target.value,
                  }))
                }
                placeholder="例如：余额自动化程序"
                required
                disabled={submitting}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="external-client-connections">最大并发连接数</Label>
              <Input
                id="external-client-connections"
                type="number"
                min={1}
                max={100}
                value={form.maxConnections}
                onChange={(event) =>
                  setForm((current) => ({
                    ...current,
                    maxConnections: event.target.value,
                  }))
                }
                disabled={submitting}
              />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="external-client-expiry">过期时间（可选）</Label>
            <Input
              id="external-client-expiry"
              type="datetime-local"
              value={form.expiresAt}
              onChange={(event) =>
                setForm((current) => ({
                  ...current,
                  expiresAt: event.target.value,
                }))
              }
              disabled={submitting}
            />
          </div>

          <div className="space-y-2">
            <Label>API 权限</Label>
            <div className="grid gap-2 rounded-xl border border-border p-3 sm:grid-cols-2">
              {scopeDefinitions.map((definition) => {
                const checked = form.scopes.includes(definition.scope)
                return (
                  <label
                    key={definition.scope}
                    className="flex cursor-pointer items-start gap-2 rounded-lg p-2 hover:bg-muted/50"
                  >
                    <Checkbox
                      checked={checked}
                      onCheckedChange={(value) =>
                        setForm((current) => ({
                          ...current,
                          scopes:
                            value === true
                              ? [...current.scopes, definition.scope]
                              : current.scopes.filter(
                                  (scope) => scope !== definition.scope,
                                ),
                        }))
                      }
                      disabled={submitting}
                    />
                    <span className="min-w-0">
                      <span className="block text-sm font-medium text-foreground">
                        {definition.name}
                      </span>
                      <span className="block text-xs leading-5 text-muted-foreground">
                        {definition.description}
                      </span>
                    </span>
                  </label>
                )
              })}
            </div>
            {form.scopes.length === 0 ? (
              <p className="text-xs text-destructive">至少选择一个 API 权限</p>
            ) : null}
          </div>

          <div className="flex items-start justify-between gap-4 rounded-xl border border-border px-3 py-2.5">
            <div>
              <p className="text-sm font-medium text-foreground">启用客户端</p>
              <p className="mt-0.5 text-xs text-muted-foreground">
                禁用后不能建立新连接，现有连接会在心跳检查时关闭。
              </p>
            </div>
            <Switch
              checked={form.enabled}
              onCheckedChange={(enabled) =>
                setForm((current) => ({ ...current, enabled }))
              }
              disabled={submitting}
            />
          </div>

          {error ? (
            <p className="text-sm text-destructive" role="alert">
              {error}
            </p>
          ) : null}

          <DialogFooter>
            <Button
              type="button"
              variant="outline"
              onClick={() => onOpenChange(false)}
              disabled={submitting}
            >
              取消
            </Button>
            <Button type="submit" disabled={submitting}>
              {submitting ? "保存中..." : isEdit ? "保存修改" : "创建客户端"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

const defaultScopeDefinitions = [
  {
    scope: "events:subscribe",
    name: "事件订阅",
    description: "通过 WebSocket 订阅事件",
  },
  {
    scope: "channels:read",
    name: "渠道只读",
    description: "读取渠道配置和运行状态",
  },
  {
    scope: "channels:manage",
    name: "渠道管理",
    description: "创建、修改、删除和启停渠道",
  },
  {
    scope: "channels:operate",
    name: "渠道操作",
    description: "执行登录测试、同步、刷新、兑换、充值和订阅",
  },
  {
    scope: "channels:credentials:read",
    name: "渠道凭据只读",
    description: "读取渠道 API Key 元数据",
  },
  {
    scope: "channels:credentials:write",
    name: "渠道凭据明文",
    description: "配合密钥管理权限一次性揭示明文",
  },
  {
    scope: "channels:keys:manage",
    name: "上游密钥管理",
    description: "预览及确认创建、修改、轮换和删除所有上游账号的密钥，不含明文返回",
  },
  {
    scope: "downstream:read",
    name: "下游只读",
    description: "读取下游实例和渠道绑定信息",
  },
  {
    scope: "downstream:manage",
    name: "下游管理",
    description: "修改或删除下游配置",
  },
  {
    scope: "bindings:manage",
    name: "绑定管理",
    description: "创建、修改和删除上下游渠道绑定",
  },
  {
    scope: "rates:read",
    name: "倍率只读",
    description: "读取倍率分组和倍率变化历史",
  },
  {
    scope: "health:manage",
    name: "健康管理",
    description: "修改健康监控目标、设置和探测计划",
  },
  {
    scope: "health:operate",
    name: "健康操作",
    description: "立即执行健康采集和探测用量采集",
  },
  {
    scope: "strategy:read",
    name: "策略只读",
    description: "读取策略、计划和执行记录",
  },
  {
    scope: "strategy:manage",
    name: "策略管理",
    description: "修改策略并审批或拒绝计划",
  },
  {
    scope: "strategy:execute",
    name: "策略执行",
    description: "执行策略计划或单个动作",
  },
  {
    scope: "notifications:read",
    name: "通知只读",
    description: "读取通知日志和渠道元数据",
  },
  {
    scope: "notifications:manage",
    name: "通知管理",
    description: "管理通知渠道并执行测试",
  },
  {
    scope: "captcha:manage",
    name: "验证码管理",
    description: "管理验证码服务配置和余额刷新",
  },
  {
    scope: "margins:read",
    name: "毛利只读",
    description: "读取毛利汇总、趋势和明细",
  },
  {
    scope: "margins:operate",
    name: "毛利操作",
    description: "刷新或清算毛利数据",
  },
  {
    scope: "dashboard:read",
    name: "仪表盘只读",
    description: "读取仪表盘汇总和趋势",
  },
  {
    scope: "logs:read",
    name: "日志只读",
    description: "读取监控日志",
  },
  {
    scope: "settings:read",
    name: "设置只读",
    description: "读取脱敏后的运行设置",
  },
  {
    scope: "settings:manage",
    name: "设置管理",
    description: "修改允许外部管理的运行设置",
  },
  {
    scope: "health:read",
    name: "健康只读",
    description: "读取渠道健康概览、趋势和探测消费",
  },
]

const defaultExternalScopes = [
  "events:subscribe",
  "channels:read",
  "downstream:read",
  "rates:read",
  "health:read",
  "strategy:read",
  "margins:read",
  "dashboard:read",
  "logs:read",
  "notifications:read",
  "settings:read",
]

function SecretDialog({
  secret,
  onClose,
}: {
  secret: { title: string; value: string } | null
  onClose: () => void
}) {
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    setCopied(false)
  }, [secret])

  async function copy() {
    if (!secret) return
    try {
      await navigator.clipboard.writeText(secret.value)
      setCopied(true)
      toast.success("API Key 已复制")
    } catch {
      toast.error("复制失败，请手动选择并复制")
    }
  }

  return (
    <Dialog open={!!secret} onOpenChange={(open) => !open && onClose()}>
      <DialogContent
        className="sm:max-w-xl"
        showCloseButton={false}
        onEscapeKeyDown={(event) => event.preventDefault()}
        onPointerDownOutside={(event) => event.preventDefault()}
      >
        <DialogHeader>
          <DialogTitle>{secret?.title ?? "API Key"}</DialogTitle>
          <DialogDescription>
            这是唯一一次显示完整密钥。复制并保存到密码管理器或外部程序的安全配置中。
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-3">
          <div className="rounded-xl border border-amber-200 bg-amber-50 px-3 py-2 text-xs leading-5 text-amber-900">
            关闭后无法再次查看。若密钥丢失，请在客户端列表中执行轮换。
          </div>
          <div className="flex gap-2">
            <Input
              readOnly
              value={secret?.value ?? ""}
              className="font-mono text-xs"
              onFocus={(event) => event.currentTarget.select()}
            />
            <Button type="button" variant="outline" onClick={copy}>
              {copied ? <Check className="size-4" /> : <Clipboard className="size-4" />}
              {copied ? "已复制" : "复制"}
            </Button>
          </div>
        </div>
        <DialogFooter>
          <Button onClick={onClose}>我已保存，关闭</Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}

function Metric({
  title,
  value,
  hint,
}: {
  title: string
  value: string
  hint?: string
}) {
  return (
    <div className="rounded-2xl border border-border bg-background/80 px-4 py-3">
      <p className="text-[11px] text-muted-foreground">{title}</p>
      <p className="mt-1 text-sm font-semibold text-foreground">{value}</p>
      {hint ? (
        <p className="mt-1 text-[11px] text-muted-foreground">{hint}</p>
      ) : null}
    </div>
  )
}

function toDateTimeLocal(value?: string | null) {
  if (!value) return ""
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return ""
  const offset = date.getTimezoneOffset() * 60_000
  return new Date(date.getTime() - offset).toISOString().slice(0, 16)
}
