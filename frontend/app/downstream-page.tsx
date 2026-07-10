"use client"

import { useEffect, useState, type FormEvent } from "react"
import { CheckCircle2, Loader2, PlugZap, Save, Trash2, XCircle } from "lucide-react"
import { toast } from "sonner"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { Switch } from "@/components/ui/switch"
import { useConfirm } from "@/components/ui/confirm-dialog"
import { apiFetch } from "@/lib/api"
import type { Downstream, DownstreamProbeResult } from "@/lib/api-types"
import { absoluteTime } from "@/lib/format"

interface FormState {
  name: string
  site_url: string
  user_id: string
  access_token: string
  enabled: boolean
}

const emptyForm: FormState = {
  name: "下游 NewAPI",
  site_url: "",
  user_id: "",
  access_token: "",
  enabled: true,
}

export default function DownstreamPage() {
  const { confirm, dialog: confirmDialog } = useConfirm()
  const [item, setItem] = useState<Downstream | null>(null)
  const [form, setForm] = useState<FormState>(emptyForm)
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [testing, setTesting] = useState(false)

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
      } : emptyForm)
    } catch (error) {
      toast.error((error as Error).message || "加载下游配置失败")
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    void load()
  }, [])

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!item && !form.access_token.trim()) {
      toast.error("首次保存必须填写系统访问令牌")
      return
    }
    setSaving(true)
    try {
      const saved = await apiFetch<Downstream>("/downstream", {
        method: "PUT",
        body: JSON.stringify(form),
      })
      setItem(saved)
      setForm((current) => ({ ...current, access_token: "" }))
      toast.success("下游配置已保存")
    } catch (error) {
      toast.error((error as Error).message || "保存下游配置失败")
    } finally {
      setSaving(false)
    }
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

  return (
    <div className="mx-auto w-full max-w-3xl space-y-3">
      <div className="flex items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold text-foreground">下游 NewAPI</h1>
          <p className="text-xs text-muted-foreground">当前安装仅管理一套下游实例</p>
        </div>
        {item ? (
          <Badge variant="outline" className={item.last_error ? "text-danger" : item.last_test_at ? "text-success" : "text-muted-foreground"}>
            {item.last_error ? <XCircle className="size-3" /> : <CheckCircle2 className="size-3" />}
            {item.last_error ? "连接异常" : item.last_test_at ? "连接正常" : "尚未测试"}
          </Badge>
        ) : null}
      </div>

      <Card className="border border-border shadow-none">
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
                <div className="space-y-1.5">
                  <Label htmlFor="downstream-user-id">Root User ID</Label>
                  <Input id="downstream-user-id" value={form.user_id} onChange={(event) => setForm({ ...form, user_id: event.target.value })} required />
                </div>
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="downstream-url">站点地址</Label>
                <Input id="downstream-url" type="url" placeholder="https://newapi.example.com" value={form.site_url} onChange={(event) => setForm({ ...form, site_url: event.target.value })} required />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="downstream-token">系统访问令牌</Label>
                <Input id="downstream-token" type="password" autoComplete="new-password" placeholder={item?.has_access_token ? "留空表示不修改" : "填写 Root 用户的系统访问令牌"} value={form.access_token} onChange={(event) => setForm({ ...form, access_token: event.target.value })} />
              </div>
              <div className="flex items-center justify-between rounded-md border border-border px-3 py-2.5">
                <Label htmlFor="downstream-enabled">启用下游</Label>
                <Switch id="downstream-enabled" checked={form.enabled} onCheckedChange={(enabled) => setForm({ ...form, enabled })} />
              </div>

              {item?.last_test_at ? (
                <div className="rounded-md bg-muted/40 px-3 py-2 text-xs text-muted-foreground">
                  最近测试：{absoluteTime(item.last_test_at)}
                  {item.remote_version ? ` · ${item.remote_version}` : ""}
                  {item.remote_role != null ? item.remote_role >= 100 ? " · Root" : ` · 角色 ${item.remote_role}` : ""}
                  {item.last_error ? <p className="mt-1 text-danger">{item.last_error}</p> : null}
                </div>
              ) : null}

              <div className="flex flex-wrap justify-end gap-2">
                {item ? (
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
      </Card>
      {confirmDialog}
    </div>
  )
}
