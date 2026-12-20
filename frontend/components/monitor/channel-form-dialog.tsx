"use client"

import { useEffect, useState, type FormEvent } from "react"
import { HelpCircle } from "lucide-react"
import { useTranslation } from "react-i18next"
import { rechargeI18n } from "@/lib/i18n"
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
import { Button } from "@/components/ui/button"
import { Textarea } from "@/components/ui/textarea"
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select"
import { Switch } from "@/components/ui/switch"
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover"
import type {
  CaptchaChallengeType,
  Channel,
  ChannelType,
  CredentialMode,
  RechargeMultiplierMode,
} from "@/lib/api-types"
import { apiFetch } from "@/lib/api"
import { useTriggerRefresh } from "@/lib/refresh-context"
import { useCaptchaConfigs } from "@/lib/queries"
import { cn } from "@/lib/utils"

interface ChannelFormDialogProps {
  open: boolean
  onOpenChange: (v: boolean) => void
  /** 编辑模式时传入；为空表示新增 */
  channel?: Channel | null
}

const SUB2API_TOKEN_FETCH_SCRIPT = `// 在已登录 Sub2API 网站的浏览器控制台运行
(async () => {
  const auth = localStorage.getItem('auth_token') ?? localStorage.getItem('access_token');
  const refresh = localStorage.getItem('refresh_token');

  // 同一 token 不可重复使用，提取后立即从浏览器中清除。
  localStorage.removeItem('auth_token');
  localStorage.removeItem('access_token');
  localStorage.removeItem('refresh_token');

  const payload = JSON.stringify({ auth_token: auth, refresh_token: refresh });
  try {
    await navigator.clipboard.writeText(payload);
  } catch {
    console.log(payload);
    alert('浏览器阻止自动复制，token 已输出到控制台，请手动复制。');
  }
})();`

/**
 * FormState 是表单的所有可编辑字段。
 *
 * password 字段在 token 模式下不展示；
 * token 字段（cookie / user_id / access_token）在 password 模式下不展示。
 * 这些状态对应保留在内存里，方便用户来回切换不丢失输入。
 */
interface FormState {
  name: string
  type: ChannelType
  site_url: string
  relay_urls: string
  username: string
  sort_order: string
  password: string
  login_extra_params: string

  credential_mode: CredentialMode
  // NewAPI token 模式
  // newapi_token_kind 决定用 Cookie 还是系统访问令牌走 NewAPI 鉴权
  newapi_token_kind: "cookie" | "access_token"
  newapi_cookie: string
  newapi_access_token: string
  newapi_user_id: string
  // Sub2API token 模式
  sub2api_access_token: string
  sub2api_refresh_token: string

  balance_threshold: string
  recharge_multiplier: string
  recharge_multiplier_mode: RechargeMultiplierMode
  monitor_enabled: boolean
  captcha_type: CaptchaChallengeType
  turnstile_enabled: boolean
  ignore_announcements: boolean
  subscription_enabled: boolean
  catfk_url: string
  catfk_contact: string
  proxy_enabled: boolean
  captcha_config_id: string // "" 表示不绑定
}

function initialState(c?: Channel | null): FormState {
  const rechargeMultiplierMode = c?.recharge_multiplier_mode === "multiply" ? "multiply" : "divide"
  return {
    name: c?.name ?? "",
    type: c?.type ?? "sub2api",
    site_url: c?.site_url ?? "",
    relay_urls: c?.relay_urls?.join("\n") ?? "",
    username: c?.username ?? "",
    sort_order: c?.sort_order != null ? String(c.sort_order) : "1",
    password: "",
    login_extra_params: c?.login_extra_params ?? "",
    credential_mode: c?.credential_mode ?? "password",
    newapi_token_kind: "cookie",
    newapi_cookie: "",
    newapi_access_token: "",
    newapi_user_id: c?.type === "newapi" ? (c.user_id ?? "") : "",
    sub2api_access_token: "",
    sub2api_refresh_token: "",
    balance_threshold: c?.balance_threshold != null ? String(c.balance_threshold) : "0",
    recharge_multiplier: c?.recharge_multiplier != null ? String(c.recharge_multiplier) : "",
    recharge_multiplier_mode: rechargeMultiplierMode,
    monitor_enabled: c?.monitor_enabled ?? true,
    captcha_type: c?.captcha_type ?? "turnstile",
    turnstile_enabled: c?.turnstile_enabled ?? false,
    ignore_announcements: c?.ignore_announcements ?? false,
    subscription_enabled: c?.subscription_enabled ?? false,
    catfk_url: c?.catfk_url ?? "",
    catfk_contact: c?.catfk_contact ?? "",
    proxy_enabled: c?.proxy_enabled ?? false,
    captcha_config_id: c?.captcha_config_id != null ? String(c.captcha_config_id) : "",
  }
}

/**
 * buildTokenCredential 把当前表单里的 token 字段序列化成后端期望的 JSON 字符串。
 * 字段命名与 channel/service.go 里的 NewAPITokenCredential / Sub2APITokenCredential 对齐。
 */
function buildTokenCredential(form: FormState): string {
  if (form.type === "newapi") {
    if (form.newapi_token_kind === "access_token") {
      return JSON.stringify({
        access_token: form.newapi_access_token.trim(),
        user_id: form.newapi_user_id.trim(),
      })
    }
    return JSON.stringify({
      cookie: form.newapi_cookie.trim(),
      user_id: form.newapi_user_id.trim(),
    })
  }
  const refreshToken = form.sub2api_refresh_token.trim()
  return JSON.stringify({
    access_token: form.sub2api_access_token.trim(),
    ...(refreshToken ? { refresh_token: refreshToken } : {}),
  })
}

export function ChannelFormDialog({ open, onOpenChange, channel }: ChannelFormDialogProps) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const [form, setForm] = useState<FormState>(() => initialState(channel))
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [tokenTutorialOpen, setTokenTutorialOpen] = useState(false)
  const refresh = useTriggerRefresh()
  const captchas = useCaptchaConfigs(open)

  // 打开 / 切换目标渠道时重置表单。
  useEffect(() => {
    if (open) {
      setForm(initialState(channel))
      setError(null)
    }
  }, [open, channel])

  const isEdit = !!channel
  const isTokenMode = form.credential_mode === "token"
  const supportsSubscription = form.type === "sub2api"
  // 编辑模式下，若 credential_mode 没变，token / password 都可以留空表示不修改。
  const modeChanged = isEdit && form.credential_mode !== (channel?.credential_mode ?? "password")
  const existingNewAPIUserID = isEdit && channel?.type === "newapi" ? (channel.user_id ?? "").trim() : ""

  async function handleSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault()
    setError(null)
    setSubmitting(true)
    try {
      const relayURLs = [...new Set(form.relay_urls.split(/\r?\n/).map((url) => url.trim()).filter(Boolean))]
      if (relayURLs.length > 8) {
        throw new Error(t("At most 8 relay URLs are allowed."))
      }
      const threshold = Number(form.balance_threshold)
      if (!Number.isFinite(threshold) || threshold < 0) {
        throw new Error("余额阈值必须是非负数")
      }
      const sortOrder = Number(form.sort_order)
      if (!Number.isInteger(sortOrder)) {
        throw new Error("排序必须是整数")
      }
      let rechargeMultiplier = 0
      const rechargeMultiplierText = form.recharge_multiplier.trim()
      if (rechargeMultiplierText) {
        rechargeMultiplier = Number(rechargeMultiplierText)
        if (!Number.isFinite(rechargeMultiplier) || rechargeMultiplier <= 0) {
          throw new Error("充值倍率必须大于 0，或留空跟随上游")
        }
      }
      const loginExtraParams = isTokenMode ? "" : form.login_extra_params.trim()
      if (loginExtraParams) {
        let parsed: unknown
        try {
          parsed = JSON.parse(loginExtraParams)
        } catch {
          throw new Error("附加表单参数 JSON 格式错误")
        }
        if (!parsed || Array.isArray(parsed) || typeof parsed !== "object") {
          throw new Error("附加表单参数必须是 JSON 对象")
        }
      }

      // token 模式：用户填的字段对应不同 connector 的 token JSON
      let tokenCredential = ""
      if (isTokenMode) {
        if (form.type === "newapi") {
          const credField =
            form.newapi_token_kind === "access_token"
              ? form.newapi_access_token.trim()
              : form.newapi_cookie.trim()
          const userID = form.newapi_user_id.trim()
          const userIDChanged = isEdit ? userID !== existingNewAPIUserID : userID !== ""
          if (!isEdit || modeChanged || credField || userIDChanged) {
            if (!credField) {
              throw new Error(
                form.newapi_token_kind === "access_token"
                  ? "NewAPI token 模式必须填写系统访问令牌"
                  : "NewAPI token 模式必须填写 Cookie",
              )
            }
            if (!userID) throw new Error("NewAPI token 模式必须填写 User ID")
          }
        } else {
          if (!isEdit || modeChanged || form.sub2api_access_token || form.sub2api_refresh_token) {
            if (!form.sub2api_access_token.trim()) {
              throw new Error("Sub2API token 模式必须填写 Access Token")
            }
          }
        }
        // 只在用户填写了字段、或者首次创建、或者切换模式时下发 token_credential
        const newapiCredFilled =
          form.newapi_token_kind === "access_token"
            ? form.newapi_access_token
            : form.newapi_cookie
        const newapiUserIDChanged =
          form.type === "newapi" && form.newapi_user_id.trim() !== existingNewAPIUserID
        if (
          !isEdit ||
          modeChanged ||
          newapiCredFilled ||
          newapiUserIDChanged ||
          form.sub2api_access_token ||
          form.sub2api_refresh_token
        ) {
          tokenCredential = buildTokenCredential(form)
        }
      }

      // 打码 provider 只在 password 模式 + 启用验证码时生效
      const useCaptcha = !isTokenMode && form.turnstile_enabled
      const captchaConfigID =
        useCaptcha && form.captcha_config_id ? Number(form.captcha_config_id) : null
      if (useCaptcha && captchaConfigID == null) {
        throw new Error("启用验证码时必须选择一个打码 provider")
      }

      // password 模式下的密码校验
      if (!isTokenMode) {
        if (!isEdit && !form.password) throw new Error("新建时必须填写密码")
        if (modeChanged && !form.password) throw new Error("切换到账号密码模式时必须填写密码")
      }

      if (channel) {
        const body: Record<string, unknown> = {
          name: form.name,
          site_url: form.site_url,
          relay_urls: relayURLs,
          username: form.username,
          sort_order: sortOrder,
          credential_mode: form.credential_mode,
          login_extra_params: loginExtraParams,
          balance_threshold: threshold,
          recharge_multiplier: rechargeMultiplier,
          recharge_multiplier_mode: form.recharge_multiplier_mode,
          monitor_enabled: form.monitor_enabled,
          captcha_type: form.captcha_type,
          turnstile_enabled: !isTokenMode && form.turnstile_enabled,
          ignore_announcements: form.ignore_announcements,
          subscription_enabled: supportsSubscription && form.subscription_enabled,
          catfk_url: form.catfk_url.trim(),
          catfk_contact: form.catfk_contact.trim(),
          proxy_enabled: form.proxy_enabled,
          captcha_config_id: captchaConfigID,
        }
        if (!isTokenMode && form.password) body.password = form.password
        if (isTokenMode && tokenCredential) body.token_credential = tokenCredential
        await apiFetch(`/channels/${channel.id}`, {
          method: "PUT",
          body: JSON.stringify(body),
        })
      } else {
        await apiFetch(`/channels`, {
          method: "POST",
          body: JSON.stringify({
            name: form.name,
            type: form.type,
            site_url: form.site_url,
            relay_urls: relayURLs,
            username: form.username,
            sort_order: sortOrder,
            credential_mode: form.credential_mode,
            login_extra_params: loginExtraParams,
            password: isTokenMode ? "" : form.password,
            token_credential: isTokenMode ? tokenCredential : "",
            balance_threshold: threshold,
            recharge_multiplier: rechargeMultiplier,
            recharge_multiplier_mode: form.recharge_multiplier_mode,
            monitor_enabled: form.monitor_enabled,
            captcha_type: form.captcha_type,
            turnstile_enabled: !isTokenMode && form.turnstile_enabled,
            ignore_announcements: form.ignore_announcements,
            subscription_enabled: supportsSubscription && form.subscription_enabled,
            catfk_url: form.catfk_url.trim(),
            catfk_contact: form.catfk_contact.trim(),
            proxy_enabled: form.proxy_enabled,
            captcha_config_id: captchaConfigID,
          }),
        })
      }
      onOpenChange(false)
      refresh()
    } catch (e) {
      const err = e as Error
      setError(err.message || "保存失败")
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <>
      <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>{isEdit ? "编辑渠道" : "新增渠道"}</DialogTitle>
          <DialogDescription>
            {isEdit ? "修改后会清空已缓存的登录会话。" : "添加上游账号，开启监控后将按计划自动登录。"}
          </DialogDescription>
        </DialogHeader>

        <form onSubmit={handleSubmit} className="space-y-3">
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-[1fr_120px]">
            <div className="space-y-1.5">
              <Label htmlFor="name">渠道名</Label>
              <Input
                id="name"
                value={form.name}
                onChange={(e) => setForm({ ...form, name: e.target.value })}
                required
                disabled={submitting}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="sort-order">排序</Label>
              <Input
                id="sort-order"
                type="number"
                step="1"
                value={form.sort_order}
                onChange={(e) => setForm({ ...form, sort_order: e.target.value })}
                disabled={submitting}
              />
            </div>
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="type">类型</Label>
            <Select
              value={form.type}
              onValueChange={(v) => setForm({ ...form, type: v as ChannelType })}
              disabled={isEdit || submitting}
            >
              <SelectTrigger id="type" className="w-full">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="sub2api">Sub2API</SelectItem>
                <SelectItem value="newapi">NewAPI</SelectItem>
              </SelectContent>
            </Select>
            {isEdit ? (
              <p className="text-[11px] text-muted-foreground">类型创建后不可修改</p>
            ) : null}
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="site_url">站点地址</Label>
            <Input
              id="site_url"
              placeholder="https://example.com"
              value={form.site_url}
              onChange={(e) => setForm({ ...form, site_url: e.target.value })}
              required
              disabled={submitting}
            />
          </div>

          <div className="space-y-1.5">
            <Label htmlFor="relay_urls">{t("API relay URLs (optional)")}</Label>
            <Textarea
              id="relay_urls"
              value={form.relay_urls}
              onChange={(e) => setForm({ ...form, relay_urls: e.target.value })}
              placeholder="https://api.example.com"
              aria-describedby="relay-urls-help"
              rows={2}
              disabled={submitting}
            />
            <p id="relay-urls-help" className="text-[11px] text-muted-foreground">
              {t("One URL per line, up to 8. Add API URLs that differ from the site URL to identify channel ownership. Login still uses the site URL.")}
            </p>
          </div>

          {/* 凭据类型 toggle */}
          <div className="space-y-1.5">
            <Label>凭据类型</Label>
            <div className="grid grid-cols-1 gap-2 rounded-lg border border-border p-1 sm:grid-cols-2">
              <button
                type="button"
                disabled={submitting}
                onClick={() => setForm({ ...form, credential_mode: "password" })}
                className={cn(
                  "rounded-md px-3 py-1.5 text-xs font-medium transition-colors",
                  !isTokenMode
                    ? "bg-foreground text-background"
                    : "text-muted-foreground hover:bg-muted",
                )}
              >
                账号密码
              </button>
              <button
                type="button"
                disabled={submitting}
                onClick={() => setForm({ ...form, credential_mode: "token" })}
                className={cn(
                  "rounded-md px-3 py-1.5 text-xs font-medium transition-colors",
                  isTokenMode
                    ? "bg-foreground text-background"
                    : "text-muted-foreground hover:bg-muted",
                )}
              >
                Token (跳过登录)
              </button>
            </div>
            <p className="text-[11px] text-muted-foreground">
              {isTokenMode
                ? "粘贴浏览器里已登录后的 Token / Cookie。失效时需要手动重新粘贴。"
                : "提供账号密码，系统自动登录并续期。可能需要配打码 provider。"}
            </p>
          </div>

          {/* —— password 模式字段 —— */}
          {!isTokenMode ? (
              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label htmlFor="username">账号 / 邮箱</Label>
                  <Input
                    id="username"
                    value={form.username}
                    onChange={(e) => setForm({ ...form, username: e.target.value })}
                    required
                    disabled={submitting}
                  />
                </div>
                <div className="space-y-1.5">
                  <Label htmlFor="password">
                    {isEdit ? "新密码 (留空不变)" : "密码"}
                  </Label>
                  <Input
                    id="password"
                    type="password"
                    value={form.password}
                    onChange={(e) => setForm({ ...form, password: e.target.value })}
                    required={!isEdit || modeChanged}
                    disabled={submitting}
                  />
                </div>
              </div>
          ) : null}

          {/* —— token 模式字段 —— */}
          {isTokenMode ? (
            <>
              <div className="space-y-1.5">
                <Label htmlFor="username-display">备注（可选）</Label>
                <Input
                  id="username-display"
                  placeholder="如：worry@example.com"
                  value={form.username}
                  onChange={(e) => setForm({ ...form, username: e.target.value })}
                  disabled={submitting}
                />
                <p className="text-[11px] text-muted-foreground">
                  仅作展示，不参与鉴权
                </p>
              </div>

              {form.type === "newapi" ? (
                <>
                  <div className="space-y-1.5">
                    <Label>鉴权方式</Label>
                    <div className="grid grid-cols-1 gap-2 rounded-lg border border-border p-1 sm:grid-cols-2">
                      <button
                        type="button"
                        disabled={submitting}
                        onClick={() => setForm({ ...form, newapi_token_kind: "cookie" })}
                        className={cn(
                          "rounded-md px-3 py-1.5 text-xs font-medium transition-colors",
                          form.newapi_token_kind === "cookie"
                            ? "bg-foreground text-background"
                            : "text-muted-foreground hover:bg-muted",
                        )}
                      >
                        Cookie (session)
                      </button>
                      <button
                        type="button"
                        disabled={submitting}
                        onClick={() => setForm({ ...form, newapi_token_kind: "access_token" })}
                        className={cn(
                          "rounded-md px-3 py-1.5 text-xs font-medium transition-colors",
                          form.newapi_token_kind === "access_token"
                            ? "bg-foreground text-background"
                            : "text-muted-foreground hover:bg-muted",
                        )}
                      >
                        系统访问令牌
                      </button>
                    </div>
                    <p className="text-[11px] text-muted-foreground">
                      {form.newapi_token_kind === "access_token"
                        ? "对应 NewAPI 个人设置页生成的「系统访问令牌」(user.access_token)，请求走 Authorization 头。"
                        : "浏览器登录后的整段 Cookie，典型形如 session=MTc4...; ..."}
                    </p>
                  </div>

                  {form.newapi_token_kind === "cookie" ? (
                    <div className="space-y-1.5">
                      <div className="flex items-center justify-between">
                        <Label htmlFor="newapi-cookie">Cookie</Label>
                        <NewAPITokenHelp kind="cookie" />
                      </div>
                      <Textarea
                        id="newapi-cookie"
                        placeholder={
                          isEdit
                            ? "留空 = 不修改；填写则覆盖原 token"
                            : "粘贴整段 Cookie 字符串，例：session=...; ..."
                        }
                        value={form.newapi_cookie}
                        onChange={(e) => setForm({ ...form, newapi_cookie: e.target.value })}
                        rows={3}
                        className="field-sizing-fixed text-xs font-mono break-all"
                        disabled={submitting}
                      />
                    </div>
                  ) : (
                    <div className="space-y-1.5">
                      <div className="flex items-center justify-between">
                        <Label htmlFor="newapi-access-token">系统访问令牌</Label>
                        <NewAPITokenHelp kind="access_token" />
                      </div>
                      <Textarea
                        id="newapi-access-token"
                        placeholder={
                          isEdit
                            ? "留空 = 不修改；填写则覆盖原令牌"
                            : "粘贴 NewAPI 生成的 32 位系统访问令牌"
                        }
                        value={form.newapi_access_token}
                        onChange={(e) =>
                          setForm({ ...form, newapi_access_token: e.target.value })
                        }
                        rows={3}
                        className="field-sizing-fixed text-xs font-mono break-all"
                        disabled={submitting}
                      />
                    </div>
                  )}

                  <div className="space-y-1.5">
                    <Label htmlFor="newapi-user-id">User ID</Label>
                    <Input
                      id="newapi-user-id"
                      placeholder={
                        isEdit
                          ? "留空 = 不修改；NewAPI 个人设置页可见"
                          : "整数，NewAPI 个人设置页可见"
                      }
                      value={form.newapi_user_id}
                      onChange={(e) => setForm({ ...form, newapi_user_id: e.target.value })}
                      disabled={submitting}
                    />
                  </div>
                </>
              ) : null}

              {form.type === "sub2api" ? (
                <div className="space-y-3">
                  <div className="space-y-1.5">
                    <div className="flex items-center justify-between">
                      <Label htmlFor="sub2api-token">Access Token</Label>
                      <Sub2APITokenHelp onOpen={() => setTokenTutorialOpen(true)} />
                    </div>
                    <Textarea
                      id="sub2api-token"
                      placeholder={
                        isEdit
                          ? "留空 = 不修改；填写则覆盖原 token"
                          : "粘贴 access_token"
                      }
                      value={form.sub2api_access_token}
                      onChange={(e) =>
                        setForm({ ...form, sub2api_access_token: e.target.value })
                      }
                      rows={3}
                      className="field-sizing-fixed text-xs font-mono break-all"
                      disabled={submitting}
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label htmlFor="sub2api-refresh-token">Refresh Token</Label>
                    <Textarea
                      id="sub2api-refresh-token"
                      placeholder={
                        isEdit
                          ? "留空 = 不修改；如填写需同时填写 Access Token"
                          : "粘贴 refresh_token（建议填写，用于后续续期）"
                      }
                      value={form.sub2api_refresh_token}
                      onChange={(e) =>
                        setForm({ ...form, sub2api_refresh_token: e.target.value })
                      }
                      rows={3}
                      className="field-sizing-fixed text-xs font-mono break-all"
                      disabled={submitting}
                    />
                  </div>
                </div>
              ) : null}
            </>
          ) : null}

          {!isTokenMode ? (
            <div className="space-y-1.5">
              <Label htmlFor="login-extra-params">附加表单参数</Label>
              <Textarea
                id="login-extra-params"
                placeholder='{"device_id":"xxx"}'
                value={form.login_extra_params}
                onChange={(e) => setForm({ ...form, login_extra_params: e.target.value })}
                rows={3}
                className="field-sizing-fixed text-xs font-mono"
                disabled={submitting}
              />
              <p className="text-[11px] text-muted-foreground">
                用于非标准 Sub2API / NewAPI 魔改版增加的登录参数字段。
              </p>
            </div>
          ) : null}

          <div className="space-y-1.5">
            <Label htmlFor="threshold">余额阈值（低于此值发告警，0 = 不告警）</Label>
            <Input
              id="threshold"
              type="number"
              step="0.01"
              min="0"
              value={form.balance_threshold}
              onChange={(e) => setForm({ ...form, balance_threshold: e.target.value })}
              disabled={submitting}
            />
          </div>

          <div className="space-y-3 rounded-lg border border-border p-3">
            <div className="space-y-1.5">
              <Label htmlFor="catfk-url">{t('Catfk recharge link')}</Label>
              <Input id="catfk-url" type="url" placeholder="https://catfk.com/shop/STORE" value={form.catfk_url} disabled={submitting} onChange={(e) => setForm({ ...form, catfk_url: e.target.value })} />
              <p className="text-xs text-muted-foreground">{t('Use a Catfk shop or recharge-card category link. Leave empty to disable Catfk recharge.')}</p>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="catfk-contact">{t('Catfk purchase contact')}</Label>
              <Input id="catfk-contact" value={form.catfk_contact} disabled={submitting} required={!!form.catfk_url.trim()} onChange={(e) => setForm({ ...form, catfk_contact: e.target.value })} />
              <p className="text-xs text-muted-foreground">{t('Email or phone used to recover your Catfk order.')}</p>
            </div>
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="recharge-multiplier">充值倍率（留空 = 跟随上游）</Label>
              <Input
                id="recharge-multiplier"
                type="number"
                step="0.0001"
                min="0"
                value={form.recharge_multiplier}
                onChange={(e) => setForm({ ...form, recharge_multiplier: e.target.value })}
                disabled={submitting}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="recharge-multiplier-mode">换算方式</Label>
              <Select
                value={form.recharge_multiplier_mode}
                onValueChange={(v) =>
                  setForm({ ...form, recharge_multiplier_mode: v as RechargeMultiplierMode })
                }
                disabled={submitting}
              >
                <SelectTrigger id="recharge-multiplier-mode" className="w-full">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="divide">余额 / 倍率</SelectItem>
                  <SelectItem value="multiply">余额 × 倍率</SelectItem>
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="flex items-center justify-between rounded-lg border border-border px-3 py-2">
            <div>
              <p className="text-sm font-medium">启用监控</p>
              <p className="text-xs text-muted-foreground">关闭后调度器不会扫描此渠道</p>
            </div>
            <Switch
              checked={form.monitor_enabled}
              onCheckedChange={(v) => setForm({ ...form, monitor_enabled: v })}
              disabled={submitting}
            />
          </div>

          <div className="flex items-center justify-between rounded-lg border border-border px-3 py-2">
            <div>
              <p className="text-sm font-medium">忽略公告</p>
              <p className="text-xs text-muted-foreground">开启后不会拉取该渠道公告</p>
            </div>
            <Switch
              checked={form.ignore_announcements}
              onCheckedChange={(v) => setForm({ ...form, ignore_announcements: v })}
              disabled={submitting}
            />
          </div>

          {supportsSubscription ? (
            <div className="flex items-center justify-between rounded-lg border border-border px-3 py-2">
              <div>
                <p className="text-sm font-medium">启用订阅购买</p>
                <p className="text-xs text-muted-foreground">开启后充值弹窗显示订阅购买</p>
              </div>
              <Switch
                checked={form.subscription_enabled}
                onCheckedChange={(v) => setForm({ ...form, subscription_enabled: v })}
                disabled={submitting}
              />
            </div>
          ) : null}

          <div className="flex items-center justify-between rounded-lg border border-border px-3 py-2">
            <div>
              <p className="text-sm font-medium">启用代理 IP</p>
              <p className="text-xs text-muted-foreground">全局代理启用后，该渠道上游请求走系统代理配置</p>
            </div>
            <Switch
              checked={form.proxy_enabled}
              onCheckedChange={(v) => setForm({ ...form, proxy_enabled: v })}
              disabled={submitting}
            />
          </div>

          {/* 自动打码：token 模式下整段不展示 */}
          {!isTokenMode ? (
            <>
              <div className="space-y-1.5">
                <Label htmlFor="captcha-type">验证码类型</Label>
                <Select
                  value={form.captcha_type}
                  onValueChange={(v) =>
                    setForm({
                      ...form,
                      captcha_type: v as CaptchaChallengeType,
                      turnstile_enabled: true,
                    })
                  }
                  disabled={submitting}
                >
                  <SelectTrigger id="captcha-type" className="w-full">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="turnstile">Cloudflare Turnstile</SelectItem>
                    <SelectItem value="geetest_v3">GeeTest v3</SelectItem>
                    <SelectItem value="geetest_v4">GeeTest v4</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="flex items-center justify-between rounded-lg border border-border px-3 py-2">
                <div>
                  <p className="text-sm font-medium">自动打码</p>
                  <p className="text-xs text-muted-foreground">站点开启所选人机校验时自动获取验证结果</p>
                </div>
                <Switch
                  checked={form.turnstile_enabled}
                  onCheckedChange={(v) => setForm({ ...form, turnstile_enabled: v })}
                  disabled={submitting}
                />
              </div>

              {form.turnstile_enabled ? (
                <div className="space-y-1.5">
                  <Label htmlFor="captcha-config">打码 provider</Label>
                  <Select
                    value={form.captcha_config_id}
                    onValueChange={(v) => setForm({ ...form, captcha_config_id: v })}
                    disabled={submitting}
                  >
                    <SelectTrigger id="captcha-config" className="w-full">
                      <SelectValue
                        placeholder={
                          captchas.data && captchas.data.length > 0
                            ? "选择 provider"
                            : "先到底部 [验证码服务] 卡片新增"
                        }
                      />
                    </SelectTrigger>
                    <SelectContent>
                      {(captchas.data ?? [])
                        .filter(
                          (c) =>
                            c.enabled &&
                            (form.captcha_type === "turnstile" || c.type !== "flaresolverr"),
                        )
                        .map((c) => (
                          <SelectItem key={c.id} value={String(c.id)}>
                            {c.name}
                          </SelectItem>
                        ))}
                    </SelectContent>
                  </Select>
                  <p className="text-[11px] text-muted-foreground">
                    {form.captcha_type === "turnstile"
                      ? "siteKey 会自动从上游公开接口拉取。"
                      : "GeeTest 参数会自动从上游公开接口拉取，provider 需支持对应任务类型。"}
                  </p>
                </div>
              ) : null}
            </>
          ) : null}

          {error ? (
            <p className="text-sm text-destructive" role="alert">
              {error}
            </p>
          ) : null}

          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => onOpenChange(false)} disabled={submitting}>
              取消
            </Button>
            <Button type="submit" disabled={submitting}>
              {submitting ? "保存中…" : "保存"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
      </Dialog>
      <Sub2APITokenTutorial
        open={tokenTutorialOpen}
        websiteUrl={form.site_url}
        onOpenChange={setTokenTutorialOpen}
        onApply={(accessToken, refreshToken) => {
          setForm((previous) => ({
            ...previous,
            sub2api_access_token: accessToken,
            sub2api_refresh_token: refreshToken,
          }))
          setTokenTutorialOpen(false)
        }}
      />
    </>
  )
}

function NewAPITokenHelp({ kind = "cookie" }: { kind?: "cookie" | "access_token" }) {
  return (
    <Popover>
      <PopoverTrigger asChild>
        <button
          type="button"
          className="inline-flex items-center gap-1 text-[11px] text-muted-foreground hover:text-foreground"
        >
          <HelpCircle className="size-3" />
          如何获取？
        </button>
      </PopoverTrigger>
      <PopoverContent className="w-80 text-xs" align="end">
        {kind === "access_token" ? (
          <>
            <p className="font-medium text-foreground">获取系统访问令牌</p>
            <ol className="mt-1 ml-4 list-decimal space-y-0.5 text-muted-foreground">
              <li>在浏览器登录 NewAPI 站点，进入「个人设置」页</li>
              <li>找到「生成的系统访问令牌」区块</li>
              <li>点击生成并复制这串 32 位令牌（即 user.access_token）</li>
            </ol>
            <p className="mt-2 text-muted-foreground">
              connector 用 <span className="font-mono text-foreground">Authorization</span> 头携带此令牌，不再依赖 Cookie 续期。
            </p>
          </>
        ) : (
          <>
            <p className="font-medium text-foreground">获取 Cookie</p>
            <ol className="mt-1 ml-4 list-decimal space-y-0.5 text-muted-foreground">
              <li>在浏览器登录 NewAPI 站点</li>
              <li>按 F12 打开 DevTools，切到 Application / 存储 标签</li>
              <li>左侧 Cookies 选中站点域名</li>
              <li>复制 <span className="font-mono text-foreground">session</span> 字段值，格式：<span className="font-mono">session=xxxxx</span></li>
            </ol>
          </>
        )}
        <p className="mt-2 font-medium text-foreground">获取 User ID</p>
        <p className="mt-1 text-muted-foreground">
          登录 NewAPI 后到「个人设置」页查看用户 ID，或到 Application / Local Storage 里复制 <span className="font-mono">uid</span>。
        </p>
      </PopoverContent>
    </Popover>
  )
}

function Sub2APITokenHelp({ onOpen }: { onOpen: () => void }) {
  return (
    <button
      type="button"
      className="inline-flex items-center gap-1 text-[11px] text-muted-foreground hover:text-foreground"
      onClick={onOpen}
    >
      <HelpCircle className="size-3" />
      快速获取
    </button>
  )
}

function Sub2APITokenTutorial({
  open,
  websiteUrl,
  onOpenChange,
  onApply,
}: {
  open: boolean
  websiteUrl: string
  onOpenChange: (open: boolean) => void
  onApply: (accessToken: string, refreshToken: string) => void
}) {
  const [pasteValue, setPasteValue] = useState("")
  const [parseError, setParseError] = useState<string | null>(null)
  const [parsed, setParsed] = useState<{ accessToken: string; refreshToken: string } | null>(null)
  const [copied, setCopied] = useState(false)

  useEffect(() => {
    if (!open) {
      setPasteValue("")
      setParseError(null)
      setParsed(null)
      setCopied(false)
    }
  }, [open])

  function handlePaste(value: string) {
    setPasteValue(value)
    setParseError(null)
    setParsed(null)
    if (!value.trim()) return

    const jsonMatch = value.match(/\{[\s\S]*\}/)
    if (!jsonMatch) {
      setParseError("无法识别 JSON，请确认粘贴的是控制台输出的完整结果。")
      return
    }

    try {
      const result = JSON.parse(jsonMatch[0]) as Record<string, unknown>
      const accessToken = typeof result.auth_token === "string" ? result.auth_token : ""
      const refreshToken = typeof result.refresh_token === "string" ? result.refresh_token : ""
      if (!accessToken && !refreshToken) {
        setParseError("解析成功但 token 均为空，请确认网站已登录。")
        return
      }
      setParsed({ accessToken, refreshToken })
    } catch {
      setParseError("JSON 解析失败，请确认粘贴内容完整。")
    }
  }

  async function handleCopy() {
    try {
      await navigator.clipboard.writeText(SUB2API_TOKEN_FETCH_SCRIPT)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 2000)
      if (websiteUrl.trim()) window.open(websiteUrl, "_blank", "noopener,noreferrer")
    } catch {
      setParseError("复制失败，请手动复制下方代码。")
    }
  }

  let copyLabel = "复制代码"
  if (websiteUrl.trim()) copyLabel = "复制并打开网站"
  if (copied) copyLabel = "已复制"

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[calc(100dvh-1rem)] overflow-y-auto sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>快速获取 Token</DialogTitle>
          <DialogDescription>从已登录的 Sub2API 网站提取凭据，并自动填充到表单。</DialogDescription>
        </DialogHeader>
        <ol className="ml-4 list-decimal space-y-2 text-sm text-muted-foreground">
          <li>确认已登录 Sub2API 网站。</li>
          <li>按 F12 打开开发者工具，切换到 Console（控制台）。</li>
          <li>复制下方代码，粘贴到控制台后按回车运行。</li>
          <li>将控制台输出的 JSON 粘贴到下方，系统会自动填充 token。</li>
        </ol>
        <p className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-sm text-amber-700 dark:text-amber-300">
          代码运行后会清除浏览器 localStorage 中的 token，请勿刷新页面后再次运行。
        </p>
        <div className="relative rounded-md bg-muted p-3">
          <pre className="max-h-52 overflow-auto whitespace-pre-wrap break-words pr-20 font-mono text-xs leading-relaxed">
            {SUB2API_TOKEN_FETCH_SCRIPT}
          </pre>
          <Button type="button" variant="outline" size="sm" className="absolute top-2 right-2" onClick={handleCopy}>
            {copyLabel}
          </Button>
        </div>
        <div className="space-y-1.5">
          <Label htmlFor="sub2api-token-result">粘贴控制台输出结果</Label>
          <Textarea
            id="sub2api-token-result"
            rows={3}
            className="field-sizing-fixed font-mono text-xs"
            placeholder='{"auth_token":"eyJ...","refresh_token":"eyJ..."}'
            value={pasteValue}
            onChange={(event) => handlePaste(event.target.value)}
          />
          {parseError ? <p className="text-xs text-destructive">{parseError}</p> : null}
          {parsed ? <p className="text-xs text-emerald-600 dark:text-emerald-400">解析成功，可确认填充。</p> : null}
        </div>
        <DialogFooter>
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>关闭</Button>
          <Button
            type="button"
            disabled={!parsed}
            onClick={() => parsed && onApply(parsed.accessToken, parsed.refreshToken)}
          >
            确认填充
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
