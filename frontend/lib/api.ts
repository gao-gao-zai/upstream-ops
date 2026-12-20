/**
 * 极简后端 API 客户端：使用 HttpOnly 会话 Cookie，401 触发全局登出。
 *
 * 设计目标：
 *   - 不引入 axios，沿用浏览器自带 fetch
 *   - token 只存在 HttpOnly Cookie 中，前端脚本不可读取
 *   - 401 时触发 onUnauthorized，让上层清空 state、回到登录页
 *   - 403 step_up_required 抛 StepUpRequiredError，调用方弹口令框后重试
 */

import { appPath } from "@/lib/base-path"
import { isNativeAuth, nativeFetch, notifyNativeParent } from "@/lib/native-auth"

let requestSession: { onUnauthorized: () => void; isActive: () => boolean } | null = null

export function setUnauthorizedHandler(fn: (() => void) | null, isActive: () => boolean = () => true) {
  requestSession = fn ? { onUnauthorized: fn, isActive } : null
}

// Capture before transport starts. A logout invalidates the current view
// synchronously, even before React commits the next session's handler.
export function captureRequestSession(signal?: AbortSignal | null) {
  const owner = requestSession
  return () => !signal?.aborted && owner === requestSession && (!owner || owner.isActive())
}

/** 通知全局已注册的 unauthorizedHandler 并触发回到登录页。 */
export function notifyUnauthorized() {
  if (requestSession && !requestSession.isActive()) return
  if (isNativeAuth()) notifyNativeParent('upstreamops.session.expired')
  requestSession?.onUnauthorized()
}

export interface ApiError extends Error {
  status: number
  body?: unknown
}

/** 后端判定需要 step-up 再认证（高危操作前重新输口令）。 */
export class StepUpRequiredError extends Error {
  readonly status = 403
  readonly required?: string

  constructor(message: string, required?: string) {
    super(message)
    this.name = "StepUpRequiredError"
    this.required = required
  }
}

/** 后端判定权限不足（已登录但无权访问该接口）。 */
export class PermissionDeniedError extends Error {
  readonly status = 403
  readonly required?: string

  constructor(message: string, required?: string) {
    super(message)
    this.name = "PermissionDeniedError"
    this.required = required
  }
}

/**
 * 全局 step-up 提示器：apiFetch 收到 403 step_up_required 时调用它。
 * 返回 true = 用户已完成再认证（apiFetch 自动重放原请求）；
 * 返回 false = 用户取消（StepUpRequiredError 继续向上抛）。
 * 由 AuthProvider 注册（渲染全局口令对话框），全站所有请求统一走这条路径。
 */
export type StepUpPrompter = (info: { required?: string }) => Promise<boolean>

let stepUpPrompter: StepUpPrompter | null = null

export function setStepUpPrompter(fn: StepUpPrompter | null) {
  stepUpPrompter = fn
}

export function isApiError(err: unknown, status?: number): err is ApiError {
  return err instanceof Error && "status" in err && (status === undefined || (err as ApiError).status === status)
}

interface FetchOptions extends RequestInit {
  // 标记是登录请求本身，不要在 401 时触发登出回调（让 LoginPage 自己显示错误）。
  skipAuthErrorHandler?: boolean
  // step-up 重放标记：防止验证后仍 403 时无限递归弹窗。
  skipStepUp?: boolean
}

/**
 * apiFetch 自动拼 /api 前缀、携带同源 Cookie、统一解包 { data } 或抛错。
 *
 * step-up 全局处理：任何接口返回 403 step_up_required 时，先调用注册的
 * 全局提示器（弹口令框）；验证通过后自动重放原请求一次，调用方无感知。
 * 用户取消或验证后仍失败才把 StepUpRequiredError 抛给调用方。
 */
export async function apiFetch<T = unknown>(
  path: string,
  options: FetchOptions = {},
): Promise<T> {
  const isCurrent = captureRequestSession(options.signal)
  const url = path.startsWith("/api") || path.startsWith("http")
    ? path
    : `/api${path.startsWith("/") ? path : `/${path}`}`

  const headers = new Headers(options.headers)
  headers.set("Accept", "application/json")
  if (options.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json")
  }
  const res = await nativeFetch(url.startsWith("http") ? url : appPath(url), { ...options, headers, credentials: "same-origin" }, options.skipStepUp)

  if (res.status === 401 && !options.skipAuthErrorHandler && isCurrent()) {
    notifyUnauthorized()
  }
  // Business conflicts stay on the current page. Native security challenges
  // are handled by nativeFetch using the explicit SECURITY_PROOF_REQUIRED code.
  let body: unknown = undefined
  const text = await res.text()
  if (text) {
    try {
      body = JSON.parse(text)
    } catch {
      body = text
    }
  }

  if (!res.ok) {
    const record = body as { error?: string; code?: string; required?: string } | undefined
    if (!isNativeAuth() && res.status === 403 && record?.code === "step_up_required") {
      // 全局口令弹窗 → 验证成功则重放一次原请求。
      if (stepUpPrompter && !options.skipStepUp && isCurrent()) {
        const verified = await stepUpPrompter({ required: record.required })
        if (verified && isCurrent()) {
          return apiFetch<T>(path, { ...options, skipStepUp: true })
        }
      }
      throw new StepUpRequiredError(record.error ?? "需要重新验证口令", record.required)
    }
    if (res.status === 403 && record?.code === "permission_denied") {
      throw new PermissionDeniedError(record.error ?? "权限不足", record.required)
    }
    const err: ApiError = Object.assign(
      new Error(
        record?.error ??
          (typeof body === "string" ? body : `HTTP ${res.status}`),
      ),
      { status: res.status, body },
    )
    throw err
  }

  // 习惯上后端返回 { data }，但部分端点直接返回扁平 JSON。两种都兼容。
  if (body && typeof body === "object" && "data" in (body as Record<string, unknown>)) {
    return (body as { data: T }).data
  }
  return body as T
}
