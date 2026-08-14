/**
 * 极简后端 API 客户端：使用 HttpOnly 会话 Cookie，401 触发全局登出。
 *
 * 设计目标：
 *   - 不引入 axios，沿用浏览器自带 fetch
 *   - token 只存在 HttpOnly Cookie 中，前端脚本不可读取
 *   - 401 时触发 onUnauthorized，让上层清空 state、回到登录页
 */

let unauthorizedHandler: (() => void) | null = null

export function setUnauthorizedHandler(fn: (() => void) | null) {
  unauthorizedHandler = fn
}

/** 通知全局已注册的 unauthorizedHandler 并触发回到登录页。 */
export function notifyUnauthorized() {
  unauthorizedHandler?.()
}

export interface ApiError extends Error {
  status: number
  body?: unknown
}

interface FetchOptions extends RequestInit {
  // 标记是登录请求本身，不要在 401 时触发登出回调（让 LoginPage 自己显示错误）。
  skipAuthErrorHandler?: boolean
}

/**
 * apiFetch 自动拼 /api 前缀、携带同源 Cookie、统一解包 { data } 或抛错。
 */
export async function apiFetch<T = unknown>(
  path: string,
  options: FetchOptions = {},
): Promise<T> {
  const url = path.startsWith("/api") || path.startsWith("http")
    ? path
    : `/api${path.startsWith("/") ? path : `/${path}`}`

  const headers = new Headers(options.headers)
  headers.set("Accept", "application/json")
  if (options.body && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json")
  }
  const res = await fetch(url, { ...options, headers, credentials: "same-origin" })

  if (res.status === 401 && !options.skipAuthErrorHandler) {
    unauthorizedHandler?.()
  }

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
    const err: ApiError = Object.assign(
      new Error(
        (body as { error?: string })?.error ??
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
