export type NativeOperationContext = {
  method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE'
  path: string
  query_hash: string
  body_hash: string
}
export type NativeVerificationRequest = {
  kind: 'upstreamops.verify'
  requestId: string
  context: NativeOperationContext
}
export type NativeVerificationResponse = {
  kind: 'upstreamops.verify.result'
  requestId: string
  proof: string | null
}

let nativeAuth = false
let pendingVerification = false

// Presentation only; whoami replaces this hint with the server's provider.
export function nativeAuthHint(): boolean {
  return (
    new URLSearchParams(window.location.search).get('auth_provider') ===
    'newapi'
  )
}
export function setNativeAuth(enabled: boolean): void {
  nativeAuth = enabled
}
export function isNativeAuth(): boolean {
  return nativeAuth
}

export function notifyNativeParent(
  kind:
    | 'upstreamops.logout'
    | 'upstreamops.security'
    | 'upstreamops.session.expired'
): void {
  window.parent.postMessage({ kind }, window.location.origin)
}

export function openNativeChannelEditor(channelId: number): void {
  if (!nativeAuth || window.parent === window || !Number.isSafeInteger(channelId) || channelId <= 0 || channelId > 2147483647) return
  window.parent.postMessage({ kind: 'upstreamops.channel.edit', channelId }, window.location.origin)
}

export function nativeCSRFHeaders(headers?: HeadersInit): Headers {
  const result = new Headers(headers)
  // Read at the time of each request, including the one authorized retry.
  const cookie = document.cookie
    .split(';')
    .map((part) => part.trim())
    .find((part) => part.startsWith('new_api_upstreamops_csrf='))
  result.delete('X-UpstreamOps-CSRF')
  if (cookie) {
    try {
      result.set(
        'X-UpstreamOps-CSRF',
        decodeURIComponent(cookie.slice('new_api_upstreamops_csrf='.length))
      )
    } catch {
      /* Malformed cookie fails closed at the server. */
    }
  }
  return result
}

function isOperation(value: unknown): value is NativeOperationContext {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const context = value as Record<string, unknown>
  return (
    Object.keys(context).sort().join(',') ===
      'body_hash,method,path,query_hash' &&
    typeof context.method === 'string' &&
    ['GET', 'POST', 'PUT', 'PATCH', 'DELETE'].includes(context.method) &&
    typeof context.path === 'string' &&
    /^\/api\/[A-Za-z0-9._~-]+(?:\/[A-Za-z0-9._~-]+)*$/.test(context.path) &&
    !context.path.split('/').some((part) => part === '.' || part === '..') &&
    typeof context.query_hash === 'string' &&
    /^[a-f0-9]{64}$/.test(context.query_hash) &&
    typeof context.body_hash === 'string' &&
    /^[a-f0-9]{64}$/.test(context.body_hash)
  )
}

function requestVerification(
  context: NativeOperationContext,
  signal?: AbortSignal | null
): Promise<string | null> {
  if (pendingVerification || signal?.aborted) return Promise.resolve(null)
  pendingVerification = true
  const requestId = crypto.randomUUID()
  return new Promise((resolve) => {
    const finish = (proof: string | null) => {
      clearTimeout(timer)
      window.removeEventListener('message', onMessage)
      window.removeEventListener('pagehide', onCancel)
      signal?.removeEventListener('abort', onCancel)
      pendingVerification = false
      resolve(proof)
    }
    const onCancel = () => finish(null)
    const onMessage = (event: MessageEvent) => {
      if (
        event.origin !== window.location.origin ||
        event.source !== window.parent ||
        !event.data ||
        typeof event.data !== 'object' ||
        Array.isArray(event.data)
      )
        {return}
      const response = event.data as Partial<NativeVerificationResponse>
      try {
        if (
          new TextEncoder().encode(JSON.stringify(response)).byteLength > 4096
        )
          {return}
      } catch {
        return
      }
      if (
        Object.keys(response).sort().join(',') !== 'kind,proof,requestId' ||
        response.kind !== 'upstreamops.verify.result' ||
        response.requestId !== requestId ||
        (response.proof !== null &&
          (typeof response.proof !== 'string' || response.proof.length === 0))
      )
        {return}
      finish(response.proof)
    }
    const timer = setTimeout(onCancel, 120_000)
    window.addEventListener('message', onMessage)
    window.addEventListener('pagehide', onCancel)
    signal?.addEventListener('abort', onCancel, { once: true })
    const request: NativeVerificationRequest = {
      kind: 'upstreamops.verify',
      requestId,
      context,
    }
    if (new TextEncoder().encode(JSON.stringify(request)).byteLength > 4096) {
      finish(null)
      return
    }
    window.parent.postMessage(request, window.location.origin)
  })
}

// Both JSON requests and SSE use the same one-shot native verification guard.
// A proof-bearing request is never retried, regardless of its failure status.
export async function nativeFetch(
  url: string,
  options: RequestInit,
  skipStepUp = false
): Promise<Response> {
  const request = { ...options, headers: nativeCSRFHeaders(options.headers) }
  const response = await fetch(url, request)
  if (
    !nativeAuth ||
    response.status !== 403 ||
    skipStepUp ||
    request.headers.has('X-Security-Proof')
  )
    {return response}
  const body = (await response
    .clone()
    .json()
    .catch(() => null)) as { code?: string; operation?: unknown } | null
  if (body?.code !== 'SECURITY_PROOF_REQUIRED' || !isOperation(body.operation))
    {return response}
  const proof = await requestVerification(body.operation, options.signal)
  if (!proof || !nativeAuth || options.signal?.aborted) return response
  const headers = new Headers(request.headers)
  headers.set('X-Security-Proof', proof)
  return nativeFetch(url, { ...request, headers }, true)
}
