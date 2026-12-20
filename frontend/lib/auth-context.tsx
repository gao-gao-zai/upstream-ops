'use client'

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react'

import { GlobalStepUpDialog } from '@/components/auth/global-step-up-dialog'
import { apiFetch, setUnauthorizedHandler, isApiError, notifyUnauthorized } from '@/lib/api'
import { QuerySessionContext } from '@/lib/refresh-context'
import { createSharedQueryFetcher } from '@/lib/shared-query'
import {
  isNativeAuth,
  nativeAuthHint,
  notifyNativeParent,
  setNativeAuth,
} from '@/lib/native-auth'

type AuthStatus = 'loading' | 'anonymous' | 'authenticated'

interface AuthContextValue {
  status: AuthStatus
  /** Changes with every accepted /me, even when a partial scope keeps the same version. */
  sessionGeneration: number
  authProvider: 'newapi' | null
  nativeUserID: number | null
  nativeSessionExpired: boolean
  nativePartialScope: boolean
  nativeKeyMutationAllowed?: boolean
  username: string | null
  displayName: string | null
  /** 后端关闭了鉴权（AUTH_ENABLED=false），整套 UI 当作"匿名超管"渲染。 */
  authDisabled: boolean
  isSuperAdmin: boolean
  /** 已做蕴含展开的有效权限集合（null 表示尚未加载，authDisabled 时为空集）。 */
  permissions: Set<string> | null
  /** 权限视图版本号；变更说明管理员调整了我的角色，需要刷新界面。 */
  permissionsVersion: number
  /** step-up 再认证窗口的截止时间戳（秒），0 表示未提权。 */
  elevatedUntil: number
  /** 首次登录/管理员重置口令后必须先改密。 */
  mustChangePassword: boolean
  /** 单权限判定。authDisabled 或超管恒 true。 */
  can: (perm: string) => boolean
  /** 任一权限判定。 */
  canAny: (perms: string[]) => boolean
  login: (username: string, password: string) => Promise<void>
  logout: () => Promise<void>
  /** step-up：高危操作前重新输口令（5 分钟窗口）。 */
  stepUp: (password: string) => Promise<void>
  /** 重新拉取 /auth/me（管理员改了我的角色后界面自动对齐）。 */
  refreshMe: () => Promise<void>
}

const AuthContext = createContext<AuthContextValue | null>(null)

interface LoginResponse {
  expires_at?: number
  username: string
  auth_disabled?: boolean
  must_change_password?: boolean
}

export interface MeResponse {
  native_partial_scope?: boolean
  native_key_mutation_allowed?: boolean
  auth_provider?: 'newapi'
  native_user_id?: number
  username: string
  display_name?: string
  auth_disabled?: boolean
  is_super_admin?: boolean
  permissions?: string[]
  permissions_version?: number
  elevated_until?: number
}

export function AuthProvider({ children }: { children: ReactNode }) {
  useEffect(() => {
    // Upgrade cleanup: browser sessions now live in an HttpOnly Cookie.
    window.localStorage.removeItem('uh_token')
  }, [])

  // 启动时无论有没有 token 都先 /auth/me 探测一次，因为后端可能开了"无鉴权模式"。
  const [status, setStatus] = useState<AuthStatus>('loading')
  const [authProvider, setAuthProvider] = useState<'newapi' | null>(() => {
    const native = nativeAuthHint()
    return native ? 'newapi' : null
  })
  const [nativeUserID, setNativeUserID] = useState<number | null>(null)
  const [nativeSessionExpired, setNativeSessionExpired] = useState(false)
  const [nativePartialScope, setNativePartialScope] = useState(false)
  const [nativeKeyMutationAllowed, setNativeKeyMutationAllowed] = useState<boolean>()
  const [username, setUsername] = useState<string | null>(null)
  const [displayName, setDisplayName] = useState<string | null>(null)
  const [authDisabled, setAuthDisabled] = useState(false)
  const [isSuperAdmin, setIsSuperAdmin] = useState(false)
  const [permissions, setPermissions] = useState<Set<string> | null>(null)
  const [permissionsVersion, setPermissionsVersion] = useState(0)
  const [elevatedUntil, setElevatedUntil] = useState(0)
  const [mustChangePassword, setMustChangePassword] = useState(false)
  const authRequest = useRef(0)
  const activeGeneration = useRef(0)
  const [sessionGeneration, setSessionGeneration] = useState(0)
  // The browser applies Set-Cookie before a response reaches our session
  // checks. Serialize standalone cookie writers, including failed attempts,
  // without delaying local logout or swallowing the caller's own error.
  const cookieWrite = useRef<Promise<void> | null>(null)
  const writeCookie = useCallback(<T,>(send: () => Promise<T>) => {
    const result = cookieWrite.current ? cookieWrite.current.then(send) : send()
    const settled = result.then(() => {}, () => {})
    cookieWrite.current = settled
    void settled.then(() => {
      if (cookieWrite.current === settled) cookieWrite.current = null
    })
    return result
  }, [])

  // Every accepted /me starts a fresh generation. Scope membership may
  // change even when the username and permissions_version stay the same.
  const querySession = useMemo(() => {
    if (status === 'loading') return null
    const controller = new AbortController()
    const { signal } = controller
    const fetchShared = createSharedQueryFetcher(async <T,>(path: string) => {
      const request = authRequest.current
      try {
        return await apiFetch<T>(path, { signal, skipAuthErrorHandler: true })
      } catch (error) {
        // A late 401 from a previous session must not log out the new user.
        if (!signal.aborted && request === authRequest.current && isApiError(error, 401)) notifyUnauthorized()
        throw error
      }
    })
    return { controller, fetchShared }
  }, [status, sessionGeneration])
  useLayoutEffect(() => () => querySession?.controller.abort(), [querySession])

  const applyMe = useCallback((me: MeResponse) => {
    setSessionGeneration(++activeGeneration.current)
    const native = me.auth_provider === 'newapi'
    setNativeAuth(native)
    setAuthProvider(native ? 'newapi' : null)
    setNativeUserID(native ? (me.native_user_id ?? null) : null)
    setNativeSessionExpired(false)
    setNativePartialScope(native && me.native_partial_scope === true)
    setNativeKeyMutationAllowed(native ? me.native_key_mutation_allowed : undefined)
    if (me.auth_disabled) {
      setAuthDisabled(true)
      setIsSuperAdmin(true)
      setPermissions(new Set())
      setUsername(me.username ?? 'anonymous')
      setStatus('authenticated')
      return
    }
    setAuthDisabled(false)
    setUsername(me.username ?? null)
    setDisplayName(me.display_name ?? null)
    setIsSuperAdmin(Boolean(me.is_super_admin))
    setPermissions(new Set(me.permissions ?? []))
    setPermissionsVersion(me.permissions_version ?? 0)
    setElevatedUntil(me.elevated_until ?? 0)
    setStatus('authenticated')
  }, [])

  const refreshMe = useCallback(async () => {
    // An async onSaved may still have the previous user's callback after logout.
    if (status !== 'authenticated' || sessionGeneration !== activeGeneration.current) return
    const request = ++authRequest.current
    try {
      const me = await apiFetch<MeResponse>('/auth/me', { skipAuthErrorHandler: true })
      if (request === authRequest.current) applyMe(me)
    } catch (error) {
      if (request === authRequest.current && isApiError(error, 401)) notifyUnauthorized()
      throw error
    }
  }, [applyMe, status, sessionGeneration])

  useEffect(() => {
    const request = ++authRequest.current
    setNativeAuth(nativeAuthHint())
    apiFetch<MeResponse>('/auth/me', { skipAuthErrorHandler: true })
      .then((me) => {
        if (request !== authRequest.current) return
        applyMe(me)
      })
      .catch((error) => {
        if (request !== authRequest.current) return
        // me 失败：会话不存在或已失效；显示登录页
        setUsername(null)
        setPermissions(null)
        setStatus('anonymous')
        setNativeSessionExpired(isApiError(error, 401))
        if (isNativeAuth() && isApiError(error, 401))
          notifyNativeParent('upstreamops.session.expired')
      })
    return () => {
      authRequest.current++
    }
  }, [applyMe])

  const clearSession = useCallback((expired: boolean) => {
    authRequest.current++
    setSessionGeneration(++activeGeneration.current)
    setNativeSessionExpired(expired)
    setNativeUserID(null)
    setNativePartialScope(false)
    setNativeKeyMutationAllowed(undefined)
    setAuthDisabled(false)
    setIsSuperAdmin(false)
    setUsername(null)
    setDisplayName(null)
    setPermissions(null)
    setPermissionsVersion(0)
    setElevatedUntil(0)
    setMustChangePassword(false)
    setStatus('anonymous')
  }, [])

  useLayoutEffect(() => {
    setUnauthorizedHandler(() => clearSession(true), () => sessionGeneration === activeGeneration.current)
    return () => setUnauthorizedHandler(null)
  }, [clearSession, sessionGeneration])

  const login = useCallback(
    async (u: string, p: string) => {
      const request = ++authRequest.current
      const res = await writeCookie(async () => {
        if (request !== authRequest.current) return
        return apiFetch<LoginResponse>('/auth/login', {
          method: 'POST',
          body: JSON.stringify({ username: u, password: p }),
          skipAuthErrorHandler: true,
          skipStepUp: true,
        })
      })
      if (!res || request !== authRequest.current) return
      if (res.auth_disabled) {
        applyMe(res)
      } else {
        // 登录后立即拉全量权限视图。
        const me = await apiFetch<MeResponse>('/auth/me', {
          skipAuthErrorHandler: true,
        })
        if (request !== authRequest.current) return
        setMustChangePassword(Boolean(res.must_change_password))
        applyMe(me)
      }
    },
    [applyMe, writeCookie]
  )

  const logout = useCallback(async () => {
    if (sessionGeneration !== activeGeneration.current) return
    clearSession(authProvider === 'newapi')
    if (authProvider === 'newapi') {
      notifyNativeParent('upstreamops.logout')
      return
    }
    // 鉴权关闭时 logout 按钮在 UI 上不会展示，这里仍保留兜底逻辑
    await writeCookie(() => apiFetch<void>('/auth/logout', {
      method: 'POST',
      skipAuthErrorHandler: true,
      skipStepUp: true,
    })).catch(() => {})
  }, [authProvider, clearSession, sessionGeneration, writeCookie])

  const stepUp = useCallback(
    async (password: string) => {
      if (sessionGeneration !== activeGeneration.current) return
      if (authProvider === 'newapi') {
        notifyNativeParent('upstreamops.security')
        return
      }
      const res = await writeCookie(async () => {
        if (status !== 'authenticated' || sessionGeneration !== activeGeneration.current) return
        return apiFetch<{ elevated_until?: number }>('/auth/step-up', {
          method: 'POST',
          body: JSON.stringify({ password }),
          skipAuthErrorHandler: true,
          skipStepUp: true,
        })
      })
      if (!res || sessionGeneration !== activeGeneration.current) return
      setElevatedUntil(
        res.elevated_until ?? Math.floor(Date.now() / 1000) + 300
      )
    },
    [authProvider, sessionGeneration, status, writeCookie]
  )

  const can = useCallback(
    (perm: string) => {
      if (authDisabled || isSuperAdmin) return true
      if (!permissions) return false
      return permissions.has(perm)
    },
    [authDisabled, isSuperAdmin, permissions]
  )

  const canAny = useCallback(
    (perms: string[]) => perms.some((p) => can(p)),
    [can]
  )

  const value = useMemo(
    () => ({
      status,
      sessionGeneration,
      authProvider,
      nativeUserID,
      nativeSessionExpired,
      nativePartialScope,
      nativeKeyMutationAllowed,
      username,
      displayName,
      authDisabled,
      isSuperAdmin,
      permissions,
      permissionsVersion,
      elevatedUntil,
      mustChangePassword,
      can,
      canAny,
      login,
      logout,
      stepUp,
      refreshMe,
    }),
    [
      status,
      sessionGeneration,
      authProvider,
      nativeUserID,
      nativeSessionExpired,
      nativePartialScope,
      nativeKeyMutationAllowed,
      username,
      displayName,
      authDisabled,
      isSuperAdmin,
      permissions,
      permissionsVersion,
      elevatedUntil,
      mustChangePassword,
      can,
      canAny,
      login,
      logout,
      stepUp,
      refreshMe,
    ]
  )
  return (
    <AuthContext.Provider value={value}>
      <QuerySessionContext.Provider value={querySession?.fetchShared ?? null}>
        {children}
      </QuerySessionContext.Provider>
      {/* 全站唯一的 step-up 口令对话框：任何 apiFetch 命中 403 step_up_required
          都会经全局提示器弹到这里，验证通过后原请求自动重放。 */}
      {authProvider !== 'newapi' && <GlobalStepUpDialog key={sessionGeneration} />}
    </AuthContext.Provider>
  )
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext)
  if (!ctx) {
    throw new Error('useAuth must be used within AuthProvider')
  }
  return ctx
}
