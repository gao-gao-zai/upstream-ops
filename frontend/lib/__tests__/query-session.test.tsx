import { act, renderHook, waitFor } from '@testing-library/react'
import { StrictMode, type ReactNode } from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { AuthProvider, useAuth } from '../auth-context'
import { apiFetch } from '../api'
import { RefreshProvider } from '../refresh-context'
import { useChannelRates, useMultiChannelRates, useSubscriptionQuotaSummary } from '../queries'

const response = (data: unknown, status = 200) => new Response(JSON.stringify({ data }), { status })

function wrapper({ children }: { children: ReactNode }) {
  return <StrictMode><AuthProvider><RefreshProvider>{children}</RefreshProvider></AuthProvider></StrictMode>
}

function sessionFixture() {
  const me = { username: 'first', permissions: ['rates:read', 'channels:read'], permissions_version: 1 }
  const reads: Array<{ path: string; signal: AbortSignal; resolve: (response: Response) => void }> = []
  const whoami = vi.fn(async () => response(me))
  const logout = vi.fn(async () => response({ ok: true }))
  const login = vi.fn(async () => response({ username: me.username }))
  // Ignore aborts here so that late transport completions still exercise the guards.
  vi.stubGlobal('fetch', vi.fn(async (url: string, init: RequestInit) => {
    if (url.endsWith('/auth/me')) return whoami()
    if (url.endsWith('/auth/logout')) return logout()
    if (url.endsWith('/auth/login')) return login()
    return new Promise<Response>((resolve) => reads.push({ path: url, signal: init.signal!, resolve }))
  }))
  return { me, reads, whoami, login, logout }
}

function useRates() {
  const auth = useAuth()
  const enabled = auth.status === 'authenticated'
  return {
    auth,
    single: useChannelRates(enabled ? 7 : null),
    multi: useMultiChannelRates(enabled ? [7] : []),
  }
}

afterEach(() => { vi.unstubAllGlobals() })

it('invalidates saved callbacks immediately and serializes login behind pending cookie expiry', async () => {
  const { me, reads, whoami, login, logout } = sessionFixture()
  const { result } = renderHook(useRates, { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  await act(async () => reads[0].resolve(response([{ id: 1 }])))
  let finish!: (value: Response) => void
  logout.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve }))
  const previous = result.current.auth
  const before = whoami.mock.calls.length
  let signingOut!: Promise<void>
  act(() => { signingOut = previous.logout() })
  expect(result.current.auth.status).toBe('anonymous')
  expect(result.current.single.data).toBeNull()
  await act(async () => previous.refreshMe())
  expect(whoami).toHaveBeenCalledTimes(before)
  me.username = 'second'
  const signingIn = result.current.auth.login(me.username, 'fixture')
  expect(login).not.toHaveBeenCalled()
  await act(async () => {
    finish(response({ ok: true }))
    await signingOut
    await signingIn
    await previous.refreshMe()
  })
  expect(whoami).toHaveBeenCalledTimes(before + 1)
  expect(result.current.auth.username).toBe('second')
  expect(login).toHaveBeenCalledTimes(1)
})

it('rejects delayed direct API errors without expiring a replacement session', async () => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  const earlier = apiFetch('/channels/7/api-keys?page=1')
  const previous = result.current.sessionGeneration
  await act(async () => result.current.refreshMe())
  expect(result.current.sessionGeneration).not.toBe(previous)
  await act(async () => {
    reads[0].resolve(response(null, 401))
    await expect(earlier).rejects.toMatchObject({ status: 401 })
  })
  expect(result.current.status).toBe('authenticated')
  const current = apiFetch('/channels/7/api-keys?page=1')
  await act(async () => {
    reads[1].resolve(response(null, 401))
    await expect(current).rejects.toMatchObject({ status: 401 })
  })
  expect(result.current.status).toBe('anonymous')
})

it.each(['first', 'second'])('isolates cached and pending reads after logout and login as %s', async (username) => {
  const { me, reads } = sessionFixture()
  const { result } = renderHook(useRates, { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  await act(async () => reads[0].resolve(response([{ id: 1 }])))
  expect(result.current.multi.data).toEqual([{ id: 1 }])
  const old = result.current.single
  await act(async () => result.current.auth.logout())
  expect(result.current.single.data).toBeNull()
  me.username = username
  await act(async () => result.current.auth.login(username, 'fixture'))
  expect(reads).toHaveLength(2)
  expect(result.current.auth.username).toBe(username)
  expect(result.current.single.data).toBeNull()
  act(() => { old.refetch(); old.setData(old.data!) })
  expect(reads).toHaveLength(2)
  expect(result.current.single.data).toBeNull()
  await act(async () => result.current.auth.logout())
  await act(async () => result.current.auth.login(username, 'fixture'))
  expect(reads).toHaveLength(3)
  expect(reads[1].signal.aborted).toBe(true)
  await act(async () => reads[2].resolve(response([{ id: 3 }])))
  await act(async () => reads[1].resolve(response([{ id: 2 }])))
  expect(result.current.single.data).toEqual([{ id: 3 }])
  expect(result.current.multi.data).toEqual([{ id: 3 }])
})

it('masks results on the first render of a new permission view and ignores old 401s', async () => {
  const { me, reads } = sessionFixture()
  const renders: Array<ReturnType<typeof useRates>> = []
  const { result } = renderHook(() => {
    const view = useRates()
    renders.push(view)
    return view
  }, { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  await act(async () => reads[0].resolve(response([{ id: 1 }])))
  act(result.current.single.refetch)
  me.permissions = ['rates:read']
  renders.length = 0
  await act(async () => result.current.auth.refreshMe())
  expect(renders[0].single).toMatchObject({ data: null, loading: true, error: null })
  expect(renders[0].multi.data).toBeNull()
  expect(reads).toHaveLength(3)
  await act(async () => reads[1].resolve(response(null, 401)))
  expect(result.current.auth.status).toBe('authenticated')
  expect(result.current.auth.can('channels:read')).toBe(false)
  await act(async () => reads[2].resolve(response(null, 401)))
  expect(result.current.auth.status).toBe('anonymous')
})

it('does not restore stale permissions from an earlier /me after login', async () => {
  const { me, reads, whoami } = sessionFixture()
  const { result } = renderHook(useRates, { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  let resolve!: (response: Response) => void
  whoami.mockImplementationOnce(() => new Promise<Response>((done) => { resolve = done }))
  const pending = result.current.auth.refreshMe()
  await act(async () => result.current.auth.logout())
  me.username = 'second'
  await act(async () => result.current.auth.login(me.username, 'fixture'))
  await act(async () => {
    resolve(response({ username: 'first', is_super_admin: true }))
    await pending
  })
  expect(result.current.auth.username).toBe('second')
  expect(result.current.auth.isSuperAdmin).toBe(false)
  expect(reads).toHaveLength(2)
})

it('reloads both inventory and per-channel quota even when the scope version is unchanged', async () => {
  const { reads } = sessionFixture()
  const { result } = renderHook(() => ({ auth: useAuth(), quota: useSubscriptionQuotaSummary() }), { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  const channels = [{ id: 7, type: 'sub2api', subscription_enabled: true }]
  await act(async () => reads[0].resolve(response(channels)))
  await act(async () => reads[1].resolve(response({ items: [{}] })))
  expect(result.current.quota.data?.subscription_count).toBe(1)
  await act(async () => result.current.auth.refreshMe())
  expect(result.current.quota.data).toBeNull()
  await act(async () => reads[2].resolve(response(channels)))
  expect(reads[3].path).toMatch(/\/channels\/7\/subscription-usage$/)
  await act(async () => reads[3].resolve(response({ items: [] })))
  expect(result.current.quota.data?.subscription_count).toBe(0)
})
