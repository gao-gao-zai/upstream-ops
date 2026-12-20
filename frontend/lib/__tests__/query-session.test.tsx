import { act, fireEvent, renderHook, screen, waitFor } from '@testing-library/react'
import { StrictMode, type ReactNode } from 'react'
import { afterEach, expect, it, vi } from 'vitest'
import { AuthProvider, useAuth } from '../auth-context'
import { apiFetch, setStepUpPrompter, StepUpRequiredError } from '../api'
import EventsPage from '../../app/events-page'
import { syncChannelStream } from '../sync-stream'
import { RefreshProvider } from '../refresh-context'
import { useChannelRates, useChannels, useMultiChannelRates, useSubscriptionQuotaSummary } from '../queries'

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
    if (url.includes('/api/events?')) return response({ items: [], total: 0, page: 1, pages: 1, page_size: 50 })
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

it.each(['permission_denied', 'other'])('discards the channel inventory across a 403 and pending retry: %s', async (code) => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useChannels, { wrapper })
  await waitFor(() => expect(reads).toHaveLength(1))
  await act(async () => reads[0].resolve(response([{ id: 7 }])))
  expect(result.current.data).toEqual([{ id: 7 }])
  act(result.current.refetch)
  await act(async () => reads[1].resolve(Response.json({ code, error: 'denied' }, { status: 403 })))
  expect(result.current).toMatchObject({ data: null, error: 'denied' })
  act(result.current.refetch)
  expect(result.current).toMatchObject({ data: null, loading: true, error: null })
  await act(async () => reads[2].resolve(response([{ id: 8 }])))
  expect(result.current.data).toEqual([{ id: 8 }])
})

it('ignores stale sync SSE 401s and expires the current session on a current 401', async () => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  const previous = syncChannelStream(7, { onEvent: vi.fn() })
  await act(async () => result.current.refreshMe())
  await act(async () => {
    reads[0].resolve(response(null, 401))
    await expect(previous).rejects.toThrow('未登录')
  })
  expect(result.current.status).toBe('authenticated')
  const current = syncChannelStream(7, { onEvent: vi.fn() })
  await act(async () => {
    reads[1].resolve(response(null, 401))
    await expect(current).rejects.toThrow('未登录')
  })
  expect(result.current.status).toBe('anonymous')
})

it('does not log out a new session on an earlier event preview 401', async () => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useAuth, {
    wrapper: ({ children }) => <AuthProvider>{children}<EventsPage /></AuthProvider>,
  })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
  expect(reads[0].path).toMatch(/\/events\/stream$/)
  await act(async () => result.current.refreshMe())
  await act(async () => reads[0].resolve(response(null, 401)))
  expect(result.current.status).toBe('authenticated')
})

const challenge = () => Response.json({ code: 'step_up_required', required: 'channels:manage' }, { status: 403 })
const edit = () => apiFetch('/channels/7', { method: 'PUT' }).catch((error: unknown) => error)

it.each(['response', 'verification'])('prevents old step-up actions crossing sessions during %s', async (phase) => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  let verify!: (verified: boolean) => void
  const prompt = vi.fn(() => new Promise<boolean>((resolve) => { verify = resolve }))
  setStepUpPrompter(prompt)
  const pending = edit()
  if (phase === 'verification') {
    await act(async () => reads[0].resolve(challenge()))
    expect(prompt).toHaveBeenCalledTimes(1)
  }
  await act(async () => result.current.refreshMe())
  await act(async () => {
    if (phase === 'verification') verify(true)
    else reads[0].resolve(challenge())
  })
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(reads).toHaveLength(1)
  expect(await pending).toBeInstanceOf(StepUpRequiredError)
})

it('clears the prompt queue immediately and sends cookie writes in step-up, logout, login order', async () => {
  const { reads, logout, login, me } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  const edits = [edit(), edit()]
  await act(async () => {
    reads[0].resolve(challenge())
    reads[1].resolve(challenge())
  })
  fireEvent.change(screen.getByLabelText('登录口令'), { target: { value: 'fixture' } })
  fireEvent.click(screen.getByRole('button', { name: '确认' }))
  expect(reads[2].path).toMatch(/\/auth\/step-up$/)
  let finishLogout!: (value: Response) => void
  logout.mockImplementationOnce(() => new Promise<Response>((resolve) => { finishLogout = resolve }))
  let signingOut!: Promise<void>
  act(() => { signingOut = result.current.logout() })
  expect(result.current.status).toBe('anonymous')
  expect(screen.queryByRole('dialog')).toBeNull()
  for (const pending of edits) expect(await pending).toBeInstanceOf(StepUpRequiredError)
  me.username = 'second'
  const signingIn = result.current.login(me.username, 'fixture')
  expect(logout).not.toHaveBeenCalled()
  expect(login).not.toHaveBeenCalled()
  await act(async () => reads[2].resolve(response({ elevated_until: 123 })))
  expect(logout).toHaveBeenCalledTimes(1)
  expect(login).not.toHaveBeenCalled()
  expect(result.current.status).toBe('anonymous')
  expect(result.current.elevatedUntil).toBe(0)
  await act(async () => {
    finishLogout(response({ ok: true }))
    await signingOut
    await signingIn
  })
  expect(login).toHaveBeenCalledTimes(1)
  expect(result.current.username).toBe('second')
  expect(result.current.elevatedUntil).toBe(0)
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(reads).toHaveLength(3)
})

it.each([200, 403])('waits for a pending step-up (%i) before login after a 401 without explicit logout', async (status) => {
  const { reads, logout, login, me } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  const verifying = result.current.stepUp('fixture').catch((error: unknown) => error)
  const queued = result.current.stepUp('queued fixture')
  const expired = apiFetch('/channels')
  expect(reads.map(({ path }) => path)).toEqual(['/api/auth/step-up', '/api/channels'])
  await act(async () => {
    reads[1].resolve(response(null, 401))
    await expect(expired).rejects.toMatchObject({ status: 401 })
  })
  expect(result.current.status).toBe('anonymous')
  me.username = 'second'
  const signingIn = result.current.login(me.username, 'fixture')
  expect(login).not.toHaveBeenCalled()
  await act(async () => {
    reads[0].resolve(response({ elevated_until: 123 }, status))
    if (status === 403) expect(await verifying).toMatchObject({ status })
    else expect(await verifying).toBeUndefined()
    await queued
    await signingIn
  })
  expect(reads).toHaveLength(2)
  expect(logout).not.toHaveBeenCalled()
  expect(login).toHaveBeenCalledTimes(1)
  expect(result.current.username).toBe('second')
  expect(result.current.elevatedUntil).toBe(0)
})

it('keeps same-session verification functional and retries exactly once', async () => {
  const { reads } = sessionFixture()
  const { result } = renderHook(useAuth, { wrapper })
  await waitFor(() => expect(result.current.status).toBe('authenticated'))
  const pending = edit()
  await act(async () => reads[0].resolve(challenge()))
  fireEvent.change(screen.getByLabelText('登录口令'), { target: { value: 'fixture' } })
  fireEvent.click(screen.getByRole('button', { name: '确认' }))
  await act(async () => reads[1].resolve(response({ elevated_until: 123 })))
  expect(reads.map(({ path }) => path)).toEqual(['/api/channels/7', '/api/auth/step-up', '/api/channels/7'])
  await act(async () => reads[2].resolve(response({ ok: true })))
  expect(await pending).toEqual({ ok: true })
  expect(result.current.elevatedUntil).toBe(123)
})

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
