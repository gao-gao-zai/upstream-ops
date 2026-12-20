import { act, cleanup, renderHook } from '@testing-library/react'
import { StrictMode } from 'react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { apiFetch } from '@/lib/api'
import type { SystemConfigResponse } from '@/lib/api-types'
import { RefreshProvider, useTriggerRefresh } from '@/lib/refresh-context'
import {
  useAppVersion,
  useChannelRates,
  useHealthOverview,
  useDownstream,
  useDownstreamSummary,
  useMultiChannelRates,
  useSubscriptionQuotaSummary,
  useSystemConfig,
} from '../queries'

vi.mock('@/lib/api', () => ({ apiFetch: vi.fn() }))

const requests: Array<{
  path: string
  resolve: (value: unknown) => void
  reject: (reason: Error) => void
}> = []

beforeEach(() => {
  vi.useFakeTimers()
  requests.length = 0
  vi.mocked(apiFetch).mockImplementation((path) =>
    new Promise((resolve, reject) => requests.push({ path, resolve, reject })),
  )
})

afterEach(async () => {
  cleanup()
  await vi.advanceTimersByTimeAsync(800)
  vi.useRealTimers()
})

it('masks previous data and errors on the first render of each filter or disabled state', async () => {
  const renders: Array<ReturnType<typeof useDownstreamSummary>> = []
  const { result, rerender } = renderHook((days) => {
    const query = useDownstreamSummary(days > 0, days)
    renders.push(query)
    return query
  }, { initialProps: 1 })
  await act(async () => requests[0].resolve({ period_days: 1 }))
  const first = result.current
  act(first.refetch)
  await act(async () => requests[1].reject(new Error('offline')))
  expect(result.current).toMatchObject({ data: { period_days: 1 }, loading: false, error: 'offline' })

  renders.length = 0
  rerender(7)
  expect(renders[0]).toMatchObject({ data: null, loading: true, error: null })
  expect(requests[2].path).toBe('/downstream/summary?days=7')
  act(() => first.setData(first.data!))
  expect(result.current).toMatchObject({ data: null, loading: true, error: null })
  rerender(30)
  await act(async () => requests[3].resolve({ period_days: 30 }))
  await act(async () => requests[2].reject(new Error('late')))
  expect(result.current).toMatchObject({ data: { period_days: 30 }, loading: false, error: null })

  act(result.current.refetch)
  renders.length = 0
  rerender(0)
  expect(renders[0]).toMatchObject({ data: null, loading: false, error: null })
  await act(async () => requests[4].resolve({ period_days: 30 }))
  expect(result.current).toMatchObject({ data: null, loading: false, error: null })
  expect(requests).toHaveLength(5)
})

it('shares ordinary reads but each consumer can explicitly refresh within the same tick', async () => {
  const { result } = renderHook(() => ({
    a: useDownstreamSummary(true),
    b: useDownstreamSummary(true),
    refresh: useTriggerRefresh(),
  }), { wrapper: RefreshProvider })
  expect(requests).toHaveLength(1)
  await act(async () => requests[0].resolve({ user_count: 1 }))
  const refetch = result.current.a.refetch
  act(refetch)
  expect(result.current.a).toMatchObject({ data: { user_count: 1 }, loading: false })
  await act(async () => requests[1].resolve({ user_count: 2 }))
  act(result.current.b.refetch)
  expect(requests).toHaveLength(3)
  await act(async () => requests[2].resolve({ user_count: 3 }))
  expect(result.current.b.data?.user_count).toBe(3)

  act(result.current.refresh)
  expect(requests).toHaveLength(4)
  expect(result.current.a).toMatchObject({ data: { user_count: 2 }, loading: false, refetch })
  await act(async () => requests[3].resolve({ user_count: 4 }))
  expect(result.current.a.data).toBe(result.current.b.data)
  expect(result.current.a.data?.user_count).toBe(4)
})

it('keeps successful null responses settled and ignores earlier polling ticks', async () => {
  const { result } = renderHook(() => ({
    query: useDownstream(),
    refresh: useTriggerRefresh(),
  }), { wrapper: RefreshProvider })
  await act(async () => requests[0].resolve(null))
  act(result.current.refresh)
  expect(result.current.query).toMatchObject({ data: null, loading: false })
  act(result.current.refresh)
  await act(async () => requests[2].resolve({ id: 3 }))
  await act(async () => requests[1].resolve({ id: 2 }))
  expect(result.current.query.data?.id).toBe(3)
})

it('preserves a manual version check over an older GET and opts out of polling', async () => {
  const { result } = renderHook(() => ({
    query: useAppVersion(),
    refresh: useTriggerRefresh(),
  }), { wrapper: RefreshProvider })
  const fresh = { name: 'ops', title: 'Ops', version: '2' }
  act(() => result.current.query.setData(fresh))
  await act(async () => requests[0].resolve({ version: '1' }))
  act(result.current.refresh)
  expect(result.current.query).toMatchObject({ data: fresh, loading: false, error: null })
  expect(requests).toHaveLength(1)
})

it('allows a newly reviewed config to be set while automatic reads are paused', async () => {
  const { result, rerender } = renderHook((enabled) => ({
    query: useSystemConfig(enabled),
    refresh: useTriggerRefresh(),
  }), { initialProps: true, wrapper: RefreshProvider })
  await act(async () => requests[0].resolve({ config_path: 'old' }))
  rerender(false)
  expect(result.current.query.data).toBeNull()
  const reviewed = { config_path: 'reviewed' } as SystemConfigResponse
  act(() => result.current.query.setData(reviewed))
  act(result.current.refresh)
  expect(result.current.query.data).toBe(reviewed)
  expect(requests).toHaveLength(1)
  act(() => {
    result.current.query.refetch()
    rerender(true)
  })
  expect(requests).toHaveLength(2)
  await act(async () => requests[1].resolve({ config_path: 'saved' }))
  expect(result.current.query.data?.config_path).toBe('saved')
})

it('shares rate reads across single and multiple selectors and resets on membership changes', async () => {
  const { result, rerender } = renderHook((ids) => ({
    one: useChannelRates(1),
    many: useMultiChannelRates(ids),
  }), { initialProps: [2, 1, 1], wrapper: StrictMode })
  expect(requests.map((r) => r.path)).toEqual(['/channels/1/rates', '/channels/2/rates'])
  await act(async () => {
    requests[0].resolve([{ channel_id: 1 }])
    requests[1].resolve([{ channel_id: 2 }])
  })
  rerender([1, 2])
  expect(result.current.many.data).toHaveLength(2)
  expect(requests).toHaveLength(2)
  rerender([3])
  expect(result.current.many).toMatchObject({ data: null, loading: true })
  rerender([])
  await act(async () => requests[2].resolve([{ channel_id: 3 }]))
  expect(result.current.many).toMatchObject({ data: null, loading: false })
})

it('clears an old quota error and returns zero when the eligible inventory becomes empty', async () => {
  const { result } = renderHook(() => ({
    summary: useSubscriptionQuotaSummary(),
    refresh: useTriggerRefresh(),
  }), { wrapper: RefreshProvider })
  await act(async () => requests[0].resolve([{ id: 4, type: 'sub2api', subscription_enabled: true }]))
  expect(requests[1].path).toBe('/channels/4/subscription-usage')
  await act(async () => requests[1].reject(new Error('offline')))
  expect(result.current.summary.error).toBe('offline')
  act(result.current.refresh)
  await act(async () => requests[2].resolve([]))
  await act(async () => requests[3].reject(new Error('late')))
  expect(result.current.summary).toMatchObject({
    data: { subscription_count: 0, channels: 0, daily: null, weekly: null, monthly: null },
    loading: false,
    error: null,
  })
})

it('polls the shared health overview once per visible refresh interval', async () => {
  const { result } = renderHook(() => useHealthOverview('15m'), { wrapper: RefreshProvider })
  await act(async () => requests[0].resolve({ groups: [] }))
  const hidden = vi.spyOn(document, 'hidden', 'get')
  try {
    hidden.mockReturnValue(true)
    act(() => vi.advanceTimersByTime(30_000))
    expect(requests).toHaveLength(1)
    hidden.mockReturnValue(false)
    act(() => vi.advanceTimersByTime(30_000))
    expect(requests.map((request) => request.path)).toEqual(Array(2).fill('/health/overview?window=15m'))
    expect(result.current.data).toEqual({ groups: [] })
    await act(async () => requests[1].resolve({ groups: [{ name: 'new' }] }))
    expect(result.current.data).toEqual({ groups: [{ name: 'new' }] })
  } finally {
    hidden.mockRestore()
  }
})
