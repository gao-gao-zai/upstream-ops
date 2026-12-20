import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { createSharedQueryFetcher } from '../shared-query'

beforeEach(() => vi.useFakeTimers())
afterEach(() => vi.useRealTimers())

it('shares pending and completed responses, but refreshes a new tick or expired entry', async () => {
  const load = vi.fn(async () => ({ count: 1 }))
  const fetch = createSharedQueryFetcher(<T>() => load() as Promise<T>)
  const first = fetch('/summary', 'tick:1')
  expect(fetch('/summary', 'tick:1')).toBe(first)
  const response = await first
  expect(await fetch('/summary', 'tick:1')).toBe(response)
  expect(load).toHaveBeenCalledTimes(1)
  await fetch('/summary', 'tick:2')
  expect(load).toHaveBeenCalledTimes(2)
  await vi.advanceTimersByTimeAsync(800)
  expect(vi.getTimerCount()).toBe(0)
  await fetch('/summary', 'tick:1')
  expect(load).toHaveBeenCalledTimes(3)
})

it('evicts during bursts and releases all cached responses when polling stops', async () => {
  const load = vi.fn(async () => ({ payload: 'response' }))
  const fetch = createSharedQueryFetcher(<T>() => load() as Promise<T>)
  for (let tick = 0; tick < 1000; tick++) {
    await fetch('/summary', `tick:${tick}`)
  }
  expect(vi.getTimerCount()).toBe(128)
  await fetch('/summary', 'tick:999')
  expect(load).toHaveBeenCalledTimes(1000)
  await fetch('/summary', 'tick:0')
  expect(load).toHaveBeenCalledTimes(1001)
  expect(vi.getTimerCount()).toBe(128)
  await vi.advanceTimersByTimeAsync(800)
  expect(vi.getTimerCount()).toBe(0)
})

it('retries failures without retaining a rejected promise or caching an error', async () => {
  const load = vi.fn().mockRejectedValueOnce(new Error('unavailable')).mockResolvedValue('ok')
  const fetch = createSharedQueryFetcher(<T>() => load() as Promise<T>)
  await expect(fetch('/summary', 'tick:1')).rejects.toThrow('unavailable')
  expect(vi.getTimerCount()).toBe(0)
  await expect(fetch('/summary', 'tick:1')).resolves.toBe('ok')
  expect(load).toHaveBeenCalledTimes(2)
})

it('forces a fresh read for one URL and publishes it to ordinary consumers of that tick', async () => {
  const load = vi.fn().mockResolvedValueOnce('first').mockResolvedValueOnce('other').mockResolvedValueOnce('fresh')
  const fetch = createSharedQueryFetcher(<T>() => load() as Promise<T>)
  expect(await fetch('/summary', 0)).toBe('first')
  expect(await fetch('/other', 0)).toBe('other')
  expect(await fetch('/summary', 0, true)).toBe('fresh')
  expect(await fetch('/summary', 0)).toBe('fresh')
  expect(await fetch('/other', 0)).toBe('other')
  expect(load).toHaveBeenCalledTimes(3)
  expect(vi.getTimerCount()).toBe(2)
})

it('redirects waiters to the newest request and ignores late responses and errors', async () => {
  const pending: Array<{ resolve: (data: string) => void; reject: (error: Error) => void }> = []
  const fetch = createSharedQueryFetcher(<T>() =>
    new Promise<string>((resolve, reject) => pending.push({ resolve, reject })) as Promise<T>
  )
  const first = fetch('/summary', 1)
  const second = fetch('/summary', 1, true)
  const third = fetch('/summary', 1, true)
  pending[1].reject(new Error('old failure'))
  await vi.advanceTimersByTimeAsync(0)
  expect(fetch('/summary', 1)).toBe(third)
  pending[2].resolve('latest')
  expect(await Promise.all([first, second, third])).toEqual(['latest', 'latest', 'latest'])
  pending[0].resolve('old')
  await vi.advanceTimersByTimeAsync(0)
  expect(await fetch('/summary', 1)).toBe('latest')
  expect(vi.getTimerCount()).toBe(1)
  expect(pending).toHaveLength(3)
})
