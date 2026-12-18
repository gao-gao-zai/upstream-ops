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
