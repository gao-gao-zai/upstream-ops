type QueryLoader = <T>(path: string) => Promise<T>

interface CacheEntry {
  data: unknown
  expiresAt: number
  timer: ReturnType<typeof setTimeout>
}

// Each response expires even after its last consumer unmounts. A capacity
// bound also limits retention during bursts of requests within the TTL.
export function createSharedQueryFetcher(load: QueryLoader) {
  const inflight = new Map<string, Promise<unknown>>()
  const cache = new Map<string, CacheEntry>()
  const ttl = 800
  const capacity = 128

  function remove(key: string) {
    const entry = cache.get(key)
    if (entry) clearTimeout(entry.timer)
    cache.delete(key)
  }

  return function fetchShared<T>(path: string, key: string): Promise<T> {
    const cached = cache.get(key)
    if (cached && cached.expiresAt > Date.now()) {
      return Promise.resolve(cached.data as T)
    }
    if (cached) remove(key)
    const existing = inflight.get(key)
    if (existing) return existing as Promise<T>

    const promise = load<T>(path).then((data) => {
      while (cache.size >= capacity) {
        remove(cache.keys().next().value!)
      }
      const entry: CacheEntry = {
        data,
        expiresAt: Date.now() + ttl,
        timer: setTimeout(() => {
          if (cache.get(key) === entry) remove(key)
        }, ttl),
      }
      cache.set(key, entry)
      return data
    }).finally(() => inflight.delete(key))
    inflight.set(key, promise)
    return promise
  }
}
