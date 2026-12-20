type QueryLoader = <T>(path: string) => Promise<T>

export type SharedQueryFetcher = ReturnType<typeof createSharedQueryFetcher>

interface PendingQuery {
  promise: Promise<unknown>
  follow: (replacement: Promise<unknown>) => void
}

interface CacheEntry {
  data: unknown
  expiresAt: number
  timer: ReturnType<typeof setTimeout>
}

// Each response expires even after its last consumer unmounts. A capacity
// bound also limits retention during bursts of requests within the TTL.
export function createSharedQueryFetcher(load: QueryLoader) {
  const inflight = new Map<string, PendingQuery>()
  const cache = new Map<string, CacheEntry>()
  const ttl = 800
  const capacity = 128

  function remove(key: string) {
    const entry = cache.get(key)
    if (entry) clearTimeout(entry.timer)
    cache.delete(key)
  }

  return function fetchShared<T>(path: string, tick: number | string, force = false): Promise<T> {
    const key = JSON.stringify([path, tick])
    const cached = cache.get(key)
    if (!force && cached && cached.expiresAt > Date.now()) {
      return Promise.resolve(cached.data as T)
    }
    if (cached) remove(key)
    const existing = inflight.get(key)
    if (existing && !force) return existing.promise as Promise<T>

    // A forced read supersedes even a pending GET started before a mutation.
    // Its other waiters should receive the new response without waiting for
    // the superseded transport to finish.
    let follow!: PendingQuery["follow"]
    const promise = new Promise<unknown>((resolve, reject) => {
      follow = resolve
      load<T>(path).then(resolve, reject)
    }).then((data) => {
      if (inflight.get(key)?.promise !== promise) return data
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
    }).finally(() => {
      if (inflight.get(key)?.promise === promise) inflight.delete(key)
    })
    inflight.set(key, { promise, follow })
    existing?.follow(promise)
    return promise as Promise<T>
  }
}
