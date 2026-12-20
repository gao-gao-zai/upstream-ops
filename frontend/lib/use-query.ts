"use client"

import { useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import { QuerySessionContext, useRefreshTick } from "@/lib/refresh-context"
import type { SharedQueryFetcher } from "@/lib/shared-query"

export interface QueryState<T> {
  data: T | null
  loading: boolean
  error: string | null
  refetch: () => void
  setData: (data: T) => void
}

interface QueryResult<T> {
  owner: { key: string | null }
  request?: symbol
  // A successful GET can itself return null, for example /downstream.
  value?: { data: T }
  error?: string
}

type QueryLoader<T> = (key: string, tick: number, force: boolean, fetchShared: SharedQueryFetcher) => Promise<T>

/** Use a stable loader with a URL or a canonical list of channel IDs. */
export function useQuery<T>(key: string | null, load: QueryLoader<T>, watchRefresh = true): QueryState<T> {
  const refreshTick = useRefreshTick()
  const session = useContext(QuerySessionContext)
  const tick = watchRefresh && key !== null ? refreshTick : 0
  // Mask old results during render, before the next effect can start. A new
  // owner also rejects saved callbacks from an earlier visit to the same URL.
  const owner = useMemo(() => ({ key, session }), [key, session])
  const [result, setResult] = useState<QueryResult<T>>({ owner })
  const [revision, setRevision] = useState(0)
  const lastRevision = useRef(0)
  const currentSession = useRef(session)
  useLayoutEffect(() => { currentSession.current = session }, [session])
  const refetch = useCallback(() => {
    if (currentSession.current === session) setRevision((n) => n + 1)
  }, [session])
  const setData = useCallback((data: T) => {
    // Replacing the request also prevents an older GET overwriting this edit.
    setResult((prev) => prev.owner === owner ? { owner, value: { data } } : prev)
  }, [owner])

  useEffect(() => {
    const force = revision !== lastRevision.current
    lastRevision.current = revision
    if (owner.key === null || !owner.session) {
      setResult((prev) => prev.owner === owner ? prev : { owner })
      return
    }

    const request = Symbol()
    setResult((prev) => ({ owner, request, value: prev.owner === owner ? prev.value : undefined }))
    load(owner.key, tick, force, owner.session).then(
      (data) => setResult((prev) => prev.request === request ? { owner, value: { data } } : prev),
      (error: unknown) => {
        // A retry clears the error immediately. Discard denied data now so it
        // cannot briefly authorize controls before the retry succeeds.
        const denied = error instanceof Error && "status" in error && (error.status === 401 || error.status === 403)
        setResult((prev) => prev.request === request
          ? { owner, value: denied ? undefined : prev.value, error: error instanceof Error ? error.message : String(error) }
          : prev)
      },
    )
  }, [owner, load, tick, revision])

  const current = result.owner === owner ? result : undefined
  return {
    data: current?.value?.data ?? null,
    loading: key !== null && !current?.value && current?.error === undefined,
    error: current?.error ?? null,
    refetch,
    setData,
  }
}
