"use client"

import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from "react"
import { ChannelFormDialog } from "@/components/monitor/channel-form-dialog"
import type { Channel } from "@/lib/api-types"
import { useAuth } from "@/lib/auth-context"

interface AddChannelContextValue {
  canManage: boolean
  canConfigure: boolean
  openAdd: () => void
  openEdit: (channel: Channel) => void
}

const AddChannelContext = createContext<AddChannelContextValue | null>(null)

export function AddChannelProvider({ children }: { children: ReactNode }) {
  const { can, nativePartialScope } = useAuth()
  const canManage = can("channels:manage")
  // nativeScopeGuard permits enable/disable and clear-login-info in partial scope,
  // but requires full scope to create, edit or delete a channel.
  const canConfigure = canManage && !nativePartialScope
  const [target, setTarget] = useState<{ channel: Channel | null } | null>(null)

  useEffect(() => {
    if (!canConfigure) setTarget(null)
  }, [canConfigure])

  const openAdd = useCallback(() => {
    if (canConfigure) setTarget({ channel: null })
  }, [canConfigure])
  const openEdit = useCallback((channel: Channel) => {
    if (canConfigure) setTarget({ channel })
  }, [canConfigure])

  return (
    <AddChannelContext.Provider value={{ canManage, canConfigure, openAdd, openEdit }}>
      {children}
      {canConfigure && target && (
        <ChannelFormDialog
          open
          channel={target.channel}
          onOpenChange={(open) => {
            // A late save must not close a subsequently opened form.
            if (!open) setTarget((current) => current === target ? null : current)
          }}
        />
      )}
    </AddChannelContext.Provider>
  )
}

export function useAddChannel(): AddChannelContextValue {
  const ctx = useContext(AddChannelContext)
  if (!ctx) {
    throw new Error("useAddChannel must be used inside AddChannelProvider")
  }
  return ctx
}
