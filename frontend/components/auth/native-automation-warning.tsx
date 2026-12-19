'use client'

import { createContext, useCallback, useContext, useEffect, useRef, type ReactNode } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'
import { useConfirm } from '@/components/ui/confirm-dialog'
import { apiFetch } from '@/lib/api'
import { rechargeI18n } from '@/lib/i18n'
import { isNativeAuth } from '@/lib/native-auth'

interface AutomationStatus {
  routing_enabled: boolean | null
  pricing_enabled: boolean | null
}

const AutomationCheckContext = createContext<() => void>(() => undefined)

export function useNativeAutomationCheck() {
  return useContext(AutomationCheckContext)
}

// AuthGate mounts this only for a verified native session with strategy:read.
export function NativeAutomationWarningProvider(props: { children: ReactNode }) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const { confirm, dialog } = useConfirm()
  const pending = useRef<AbortController | null>(null)
  const active = useRef(true)
  const check = useCallback(async (afterSave = true) => {
    pending.current?.abort()
    if (!active.current || !isNativeAuth()) return
    const request = new AbortController()
    pending.current = request
    try {
      // Overview polling deliberately keeps old data; authorization warnings
      // must use a separate read after the successful write has completed.
      const status = await apiFetch<AutomationStatus>('/strategy/automation-status', { cache: 'no-store', signal: request.signal })
      if (request.signal.aborted || !isNativeAuth()) return
      const missing: string[] = []
      if (status.routing_enabled === false) missing.push(t('Automatic routing is disabled or its authorization is no longer valid.'))
      if (status.pricing_enabled === false) missing.push(t('Automatic pricing is disabled or its authorization is no longer valid.'))
      if (missing.length > 0) {
        if (status.routing_enabled == null || status.pricing_enabled == null) missing.push(t('Some automation status could not be verified.'))
        void confirm({
          title: t('Automation is not fully enabled'),
          description: [...missing, t('Review automatic routing and automatic pricing authorization in Strategy. Saving policy changes requires authorization again.')].join(' '),
          confirmLabel: t('Got it'),
          hideCancel: true,
        })
      } else if (afterSave && (status.routing_enabled == null || status.pricing_enabled == null)) {
        toast.error(t('Changes were saved, but automation status could not be verified. Check authorization in Strategy.'))
      }
    } catch {
      if (!request.signal.aborted && isNativeAuth() && afterSave) {
        toast.error(t('Changes were saved, but automation status could not be verified. Check authorization in Strategy.'))
      }
    }
  }, [confirm, t])

  const initialCheck = useRef(check)
  useEffect(() => {
    // The host owns initial checks in embedded mode. Ordinary refreshes and
    // route changes must not create another initial warning.
    active.current = true
    if (window.parent === window) void initialCheck.current(false)
    return () => { active.current = false; pending.current?.abort() }
  }, [])

  const checkAfterSave = useCallback(() => { void check() }, [check])
  return <AutomationCheckContext.Provider value={checkAfterSave}>{props.children}{dialog}</AutomationCheckContext.Provider>
}
