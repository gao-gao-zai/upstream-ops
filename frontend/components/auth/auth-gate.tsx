"use client"

import { NativeAutomationWarningProvider } from '@/components/auth/native-automation-warning'
import { useAuth } from "@/lib/auth-context"
import { LoginPage } from "@/components/auth/login-page"
import type { ReactNode } from "react"
import { Button } from '@/components/ui/button'
import { notifyNativeParent } from '@/lib/native-auth'

/**
 * AuthGate 把根渲染分成三态：
 *   loading       本地有 token 但还没验完 — 显示占位
 *   anonymous     未登录 — 显示登录页
 *   authenticated 已登录 — 显示业务内容
 */
export function AuthGate({ children }: { children: ReactNode }) {
  const { status, authProvider, nativeSessionExpired, can } = useAuth()

  if (status === "loading") {
    return (
      <div className="flex min-h-screen items-center justify-center text-sm text-muted-foreground">
        加载中…
      </div>
    )
  }
  if (status === "anonymous") {
    if (authProvider === 'newapi') {
      return <div className="flex min-h-screen flex-col items-center justify-center gap-4 text-sm text-muted-foreground">
        <p>{nativeSessionExpired ? 'NewAPI 会话已失效，请在父页面重新登录。' : 'NewAPI 连接暂时不可用，请稍后重试。'}</p>
        <Button variant="outline" onClick={() => notifyNativeParent('upstreamops.session.expired')}>重新连接 NewAPI</Button>
      </div>
    }
    return <LoginPage />
  }
  if (authProvider === 'newapi' && can('strategy:read')) {
    return <NativeAutomationWarningProvider>{children}</NativeAutomationWarningProvider>
  }
  return <>{children}</>
}
