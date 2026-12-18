'use client'

import { Outlet } from 'react-router-dom'

import { DockBar } from '@/components/monitor/dock-bar'
import { MonitorHeader } from '@/components/monitor/monitor-header'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { useAuth } from '@/lib/auth-context'

/**
 * AppShell 是所有路由共享的外壳：顶部 header + 中间 Outlet（+ 可选底部 dock）。
 *
 * 当前 Dock 暂时隐藏 —— 单用户 / 少量数据下单页布局比拆页好。
 * 把 SHOW_DOCK 改成 true 即可恢复底部导航 + 路由跳转。
 */
const SHOW_DOCK = false

export function AppShell() {
  const { nativePartialScope } = useAuth()
  return (
    <div className='bg-background min-h-screen'>
      <MonitorHeader />
      <main
        className={
          SHOW_DOCK
            ? 'mx-auto max-w-360 space-y-4 px-3 py-3 pb-24 sm:space-y-5 sm:px-5 sm:py-5'
            : 'mx-auto max-w-360 space-y-4 px-3 py-3 sm:space-y-5 sm:px-5 sm:py-5'
        }
      >
        {nativePartialScope && (
          <Alert>
            <AlertDescription>
              当前仅显示 NewAPI
              授权的渠道；统计、健康、路由建议和事件按此范围显示。共享配置、
              全局调价及自动策略需要全部渠道权限。
            </AlertDescription>
          </Alert>
        )}
        <Outlet />
      </main>
      {SHOW_DOCK ? <DockBar /> : null}
    </div>
  )
}
