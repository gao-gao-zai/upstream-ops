'use client'

import type { ReactNode } from 'react'

import { useAuth } from '@/lib/auth-context'

/**
 * RequirePermission：路由级权限守卫。
 *
 * 无权限时不渲染子路由，而是显示"无权访问"占位（不跳转 404，
 * 让用户知道页面存在但需要申请权限）。鉴权关闭/超管恒放行。
 */
export function RequirePermission({
  perm,
  children,
}: {
  /** 单个权限点；数组用 RequireAnyPermission。 */
  perm: string
  children: ReactNode
}) {
  const { can, status, authProvider } = useAuth()

  if (status !== 'authenticated') {
    // loading / anonymous 由 AuthGate 兜底，这里只处理已登录态。
    return null
  }

  if (!can(perm)) {
    return (
      <section className='space-y-2 py-12 text-center'>
        <h2 className='text-foreground text-base font-semibold'>
          无权访问此页面
        </h2>
        <p className='text-muted-foreground text-sm'>
          需要{' '}
          <code className='bg-muted/60 rounded px-1.5 py-0.5 text-xs'>
            {perm}
          </code>{' '}
          权限。
          {authProvider === 'newapi'
            ? '请联系管理员在 NewAPI 用户管理中授权。'
            : '请联系管理员在「设置 → 角色与权限」中为你的账号分配对应角色。'}
        </p>
      </section>
    )
  }

  return <>{children}</>
}

/**
 * RequireAnyPermission：任一权限满足即放行（例如设置页读 OR 用户管理读）。
 */
export function RequireAnyPermission({
  perms,
  children,
}: {
  perms: string[]
  children: ReactNode
}) {
  const { canAny, status } = useAuth()

  if (status !== 'authenticated') {
    return null
  }

  if (!canAny(perms)) {
    return (
      <section className='space-y-2 py-12 text-center'>
        <h2 className='text-foreground text-base font-semibold'>
          无权访问此页面
        </h2>
        <p className='text-muted-foreground text-sm'>
          需要以下权限之一：
          {perms.map((perm) => (
            <code
              key={perm}
              className='bg-muted/60 ml-1 rounded px-1.5 py-0.5 text-xs'
            >
              {perm}
            </code>
          ))}
          。请联系管理员分配对应角色。
        </p>
      </section>
    )
  }

  return <>{children}</>
}
