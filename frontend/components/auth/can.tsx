"use client"

import type { ReactNode } from "react"

import { useAuth } from "@/lib/auth-context"

/**
 * Can：按权限条件渲染。
 *
 * ```tsx
 * <Can perm="channels:manage">
 *   <Button>新建渠道</Button>
 * </Can>
 * ```
 *
 * fallback 在无权限时渲染（默认 null）。鉴权关闭/超管恒放行。
 */
export function Can({
  perm,
  children,
  fallback = null,
}: {
  perm: string
  children: ReactNode
  fallback?: ReactNode
}) {
  const { can } = useAuth()
  if (!can(perm)) return fallback
  return <>{children}</>
}

/**
 * CanAny：任一权限满足即渲染（用于"读或写都可进入"的入口）。
 */
export function CanAny({
  perms,
  children,
  fallback = null,
}: {
  perms: string[]
  children: ReactNode
  fallback?: ReactNode
}) {
  const { canAny } = useAuth()
  if (!canAny(perms)) return fallback
  return <>{children}</>
}
