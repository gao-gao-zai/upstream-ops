"use client"

import { useCallback, useEffect, useRef, useState } from "react"

import { Button } from "@/components/ui/button"
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog"
import { Input } from "@/components/ui/input"
import { Label } from "@/components/ui/label"
import { useAuth } from "@/lib/auth-context"
import { setStepUpPrompter } from "@/lib/api"

interface PendingStepUp {
  /** 需要的权限（用于提示文案）。 */
  required?: string
  resolve: (verified: boolean) => void
}

/**
 * GlobalStepUpDialog：全站唯一的 step-up 口令对话框。
 *
 * 由 AuthProvider 挂载，通过 apiFetch 的全局提示器触发：
 * 任何接口返回 403 step_up_required → 这里弹框 → 验证成功后 apiFetch
 * 自动重放原请求，调用方代码完全无感知，不需要每个页面自己处理。
 *
 * 并发场景：多个请求同时要求 step-up 时排队，一次验证全部放行
 * （后端 5 分钟窗口内不再重复要求）。
 */
export function GlobalStepUpDialog() {
  const { stepUp, authDisabled } = useAuth()
  const [current, setCurrent] = useState<PendingStepUp | null>(null)
  const queueRef = useRef<PendingStepUp[]>([])
  const [password, setPassword] = useState("")
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const takeNext = useCallback(() => {
    const next = queueRef.current.shift()
    if (next) {
      setCurrent(next)
      setPassword("")
      setError(null)
    } else {
      setCurrent(null)
    }
  }, [])

  /** 供 apiFetch 调用的入队接口：返回 Promise，验证结果由 resolve 回传。 */
  const enqueue = useCallback(
    (info: { required?: string }): Promise<boolean> => {
      return new Promise<boolean>((resolve) => {
        queueRef.current.push({ required: info.required, resolve })
        // 若当前没有弹着的对话框，取队首开始。
        setCurrent((prev) => {
          if (prev === null) {
            const next = queueRef.current.shift()
            if (next) {
              setPassword("")
              setError(null)
              return next
            }
          }
          return prev
        })
      })
    },
    [],
  )

  // 注册给 apiFetch 的全局提示器。鉴权关闭时不存在 step-up，直接通过。
  useEffect(() => {
    if (authDisabled) return
    setStepUpPrompter(enqueue)
    return () => setStepUpPrompter(null)
  }, [authDisabled, enqueue])

  function handleCancel() {
    if (busy) return
    current?.resolve(false)
    takeNext()
  }

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault()
    if (!password || busy || !current) return
    setBusy(true)
    setError(null)
    try {
      await stepUp(password)
      current.resolve(true)
      setPassword("")
      takeNext()
    } catch (err) {
      setError(err instanceof Error ? err.message : "验证失败，请重试")
    } finally {
      setBusy(false)
    }
  }

  return (
    <Dialog open={current !== null} onOpenChange={(next) => !next && handleCancel()}>
      <DialogContent className="sm:max-w-sm">
        <DialogHeader>
          <DialogTitle>需要重新验证口令</DialogTitle>
          <DialogDescription>
            {current?.required
              ? `此操作需要权限「${current.required}」，属于高危操作。`
              : "这是一个高危操作。"}
            请重新输入登录口令确认身份，验证后 5 分钟内无需重复输入。
          </DialogDescription>
        </DialogHeader>
        <form onSubmit={handleSubmit} className="space-y-4">
          <div className="space-y-2">
            <Label htmlFor="global-stepup-password">登录口令</Label>
            <Input
              id="global-stepup-password"
              type="password"
              autoComplete="current-password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              autoFocus
            />
            {error ? <p className="text-destructive text-sm">{error}</p> : null}
          </div>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={handleCancel} disabled={busy}>
              取消
            </Button>
            <Button type="submit" disabled={!password || busy}>
              {busy ? "验证中…" : "确认"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
