'use client'

import { zodResolver } from '@hookform/resolvers/zod'
import { Loader2, RefreshCw, Save } from 'lucide-react'
import { useCallback, useEffect, useState } from 'react'
import { useForm } from 'react-hook-form'
import { toast } from 'sonner'
import { z } from 'zod'

import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import {
  Field,
  FieldError,
  FieldGroup,
  FieldLabel,
} from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { apiFetch } from '@/lib/api'
import type {
  DownstreamRemoteChannel,
  NativeControlChannel,
  NativeControlResult,
} from '@/lib/api-types'

const schema = z.object({
  priority: z
    .string()
    .trim()
    .regex(/^-?\d+$/, '请输入整数')
    .refine(
      (value) =>
        Number.isSafeInteger(Number(value)) &&
        Math.abs(Number(value)) <= 1000000,
      '优先级范围为 -1000000 至 1000000'
    ),
  weight: z
    .string()
    .trim()
    .regex(/^\d+$/, '请输入非负整数')
    .refine(
      (value) =>
        Number.isSafeInteger(Number(value)) && Number(value) <= 1000000,
      '权重范围为 0 至 1000000'
    ),
})

interface Props {
  channel: DownstreamRemoteChannel
  onClose: () => void
  onUpdated: () => void
}

export function NativeChannelControl(props: Props) {
  const [current, setCurrent] = useState<NativeControlChannel | null>(null)
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  // Keep the exact body after an uncertain outcome. A retry obtains a fresh
  // one-use proof, but uses the same durable command ID and original versions.
  const [command, setCommand] = useState<string | null>(null)
  const form = useForm<z.infer<typeof schema>>({
    resolver: zodResolver(schema),
    defaultValues: { priority: '', weight: '' },
  })
  const reset = form.reset
  const saving = form.formState.isSubmitting

  const read = useCallback(
    async (signal?: AbortSignal) => {
      setLoading(true)
      setError('')
      try {
        const states = await apiFetch<NativeControlChannel[]>(
          '/downstream/control',
          { signal }
        )
        if (signal?.aborted) return
        const state = states.find((item) => item.id === props.channel.id)
        if (!state) throw new Error('渠道已不存在，请刷新列表')
        setCurrent(state)
        reset({
          priority: String(state.priority ?? 0),
          weight: String(state.weight ?? 0),
        })
        setCommand(null)
      } catch (err) {
        if (!signal?.aborted) {
          setError(err instanceof Error ? err.message : '读取渠道状态失败')
        }
      } finally {
        if (!signal?.aborted) setLoading(false)
      }
    },
    [props.channel.id, reset]
  )

  useEffect(() => {
    const controller = new AbortController()
    void read(controller.signal)
    return () => controller.abort()
  }, [read])

  const submit = form.handleSubmit(async (values) => {
    if (!current || current.status !== 1 || loading) return
    const body =
      command ??
      JSON.stringify({
        command_id: crypto.randomUUID(),
        channels: [
          {
            id: current.id,
            expected_version: current.version,
            priority: Number(values.priority),
            weight: Number(values.weight),
          },
        ],
      })
    setCommand(body)
    setError('')
    try {
      const result = await apiFetch<NativeControlResult>(
        '/downstream/control',
        {
          method: 'PATCH',
          body,
        }
      )
      props.onUpdated()
      if (!result.verified) {
        setError('命令已提交，但渠道当前状态与本次设置不同。请重新读取并确认。')
      } else if (!result.cache_synced) {
        setError('设置已保存，缓存同步尚未确认。可重新验证并确认结果。')
      } else {
        toast.success('渠道优先级和权重已保存')
        props.onClose()
      }
    } catch (err) {
      setError(err instanceof Error ? err.message : '保存结果尚未确认')
    }
  })

  return (
    <Sheet
      open
      onOpenChange={(open) => {
        if (!open && !saving) props.onClose()
      }}
    >
      <SheetContent className='w-full overflow-y-auto sm:max-w-md'>
        <SheetHeader>
          <SheetTitle>渠道调度设置</SheetTitle>
          <SheetDescription>
            {props.channel.name} · #{props.channel.id}
            。保存后立即影响渠道选择，需通过 NewAPI 安全验证。
          </SheetDescription>
        </SheetHeader>
        <form onSubmit={submit} className='flex flex-1 flex-col gap-4 px-4'>
          {loading && (
            <p role='status' className='text-muted-foreground text-sm'>
              正在读取当前设置…
            </p>
          )}
          {current && current.status !== 1 && (
            <Alert>
              <AlertTitle>渠道已停用</AlertTitle>
              <AlertDescription>
                请在 NewAPI 渠道管理中确认状态后再调整。
              </AlertDescription>
            </Alert>
          )}
          <FieldGroup>
            <Field data-invalid={!!form.formState.errors.priority}>
              <FieldLabel htmlFor='native-channel-priority'>优先级</FieldLabel>
              <Input
                id='native-channel-priority'
                inputMode='numeric'
                {...form.register('priority')}
                disabled={
                  loading || saving || !!command || current?.status !== 1
                }
                aria-invalid={!!form.formState.errors.priority}
              />
              <FieldError>{form.formState.errors.priority?.message}</FieldError>
            </Field>
            <Field data-invalid={!!form.formState.errors.weight}>
              <FieldLabel htmlFor='native-channel-weight'>权重</FieldLabel>
              <Input
                id='native-channel-weight'
                inputMode='numeric'
                {...form.register('weight')}
                disabled={
                  loading || saving || !!command || current?.status !== 1
                }
                aria-invalid={!!form.formState.errors.weight}
              />
              <FieldError>{form.formState.errors.weight?.message}</FieldError>
            </Field>
          </FieldGroup>
          {error && (
            <Alert variant='destructive'>
              <AlertTitle>请确认操作结果</AlertTitle>
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          )}
          {command && (
            <p className='text-muted-foreground text-xs'>
              本次命令已保留。重试会重新安全验证并确认同一条命令；重新读取后可编辑新的设置。
            </p>
          )}
          <SheetFooter className='px-0'>
            <Button
              type='submit'
              disabled={loading || saving || current?.status !== 1}
            >
              {saving ? (
                <Loader2 aria-hidden='true' className='animate-spin' />
              ) : (
                <Save aria-hidden='true' />
              )}
              {command ? '重新验证并确认结果' : '验证并保存'}
            </Button>
            <Button
              type='button'
              variant='outline'
              disabled={loading || saving}
              onClick={() => void read()}
            >
              <RefreshCw aria-hidden='true' />
              重新读取
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  )
}
