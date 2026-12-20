'use client'

import { Plus, X } from 'lucide-react'
import { useId, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Field, FieldError, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Switch } from '@/components/ui/switch'
import type { HealthThresholdPolicy } from '@/lib/api-types'
import { rechargeI18n } from '@/lib/i18n'

export function NumberField({
  label,
  value,
  onChange,
  step = '1',
  min = '0',
  max,
  percentage = false,
}: {
  label: string
  value: number
  onChange: (value: number) => void
  step?: string
  min?: string
  max?: string
  percentage?: boolean
}) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const id = useId()
  const [invalid, setInvalid] = useState(false)
  let display = ''
  if (Number.isFinite(value)) {
    display = String(percentage ? Number((value * 100).toFixed(6)) : value)
  }
  return (
    <Field className='gap-1' data-invalid={invalid}>
      <FieldLabel htmlFor={id} className='text-muted-foreground text-xs'>
        {label}
        {percentage ? ' (%)' : ''}
      </FieldLabel>
      <Input
        id={id}
        required
        type='number'
        min={percentage ? '0.01' : min}
        max={percentage ? '100' : max}
        step={percentage ? 'any' : step}
        value={display}
        onChange={(event) => {
          setInvalid(!event.target.validity.valid)
          onChange(
            event.target.value === ''
              ? Number.NaN
              : Number(event.target.value) / (percentage ? 100 : 1)
          )
        }}
        onBlur={(event) => setInvalid(!event.target.validity.valid)}
        onInvalid={() => setInvalid(true)}
        aria-invalid={invalid}
        aria-describedby={invalid ? `${id}-error` : undefined}
        className='h-8 text-xs tabular-nums'
      />
      {invalid ? (
        <FieldError id={`${id}-error`}>
          {t('Enter a number within the allowed range.')}
        </FieldError>
      ) : null}
    </Field>
  )
}

type ThresholdSection =
  | 'unknown'
  | 'open'
  | 'degraded'
  | 'half_open'
  | 'healthy'

function StatusCodeFilterEditor({
  value,
  onChange,
}: {
  value: HealthThresholdPolicy
  onChange: (value: HealthThresholdPolicy) => void
}) {
  const [draft, setDraft] = useState('')
  const filter = value.observation_filter

  function updateFilter(
    patch: Partial<HealthThresholdPolicy['observation_filter']>
  ) {
    onChange({
      ...value,
      observation_filter: { ...filter, ...patch },
    })
  }

  function addStatusCodes() {
    const tokens = draft.split(/[\s,，]+/).filter(Boolean)
    if (tokens.length === 0) return
    const parsed = tokens.map((token) => Number(token))
    const invalid = parsed.find(
      (code) => !Number.isInteger(code) || code < 100 || code > 599
    )
    if (invalid != null) {
      toast.error('状态码必须是 100 到 599 之间的整数')
      return
    }
    const next = [...new Set([...filter.ignored_status_codes, ...parsed])].sort(
      (left, right) => left - right
    )
    if (next.length > 64) {
      toast.error('最多配置 64 个忽略状态码')
      return
    }
    updateFilter({ ignored_status_codes: next })
    setDraft('')
  }

  function removeStatusCode(code: number) {
    updateFilter({
      ignored_status_codes: filter.ignored_status_codes.filter(
        (item) => item !== code
      ),
    })
  }

  return (
    <div className='border-border border-t px-3 py-3'>
      <p className='mb-2 text-xs font-medium'>错误过滤</p>
      <div className='grid gap-4 lg:grid-cols-[minmax(0,1fr)_240px]'>
        <div className='space-y-2'>
          <Label className='text-muted-foreground text-[11px]'>
            忽略的下游状态码
          </Label>
          <div className='flex gap-2'>
            <Input
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              onBlur={() => {
                if (draft.trim()) addStatusCodes()
              }}
              onKeyDown={(event) => {
                if (event.key === 'Enter') {
                  event.preventDefault()
                  addStatusCodes()
                }
              }}
              placeholder='400, 404, 429'
              inputMode='numeric'
              className='h-8 text-xs'
            />
            <Button
              type='button'
              variant='outline'
              size='icon'
              className='size-8 shrink-0'
              onMouseDown={(event) => event.preventDefault()}
              onClick={addStatusCodes}
              aria-label='添加状态码'
              title='添加状态码'
            >
              <Plus className='size-4' />
            </Button>
          </div>
          <div className='flex min-h-7 flex-wrap gap-1.5'>
            {filter.ignored_status_codes.length > 0 ? (
              filter.ignored_status_codes.map((code) => (
                <Badge
                  key={code}
                  variant='outline'
                  className='gap-1 font-mono text-[10px]'
                >
                  {code}
                  <button
                    type='button'
                    onClick={() => removeStatusCode(code)}
                    className='text-muted-foreground hover:text-foreground'
                    aria-label={`移除状态码 ${code}`}
                  >
                    <X className='size-3' />
                  </button>
                </Badge>
              ))
            ) : (
              <span className='text-muted-foreground text-[11px]'>
                不忽略状态码
              </span>
            )}
          </div>
        </div>
        <div className='border-border flex items-center justify-between gap-3 border-l-0 lg:border-l lg:pl-4'>
          <Label className='text-xs font-medium'>忽略客户端取消</Label>
          <Switch
            checked={filter.ignore_client_cancelled}
            onCheckedChange={(checked) =>
              updateFilter({ ignore_client_cancelled: checked })
            }
            aria-label='忽略客户端取消'
          />
        </div>
      </div>
    </div>
  )
}

export function ThresholdEditor({
  value,
  onChange,
}: {
  value: HealthThresholdPolicy
  onChange: (value: HealthThresholdPolicy) => void
}) {
  function updateSection(
    section: ThresholdSection,
    patch: Record<string, number>
  ) {
    onChange({
      ...value,
      [section]: { ...value[section], ...patch },
    })
  }

  return (
    <div className='border-border border-y'>
      <div className='grid gap-3 px-3 py-3 sm:grid-cols-2 lg:grid-cols-4'>
        <NumberField
          label='评估窗口（秒）'
          value={value.evaluation_window_seconds}
          min='30'
          max='86400'
          onChange={(next) =>
            onChange({ ...value, evaluation_window_seconds: next })
          }
        />
      </div>
      <StatusCodeFilterEditor value={value} onChange={onChange} />
      <div className='border-border border-t px-3 py-3'>
        <p className='mb-2 text-xs font-medium'>未知状态</p>
        <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-4'>
          <NumberField
            label='样本过期（秒）'
            value={value.unknown.stale_after_seconds}
            min='1'
            onChange={(next) =>
              updateSection('unknown', { stale_after_seconds: next })
            }
          />
          <NumberField
            label='最小有效样本'
            value={value.unknown.minimum_samples}
            min='1'
            onChange={(next) =>
              updateSection('unknown', { minimum_samples: next })
            }
          />
        </div>
      </div>
      <div className='border-border border-t px-3 py-3'>
        <p className='mb-2 text-xs font-medium'>故障状态</p>
        <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-4'>
          <NumberField
            label='保守可用率 ≤'
            value={value.open.availability_enter}
            percentage
            onChange={(next) =>
              updateSection('open', { availability_enter: next })
            }
          />
          <NumberField
            label='统计最小样本'
            value={value.open.minimum_samples}
            min='1'
            onChange={(next) =>
              updateSection('open', { minimum_samples: next })
            }
          />
          <NumberField
            label='连续普通失败'
            value={value.open.consecutive_failures}
            min='1'
            onChange={(next) =>
              updateSection('open', { consecutive_failures: next })
            }
          />
          <NumberField
            label='连续鉴权失败'
            value={value.open.consecutive_auth_failures}
            min='1'
            onChange={(next) =>
              updateSection('open', { consecutive_auth_failures: next })
            }
          />
          <NumberField
            label='连续额度失败'
            value={value.open.consecutive_quota_failures}
            min='1'
            onChange={(next) =>
              updateSection('open', { consecutive_quota_failures: next })
            }
          />
          <NumberField
            label='持续命中（秒）'
            value={value.open.enter_for_seconds}
            onChange={(next) =>
              updateSection('open', { enter_for_seconds: next })
            }
          />
        </div>
      </div>
      <div className='border-border border-t px-3 py-3'>
        <p className='mb-2 text-xs font-medium'>降级状态</p>
        <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-4'>
          <NumberField
            label='可用率 ≤'
            value={value.degraded.availability_enter}
            percentage
            onChange={(next) =>
              updateSection('degraded', { availability_enter: next })
            }
          />
          <NumberField
            label='统计最小样本'
            value={value.degraded.minimum_samples}
            min='1'
            onChange={(next) =>
              updateSection('degraded', { minimum_samples: next })
            }
          />
          <NumberField
            label='最小失败数'
            value={value.degraded.minimum_failures}
            min='1'
            onChange={(next) =>
              updateSection('degraded', { minimum_failures: next })
            }
          />
          <NumberField
            label='TTFT P95 ≥（ms）'
            value={value.degraded.ttft_enter_ms}
            min='1'
            onChange={(next) =>
              updateSection('degraded', { ttft_enter_ms: next })
            }
          />
          <NumberField
            label='持续命中（秒）'
            value={value.degraded.enter_for_seconds}
            onChange={(next) =>
              updateSection('degraded', { enter_for_seconds: next })
            }
          />
        </div>
      </div>
      <div className='border-border border-t px-3 py-3'>
        <p className='mb-2 text-xs font-medium'>恢复观察</p>
        <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-4'>
          <NumberField
            label='故障冷却（秒）'
            value={value.half_open.open_cooldown_seconds}
            onChange={(next) =>
              updateSection('half_open', { open_cooldown_seconds: next })
            }
          />
          <NumberField
            label='连续探测成功'
            value={value.half_open.consecutive_probe_successes}
            min='1'
            onChange={(next) =>
              updateSection('half_open', { consecutive_probe_successes: next })
            }
          />
          <NumberField
            label='观察时间（秒）'
            value={value.half_open.observation_seconds}
            min='1'
            onChange={(next) =>
              updateSection('half_open', { observation_seconds: next })
            }
          />
          <NumberField
            label='允许失败数'
            value={value.half_open.maximum_failures}
            onChange={(next) =>
              updateSection('half_open', { maximum_failures: next })
            }
          />
        </div>
      </div>
      <div className='border-border border-t px-3 py-3'>
        <p className='mb-2 text-xs font-medium'>健康恢复</p>
        <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-4'>
          <NumberField
            label='恢复可用率 ≥'
            value={value.healthy.availability_recover}
            percentage
            onChange={(next) =>
              updateSection('healthy', { availability_recover: next })
            }
          />
          <NumberField
            label='恢复 TTFT ≤（ms）'
            value={value.healthy.ttft_recover_ms}
            min='1'
            onChange={(next) =>
              updateSection('healthy', { ttft_recover_ms: next })
            }
          />
          <NumberField
            label='连续成功次数'
            value={value.healthy.consecutive_successes}
            min='1'
            onChange={(next) =>
              updateSection('healthy', { consecutive_successes: next })
            }
          />
          <NumberField
            label='稳定持续（秒）'
            value={value.healthy.recover_for_seconds}
            onChange={(next) =>
              updateSection('healthy', { recover_for_seconds: next })
            }
          />
        </div>
      </div>
    </div>
  )
}
