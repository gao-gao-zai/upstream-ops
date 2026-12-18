'use client'

import {
  CheckCircle2,
  ChevronRight,
  KeyRound,
  Layers3,
  Loader2,
  Pencil,
  Plus,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  Trash2,
  X,
} from 'lucide-react'
import { useEffect, useId, useMemo, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import {
  Accordion,
  AccordionContent,
  AccordionItem,
  AccordionTrigger,
} from '@/components/ui/accordion'
import { Alert, AlertDescription, AlertTitle } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { useConfirm } from '@/components/ui/confirm-dialog'
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog'
import {
  Empty,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from '@/components/ui/empty'
import { Field, FieldError, FieldLabel } from '@/components/ui/field'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectSeparator,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { Switch } from '@/components/ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { apiFetch, isApiError } from '@/lib/api'
import type {
  ChannelAPIKey,
  ChannelAPIKeyGroup,
  HealthBackfillAPIFormat,
  HealthDedicatedProbePlanResult,
  HealthProbeKey,
  HealthProbePlan,
  HealthProbeSource,
  HealthSettings,
  HealthState,
  HealthTarget,
  HealthTargetOverrides,
  HealthThresholdPolicy,
  HealthThresholdPreview,
} from '@/lib/api-types'
import { decimal } from '@/lib/format'
import { stateClass, stateText } from '@/lib/health-state'
import { rechargeI18n } from '@/lib/i18n'

import { StateBadge } from './state-badge'

const strategyHealthyStateOptions: Array<{
  state: Exclude<HealthState, 'healthy'>
  label: string
}> = [
  { state: 'unknown', label: '未知' },
  { state: 'degraded', label: '降级' },
  { state: 'half_open', label: '恢复观察' },
  { state: 'open', label: '故障' },
  { state: 'manual_off', label: '手动停用' },
]

function channelSelection(
  targets: HealthTarget[],
  selected: Set<number>
): boolean | 'indeterminate' {
  if (
    targets.length > 0 &&
    targets.every((target) => selected.has(target.id))
  ) {
    return true
  }
  if (targets.some((target) => selected.has(target.id))) return 'indeterminate'
  return false
}

function NumberField({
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

function cloneThresholds(value: HealthThresholdPolicy): HealthThresholdPolicy {
  const observationFilter = value.observation_filter ?? {
    ignored_status_codes: [400, 401, 403, 404, 422, 429],
    ignore_client_cancelled: true,
  }
  return {
    ...value,
    observation_filter: {
      ...observationFilter,
      ignored_status_codes: [...observationFilter.ignored_status_codes],
    },
    unknown: { ...value.unknown },
    open: { ...value.open },
    degraded: { ...value.degraded },
    half_open: { ...value.half_open },
    healthy: { ...value.healthy },
  }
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

function ThresholdEditor({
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
          step='30'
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

function targetHasOverride(target: HealthTarget) {
  return (
    target.backfill_delay_seconds_override != null ||
    target.poll_interval_seconds_override != null ||
    target.threshold_overrides != null
  )
}

const defaultGeneration = { max_output_tokens: 64, reasoning_effort: 'auto' }
type ProbeGeneration = typeof defaultGeneration

function minimumTokens(format: HealthBackfillAPIFormat) {
  return format === 'openai_responses' ? 16 : 1
}

function validTokens(tokens: number, format: HealthBackfillAPIFormat) {
  return Number.isSafeInteger(tokens) && tokens >= minimumTokens(format)
}

function autoEffort(model: string) {
  switch (model.trim().toLowerCase()) {
    case 'gpt-6.1-sol': return 'low'
    case 'gpt-6.1-terra': return 'none'
    default: return ''
  }
}

function probeEfforts(model: string) {
  const lowest = autoEffort(model)
  const options = ['low', 'medium', 'high', 'xhigh', 'max']
  if (!lowest) options.unshift('minimal')
  if (lowest !== 'low') options.unshift('none')
  return options
}

function generationForModel(model: string, effort: string) {
  return effort === 'default' || probeEfforts(model).includes(effort)
    ? effort
    : 'auto'
}

function ProbeGenerationFields({
  draft, format, onChange, disabled = false,
}: {
  draft: ProbeGeneration & { model: string }
  format: HealthBackfillAPIFormat
  onChange: (changes: Partial<ProbeGeneration>) => void
  disabled?: boolean
}) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const id = useId()
  const automatic = autoEffort(draft.model) || t('Model default')
  return (
    <fieldset disabled={disabled} className='grid min-w-0 gap-4 sm:grid-cols-2'>
      <div className='space-y-1'>
        <NumberField
          key={format}
          label={t('Max output tokens')}
          min={String(minimumTokens(format))}
          value={draft.max_output_tokens}
          onChange={(max_output_tokens) => onChange({ max_output_tokens })}
        />
        <p className='text-muted-foreground text-xs'>
          {t('At least {{value}}', { value: minimumTokens(format) })}
        </p>
      </div>
      {format !== 'anthropic_messages' && (
        <div className='space-y-1'>
          <Label htmlFor={id} className='text-muted-foreground text-xs'>
            {t('Reasoning Effort')}
          </Label>
          <Select
            disabled={disabled}
            value={draft.reasoning_effort}
            onValueChange={(reasoning_effort) => onChange({ reasoning_effort })}
          >
            <SelectTrigger id={id} className='w-full'>
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value='auto'>{t('Auto')} · {automatic}</SelectItem>
              <SelectItem value='default'>{t('Model default')}</SelectItem>
              {probeEfforts(draft.model).map((effort) => (
                <SelectItem key={effort} value={effort}>{effort}</SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
      )}
    </fieldset>
  )
}

type HealthProbePlanDraft = ProbeGeneration & Pick<
  HealthProbePlan,
  | 'name'
  | 'enabled'
  | 'probe_only'
  | 'upstream_channel_id'
  | 'upstream_key_id'
  | 'model'
  | 'api_format'
>

type ProbeSourceOption = {
  value: string
  upstreamChannelID: number
  upstreamChannelName: string
  upstreamKeyID: number
  upstreamKeyName: string
  upstreamGroupKey: string
  upstreamGroupName: string
  upstreamGroupDescription?: string
  upstreamGroupRatio?: number
  status?: string
}

type DownstreamTargetGroup = {
  key: string
  name: string
  targets: HealthTarget[]
}

type DedicatedProbePlanDraft = ProbeGeneration & {
  targetID: number
  name: string
  upstreamChannelID: number
  upstreamChannelName: string
  upstreamGroupKey: string
  upstreamGroupName: string
  model: string
  apiFormat: HealthBackfillAPIFormat
}

type ProbeKeyCreation = {
  operation_id: string
  channel_id: number
  group_key: string
  budget: number
}

type DedicatedPlanCreation = ProbeKeyCreation & ProbeGeneration & {
  name: string
  model: string
  api_format: HealthBackfillAPIFormat
}

const createDedicatedProbePlanValue = '__create_dedicated_probe_plan__'

function upstreamKeyGroupKey(key: ChannelAPIKey) {
  if (key.group_id != null) return `id:${key.group_id}`
  const code = key.group?.trim()
  if (code) return `code:${code}`
  const name = key.group_name?.trim()
  if (name) return `name:${name}`
  return 'default'
}

function upstreamKeyGroupName(key: ChannelAPIKey) {
  return (
    key.group_name?.trim() ||
    key.group?.trim() ||
    (key.group_id != null ? `分组 #${key.group_id}` : '默认上游分组')
  )
}

function upstreamAPIKeyGroupKey(group: ChannelAPIKeyGroup) {
  if (group.id != null) return `id:${group.id}`
  const name = group.name.trim()
  return name ? `code:${name}` : 'default'
}

function downstreamTargetGroup(target: HealthTarget) {
  const names = [
    ...new Set(
      target.downstream_groups.map((name) => name.trim()).filter(Boolean)
    ),
  ].sort((left, right) => left.localeCompare(right, 'zh-CN'))
  return {
    key: names.length > 0 ? names.join('\u0000') : '__ungrouped__',
    name: names.length > 0 ? names.join(' / ') : '未分组',
  }
}

function targetUpstreamGroup(
  target: HealthTarget,
  probeSources: HealthProbeSource[]
) {
  const source = probeSources.find(
    (item) => item.channel_id === target.upstream_channel_id
  )
  const targetGroupName = target.upstream_group?.trim()
  if (!source) {
    return targetGroupName && targetGroupName !== '未知'
      ? { key: `name:${targetGroupName}`, name: targetGroupName }
      : null
  }

  const boundKey = source.keys.find((key) => key.id === target.upstream_key_id)
  if (boundKey) {
    const groupKey = upstreamKeyGroupKey(boundKey)
    const boundGroupName = upstreamKeyGroupName(boundKey)
    const metadata = source.groups.find(
      (group) =>
        upstreamAPIKeyGroupKey(group) === groupKey ||
        group.name.trim() === boundGroupName
    )
    return {
      key: metadata ? upstreamAPIKeyGroupKey(metadata) : groupKey,
      name: metadata?.name.trim() || boundGroupName,
    }
  }

  const groupName = targetGroupName
  if (!groupName) return null
  const metadata = source.groups.find(
    (group) => group.name.trim() === groupName
  )
  if (metadata) {
    return {
      key: upstreamAPIKeyGroupKey(metadata),
      name: metadata.name.trim(),
    }
  }
  const groupKey = source.keys.find(
    (key) =>
      key.group_name?.trim() === groupName || key.group?.trim() === groupName
  )
  if (groupKey) {
    return {
      key: upstreamKeyGroupKey(groupKey),
      name: upstreamKeyGroupName(groupKey),
    }
  }
  if (groupName !== '未知') return { key: `name:${groupName}`, name: groupName }
  return null
}

function thresholdSettingsSignature(
  defaults: HealthSettings['defaults'],
  targets: HealthTarget[]
) {
  return JSON.stringify({
    defaults: defaults.thresholds,
    targets: targets
      .filter((target) => !target.retired_at)
      .map((target) => ({
        id: target.id,
        thresholds: target.threshold_overrides ?? null,
      })),
  })
}

function ProbeSourcesControl(props: {
  sources: HealthProbeSource[]
  error: string
  loading: boolean
  onLoad: () => void
  groupsOnly?: boolean
}) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const failures = props.sources.filter((source) => source.error)
  const reload = props.sources.length > 0 || Boolean(props.error)
  let loadLabel = reload
    ? t('Reload upstream sources')
    : t('Load upstream groups and keys')
  if (props.groupsOnly) {
    loadLabel = reload ? t('Reload upstream groups') : t('Load upstream groups')
  }
  return (
    <div className='mt-3 space-y-2'>
      <p className='text-muted-foreground text-xs'>
        {props.groupsOnly
          ? t('Only groups from the selected provider will be loaded.')
          : t(
              'Upstream groups and keys load only on request. Loading contacts providers.'
            )}
      </p>
      <Button
        type='button'
        variant='outline'
        size='sm'
        onClick={props.onLoad}
        disabled={props.loading}
      >
        {props.loading ? <Loader2 className='animate-spin' /> : <RefreshCw />}
        {loadLabel}
      </Button>
      {props.error || failures.length > 0 ? (
        <Alert variant='destructive'>
          <AlertTitle>{t('Some upstream sources are unavailable')}</AlertTitle>
          <AlertDescription className='min-w-0 break-words'>
            {props.error ? <p>{props.error}</p> : null}
            {failures.map((source) => (
              <p key={source.channel_id}>
                {source.channel_name}:{' '}
                {source.error
                  ?.split('; ')
                  .map((message) => {
                    switch (message) {
                      case 'Upstream metadata request timed out. Retry this provider.':
                        return t(
                          'Upstream metadata request timed out. Retry this provider.'
                        )
                      case 'Upstream metadata request was cancelled.':
                        return t('Upstream metadata request was cancelled.')
                      case 'Unable to read upstream metadata. Check the provider login and connection.':
                        return t(
                          'Unable to read upstream metadata. Check the provider login and connection.'
                        )
                      default:
                        return t(message)
                    }
                  })
                  .join('; ')}
              </p>
            ))}
          </AlertDescription>
        </Alert>
      ) : null}
    </div>
  )
}

export default function TargetSettingsSheet({
  open,
  onOpenChange,
  settings,
  loading,
  onSaved,
  onReload,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
  settings: HealthSettings | null
  loading: boolean
  onSaved: () => void
  onReload: () => void
}) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const [draft, setDraft] = useState<HealthTarget[]>([])
  const [plans, setPlans] = useState<HealthProbePlan[]>([])
  const [probeKeys, setProbeKeys] = useState<HealthProbeKey[]>([])
  const [keyBudget, setKeyBudget] = useState('')
  const [keyCreation, setKeyCreation] = useState<ProbeKeyCreation | null>(null)
  const [dedicatedBudget, setDedicatedBudget] = useState('')
  const [dedicatedCreation, setDedicatedCreation] = useState<DedicatedPlanCreation | null>(null)
  const [reviewingKeyID, setReviewingKeyID] = useState<number | null>(null)
  const [probeSources, setProbeSources] = useState<HealthProbeSource[]>([])
  const [probeSourcesLoading, setProbeSourcesLoading] = useState(false)
  const [probeSourcesError, setProbeSourcesError] = useState('')
  const [defaults, setDefaults] = useState<HealthSettings['defaults'] | null>(
    null
  )
  const [saving, setSaving] = useState(false)
  const [previewing, setPreviewing] = useState(false)
  const [preview, setPreview] = useState<HealthThresholdPreview | null>(null)
  const [activeTab, setActiveTab] = useState('channels')
  const [expandedTargetID, setExpandedTargetID] = useState<number | null>(null)
  const [selectedTargetIDs, setSelectedTargetIDs] = useState<Set<number>>(
    new Set()
  )
  const [editingPlanID, setEditingPlanID] = useState<number | 'new' | null>(
    null
  )
  const [planDraft, setPlanDraft] = useState<HealthProbePlanDraft | null>(null)
  const [selectedProbeGroup, setSelectedProbeGroup] = useState('')
  const [savingPlan, setSavingPlan] = useState(false)
  const [deletingPlan, setDeletingPlan] = useState(false)
  const [dedicatedPlanDraft, setDedicatedPlanDraft] =
    useState<DedicatedProbePlanDraft | null>(null)
  const [creatingDedicatedPlan, setCreatingDedicatedPlan] = useState(false)
  const [search, setSearch] = useState('')
  const [monitorFilter, setMonitorFilter] = useState('all')
  const [initialSettings, setInitialSettings] = useState('')
  const [initialPlan, setInitialPlan] = useState('')
  const [initialDedicatedPlan, setInitialDedicatedPlan] = useState('')
  const [createdKeyNames, setCreatedKeyNames] = useState<string[]>([])
  const [initialThresholds, setInitialThresholds] = useState('')
  const formRef = useRef<HTMLFormElement>(null)
  const policyTrigger = useRef<HTMLButtonElement | null>(null)
  const planTrigger = useRef<HTMLButtonElement | null>(null)
  const sourcesRequest = useRef<AbortController | null>(null)
  const { confirm, dialog } = useConfirm()

  useEffect(() => {
    if (!open) sourcesRequest.current?.abort()
    return () => sourcesRequest.current?.abort()
  }, [open])

  useEffect(() => {
    if (!settings || !open) return
    const targets = settings.targets.map((target) => ({
      ...target,
      strategy_healthy_states: target.strategy_healthy_states ?? [],
      probe_plan_id: target.probe_plan_id ?? null,
      threshold_overrides: target.threshold_overrides
        ? cloneThresholds(target.threshold_overrides)
        : null,
      effective_thresholds: cloneThresholds(target.effective_thresholds),
    }))
    const nextDefaults = {
      ...settings.defaults,
      thresholds: cloneThresholds(settings.defaults.thresholds),
    }
    setDraft(targets)
    setPlans(settings.probe_plans ?? [])
    setProbeKeys(settings.probe_keys ?? [])
    setKeyBudget('')
    setKeyCreation(null)
    setDedicatedBudget('')
    setDedicatedCreation(null)
    setProbeSources([])
    setProbeSourcesError('')
    setDefaults(nextDefaults)
    setPreview(null)
    setActiveTab('channels')
    setExpandedTargetID(null)
    setSelectedTargetIDs(new Set())
    setEditingPlanID(null)
    setPlanDraft(null)
    setSelectedProbeGroup('')
    setDedicatedPlanDraft(null)
    setCreatingDedicatedPlan(false)
    setSearch('')
    setMonitorFilter('all')
    setCreatedKeyNames([])
    setInitialSettings(JSON.stringify({ defaults: nextDefaults, targets }))
    setInitialThresholds(thresholdSettingsSignature(nextDefaults, targets))
  }, [settings, open])

  const currentTargets = useMemo(
    () => draft.filter((target) => !target.retired_at),
    [draft]
  )

  const filteredTargets = useMemo(() => {
    const query = search.trim().toLowerCase()
    return currentTargets.filter((target) => {
      if (monitorFilter === 'enabled' && !target.enabled) return false
      if (monitorFilter === 'disabled' && target.enabled) return false
      if (monitorFilter === 'unassigned' && target.probe_plan_id) return false
      const plan = plans.find((item) => item.id === target.probe_plan_id)
      return (
        !query ||
        String(target.downstream_channel_id).includes(
          query.replace(/^#/, '')
        ) ||
        target.name.toLowerCase().includes(query) ||
        target.upstream_channel_name?.toLowerCase().includes(query) ||
        target.upstream_key_name?.toLowerCase().includes(query) ||
        target.downstream_groups.some((group) =>
          group.toLowerCase().includes(query)
        ) ||
        plan?.name.toLowerCase().includes(query)
      )
    })
  }, [currentTargets, plans, search, monitorFilter])

  useEffect(() => {
    const visible = new Set(filteredTargets.map((target) => target.id))
    setSelectedTargetIDs((current) => {
      const next = new Set([...current].filter((id) => visible.has(id)))
      return next.size === current.size ? current : next
    })
  }, [filteredTargets])

  const sourceOptions = useMemo(() => {
    const options = new Map<string, ProbeSourceOption>()
    for (const source of probeSources) {
      for (const key of source.keys) {
        if (key.status && key.status !== 'active') continue
        const value = `${source.channel_id}:${key.id}`
        options.set(value, {
          value,
          upstreamChannelID: source.channel_id,
          upstreamChannelName: source.channel_name,
          upstreamKeyID: key.id,
          upstreamKeyName: key.name || `Key #${key.id}`,
          upstreamGroupKey: upstreamKeyGroupKey(key),
          upstreamGroupName: upstreamKeyGroupName(key),
          upstreamGroupDescription: key.group_description,
          upstreamGroupRatio: key.group_ratio,
          status: key.status,
        })
      }
    }
    for (const key of probeKeys) {
      if (key.upstream_key_id <= 0 || !['unused', 'in_use'].includes(key.state)) continue
      const value = `${key.upstream_channel_id}:${key.upstream_key_id}`
      if (options.has(value)) continue
      const channel = currentTargets.find((target) => target.upstream_channel_id === key.upstream_channel_id)
      options.set(value, {
        value,
        upstreamChannelID: key.upstream_channel_id,
        upstreamChannelName: channel?.upstream_channel_name || `上游 #${key.upstream_channel_id}`,
        upstreamKeyID: key.upstream_key_id,
        upstreamKeyName: key.name,
        upstreamGroupKey: key.group_key,
        upstreamGroupName: key.group_name,
        status: 'active',
      })
    }
    for (const target of currentTargets) {
      if (!target.upstream_channel_id || !target.upstream_key_id) continue
      const value = `${target.upstream_channel_id}:${target.upstream_key_id}`
      if (options.has(value)) continue
      options.set(value, {
        value,
        upstreamChannelID: target.upstream_channel_id,
        upstreamChannelName:
          target.upstream_channel_name || `上游 #${target.upstream_channel_id}`,
        upstreamKeyID: target.upstream_key_id,
        upstreamKeyName:
          target.upstream_key_name || `Key #${target.upstream_key_id}`,
        upstreamGroupKey: target.upstream_group?.trim()
          ? `name:${target.upstream_group.trim()}`
          : 'default',
        upstreamGroupName: target.upstream_group?.trim() || '默认上游分组',
      })
    }
    for (const plan of plans) {
      const value = `${plan.upstream_channel_id}:${plan.upstream_key_id}`
      if (options.has(value)) continue
      options.set(value, {
        value,
        upstreamChannelID: plan.upstream_channel_id,
        upstreamChannelName:
          plan.upstream_channel_name || `上游 #${plan.upstream_channel_id}`,
        upstreamKeyID: plan.upstream_key_id,
        upstreamKeyName:
          plan.upstream_key_name || `Key #${plan.upstream_key_id}`,
        upstreamGroupKey: 'unknown',
        upstreamGroupName: '未知',
      })
    }
    return [...options.values()]
  }, [currentTargets, probeSources, plans, probeKeys])

  const sourceChannels = useMemo(() => {
    const channels = new Map<number, string>()
    for (const source of probeSources) {
      channels.set(source.channel_id, source.channel_name)
    }
    for (const source of sourceOptions) {
      channels.set(source.upstreamChannelID, source.upstreamChannelName)
    }
    return [...channels]
      .map(([id, name]) => ({ id, name }))
      .sort((left, right) => left.name.localeCompare(right.name, 'zh-CN'))
  }, [probeSources, sourceOptions])

  const upstreamGroupOptions = useMemo(() => {
    const groups = new Map<
      string,
      {
        key: string
        name: string
        description?: string
        ratio?: number
        keyCount: number
      }
    >()
    const channelGroups =
      probeSources.find(
        (source) => source.channel_id === planDraft?.upstream_channel_id
      )?.groups ?? []
    for (const group of channelGroups) {
      const key = upstreamAPIKeyGroupKey(group)
      groups.set(key, {
        key,
        name: group.name,
        description: group.description,
        ratio: group.ratio,
        keyCount: 0,
      })
    }
    for (const source of sourceOptions) {
      if (source.upstreamChannelID !== planDraft?.upstream_channel_id) continue
      const existing = groups.get(source.upstreamGroupKey)
      if (existing) {
        existing.keyCount++
        continue
      }
      groups.set(source.upstreamGroupKey, {
        key: source.upstreamGroupKey,
        name: source.upstreamGroupName,
        description: source.upstreamGroupDescription,
        ratio: source.upstreamGroupRatio,
        keyCount: 1,
      })
    }
    return [...groups.values()].sort((left, right) =>
      left.name.localeCompare(right.name, 'zh-CN')
    )
  }, [planDraft?.upstream_channel_id, probeSources, sourceOptions])

  const selectedGroupKeys = useMemo(
    () =>
      sourceOptions
        .filter(
          (source) =>
            source.upstreamChannelID === planDraft?.upstream_channel_id &&
            source.upstreamGroupKey === selectedProbeGroup
        )
        .sort((left, right) =>
          left.upstreamKeyName.localeCompare(right.upstreamKeyName, 'zh-CN')
        ),
    [planDraft?.upstream_channel_id, selectedProbeGroup, sourceOptions]
  )

  const selectedProbeSource = useMemo(
    () =>
      sourceOptions.find(
        (source) =>
          source.upstreamChannelID === planDraft?.upstream_channel_id &&
          source.upstreamKeyID === planDraft?.upstream_key_id
      ) ?? null,
    [planDraft?.upstream_channel_id, planDraft?.upstream_key_id, sourceOptions]
  )

  const groupedFilteredTargets = useMemo(() => {
    const groups = new Map<string, DownstreamTargetGroup>()
    for (const target of filteredTargets) {
      const group = downstreamTargetGroup(target)
      const existing = groups.get(group.key)
      if (existing) {
        existing.targets.push(target)
      } else {
        groups.set(group.key, { ...group, targets: [target] })
      }
    }
    return [...groups.values()].sort((left, right) => {
      if (left.key === '__ungrouped__') return 1
      if (right.key === '__ungrouped__') return -1
      return left.name.localeCompare(right.name, 'zh-CN')
    })
  }, [filteredTargets])

  const planSourceOptions = useMemo(() => {
    const options = new Map<number, ProbeSourceOption>()
    for (const plan of plans) {
      const source = sourceOptions.find(
        (item) =>
          item.upstreamChannelID === plan.upstream_channel_id &&
          item.upstreamKeyID === plan.upstream_key_id
      )
      if (source) options.set(plan.id, source)
    }
    return options
  }, [plans, sourceOptions])

  const groupedProbePlans = useMemo(() => {
    const groups = new Map<
      string,
      {
        key: string
        upstreamChannelName: string
        upstreamGroupName: string
        plans: HealthProbePlan[]
      }
    >()
    for (const plan of plans) {
      const source = planSourceOptions.get(plan.id)
      const upstreamChannelName =
        source?.upstreamChannelName ||
        plan.upstream_channel_name ||
        `上游 #${plan.upstream_channel_id}`
      const upstreamGroupName = source?.upstreamGroupName || '分组未知'
      const key = `${plan.upstream_channel_id}:${source?.upstreamGroupKey || 'unknown'}`
      const existing = groups.get(key)
      if (existing) {
        existing.plans.push(plan)
      } else {
        groups.set(key, {
          key,
          upstreamChannelName,
          upstreamGroupName,
          plans: [plan],
        })
      }
    }
    return [...groups.values()].sort((left, right) => {
      const channelOrder = left.upstreamChannelName.localeCompare(
        right.upstreamChannelName,
        'zh-CN'
      )
      return (
        channelOrder ||
        left.upstreamGroupName.localeCompare(right.upstreamGroupName, 'zh-CN')
      )
    })
  }, [planSourceOptions, plans])

  useEffect(() => {
    if (!planDraft?.upstream_channel_id || !planDraft.upstream_key_id) return
    const source = sourceOptions.find(
      (item) =>
        item.upstreamChannelID === planDraft.upstream_channel_id &&
        item.upstreamKeyID === planDraft.upstream_key_id
    )
    if (source && source.upstreamGroupKey !== selectedProbeGroup) {
      setSelectedProbeGroup(source.upstreamGroupKey)
    }
  }, [
    planDraft?.upstream_channel_id,
    planDraft?.upstream_key_id,
    selectedProbeGroup,
    sourceOptions,
  ])

  useEffect(() => {
    if (!dedicatedPlanDraft) return
    const target = currentTargets.find(
      (item) => item.id === dedicatedPlanDraft.targetID
    )
    if (
      !target ||
      !probeSources.some(
        (source) => source.channel_id === target.upstream_channel_id
      )
    ) {
      return
    }
    const group = targetUpstreamGroup(target, probeSources)
    if (group && group.key !== dedicatedPlanDraft.upstreamGroupKey) {
      setDedicatedPlanDraft((current) =>
        current
          ? {
              ...current,
              upstreamGroupKey: group.key,
              upstreamGroupName: group.name,
            }
          : current
      )
      setInitialDedicatedPlan((current) =>
        current
          ? JSON.stringify({
              ...JSON.parse(current),
              upstreamGroupKey: group.key,
              upstreamGroupName: group.name,
            })
          : current
      )
    }
  }, [dedicatedPlanDraft, currentTargets, probeSources])

  const dedicatedGroupReady =
    dedicatedPlanDraft != null &&
    probeSources.some(
      (source) =>
        source.channel_id === dedicatedPlanDraft.upstreamChannelID &&
        source.groups.some(
          (group) =>
            upstreamAPIKeyGroupKey(group) ===
            dedicatedPlanDraft.upstreamGroupKey
        )
    )

  const expandedTarget =
    draft.find((target) => target.id === expandedTargetID) ?? null
  const filteredSelection = channelSelection(filteredTargets, selectedTargetIDs)
  const thresholdsChanged = defaults
    ? thresholdSettingsSignature(defaults, draft) !== initialThresholds
    : false
  const dirty =
    defaults != null &&
    JSON.stringify({ defaults, targets: draft }) !== initialSettings
  const planDirty =
    planDraft != null && JSON.stringify(planDraft) !== initialPlan
  const busy =
    saving || previewing || savingPlan || deletingPlan || creatingDedicatedPlan || reviewingKeyID != null
  const dedicatedReviewOnly = dedicatedCreation != null && probeKeys.some(
    (key) => key.operation_id === dedicatedCreation.operation_id && ['creating', 'review'].includes(key.state)
  )
  let dedicatedActionLabel = '创建并选中'
  if (dedicatedCreation) dedicatedActionLabel = dedicatedReviewOnly ? t('Review creation') : t('Continue creation')

  async function closeSettings(nextOpen: boolean) {
    if (nextOpen) {
      onOpenChange(true)
      return
    }
    if (busy) return
    if (dirty || planDirty) {
      const discard = await confirm({
        title: t('Discard unsaved changes?'),
        description: t(
          'Channel and default settings have not been saved. Plans and keys already created remain in effect.'
        ),
        confirmLabel: t('Discard changes'),
        cancelLabel: t('Keep editing'),
        destructive: true,
      })
      if (!discard) return
    }
    onOpenChange(false)
  }

  async function closePlan() {
    if (savingPlan) return
    if (
      planDirty &&
      !(await confirm({
        title: t('Discard plan edits?'),
        description: t(
          'Unsaved plan edits will be lost. Any keys already created will remain.'
        ),
        confirmLabel: t('Discard changes'),
        cancelLabel: t('Keep editing'),
        destructive: true,
      }))
    ) {
      return
    }
    setPlanDraft(null)
    setEditingPlanID(null)
  }

  async function closeDedicatedPlan() {
    if (creatingDedicatedPlan) return
    if (
      dedicatedPlanDraft &&
      JSON.stringify(dedicatedPlanDraft) !== initialDedicatedPlan
    ) {
      const discard = await confirm({
        title: t('Discard plan edits?'),
        description: t(
          'Unsaved plan edits will be lost. Any keys already created will remain.'
        ),
        confirmLabel: t('Discard changes'),
        cancelLabel: t('Keep editing'),
        destructive: true,
      })
      if (!discard) return
    }
    setDedicatedPlanDraft(null)
  }

  async function loadProbeSources(channelID?: number, groupsOnly = false) {
    if (channelID === 0) {
      setProbeSourcesError(
        t('Select an upstream channel before loading sources.')
      )
      return
    }
    if (
      !(await confirm({
        title: t('Load upstream groups and keys?'),
        description: t(
          'This contacts upstream providers. Existing channel settings can be edited without loading sources.'
        ),
        confirmLabel: t('Load sources'),
        cancelLabel: t('Cancel'),
      }))
    ) {
      return
    }
    setProbeSourcesLoading(true)
    setProbeSourcesError('')
    setProbeSources((current) =>
      channelID == null
        ? []
        : current.filter((source) => source.channel_id !== channelID)
    )
    sourcesRequest.current?.abort()
    const controller = new AbortController()
    sourcesRequest.current = controller
    try {
      const query = new URLSearchParams()
      if (channelID != null) query.set('channel_id', String(channelID))
      if (groupsOnly) query.set('groups_only', 'true')
      const suffix = query.size > 0 ? `?${query}` : ''
      const sources = await apiFetch<HealthProbeSource[]>(
        `/health/probe-sources${suffix}`,
        {
          signal: controller.signal,
        }
      )
      if (sourcesRequest.current === controller && !controller.signal.aborted) {
        setProbeSources((current) =>
          channelID == null
            ? sources
            : [
                ...current.filter((source) => source.channel_id !== channelID),
                ...sources,
              ]
        )
      }
    } catch (error) {
      if (sourcesRequest.current === controller && !controller.signal.aborted) {
        let message = t('Unable to load upstream sources.')
        if (isApiError(error) && error.status >= 500) {
          message = t(
            'Upstream sources are temporarily unavailable (HTTP {{status}}). Please retry.',
            { status: error.status }
          )
        } else if (error instanceof Error) {
          message = error.message
        }
        setProbeSourcesError(message)
      }
    } finally {
      if (sourcesRequest.current === controller) setProbeSourcesLoading(false)
    }
  }

  function update(id: number, patch: Partial<HealthTarget>) {
    setDraft((items) =>
      items.map((item) => (item.id === id ? { ...item, ...patch } : item))
    )
  }

  function updateDefault(key: keyof HealthSettings['defaults'], value: number) {
    setDefaults((current) => (current ? { ...current, [key]: value } : current))
  }

  function updateDefaultThresholds(value: HealthThresholdPolicy) {
    setPreview(null)
    setDefaults((current) =>
      current ? { ...current, thresholds: value } : current
    )
  }

  function setOverride(id: number, enabled: boolean) {
    setDraft((items) =>
      items.map((target) => {
        if (target.id !== id) return target
        if (!enabled) {
          return {
            ...target,
            stale_after_seconds_override: null,
            availability_degraded_override: null,
            availability_open_override: null,
            ttft_degraded_ms_override: null,
            threshold_overrides: null,
            effective_thresholds: defaults
              ? cloneThresholds(defaults.thresholds)
              : target.effective_thresholds,
          }
        }
        return {
          ...target,
          threshold_overrides: defaults
            ? cloneThresholds(defaults.thresholds)
            : cloneThresholds(target.effective_thresholds),
          effective_thresholds: defaults
            ? cloneThresholds(defaults.thresholds)
            : cloneThresholds(target.effective_thresholds),
        }
      })
    )
  }

  function updateOverride(
    id: number,
    field: keyof HealthTargetOverrides,
    value: number
  ) {
    setDraft((items) =>
      items.map((target) => {
        if (target.id !== id) return target
        switch (field) {
          case 'backfill_delay_seconds':
            return {
              ...target,
              backfill_delay_seconds: value,
              backfill_delay_seconds_override: value,
            }
          case 'stale_after_seconds':
            return {
              ...target,
              stale_after_seconds: value,
              stale_after_seconds_override: value,
            }
          case 'availability_degraded':
            return {
              ...target,
              availability_degraded: value,
              availability_degraded_override: value,
            }
          case 'availability_open':
            return {
              ...target,
              availability_open: value,
              availability_open_override: value,
            }
          case 'ttft_degraded_ms':
            return {
              ...target,
              ttft_degraded_ms: value,
              ttft_degraded_ms_override: value,
            }
          case 'poll_interval_seconds':
            return {
              ...target,
              poll_interval_seconds: value,
              poll_interval_seconds_override: value,
            }
        }
      })
    )
  }

  function updateThresholdOverride(id: number, value: HealthThresholdPolicy) {
    setPreview(null)
    setDraft((items) =>
      items.map((target) =>
        target.id === id
          ? {
              ...target,
              threshold_overrides: value,
              effective_thresholds: value,
            }
          : target
      )
    )
  }

  function toggleFilteredSelection(checked: boolean) {
    setSelectedTargetIDs((current) => {
      const next = new Set(current)
      for (const target of filteredTargets) {
        if (checked) next.add(target.id)
        else next.delete(target.id)
      }
      return next
    })
  }

  function assignTargets(ids: Set<number>, value: string) {
    const probePlanID = value === 'none' ? null : Number(value)
    // A newly created option can trigger an empty native-select change while
    // the closed list is updating. Only "none" explicitly clears assignment.
    if (
      probePlanID !== null &&
      (!Number.isSafeInteger(probePlanID) || probePlanID <= 0)
    ) {
      return
    }
    setDraft((items) =>
      items.map((target) =>
        ids.has(target.id)
          ? {
              ...target,
              probe_plan_id: probePlanID,
              auto_backfill_enabled: false,
            }
          : target
      )
    )
  }

  function startCreateDedicatedPlan(target: HealthTarget) {
    if (!target.upstream_channel_id) {
      toast.error('该渠道尚未绑定上游渠道')
      return
    }
    const group = targetUpstreamGroup(target, probeSources)
    if (!group) {
      toast.error('无法从当前绑定中识别上游分组，请刷新上游 Key 后重试')
      return
    }
    const currentPlan = plans.find((plan) => plan.id === target.probe_plan_id)
    const matchingPlan = plans.find((plan) => {
      const source = planSourceOptions.get(plan.id)
      return (
        plan.upstream_channel_id === target.upstream_channel_id &&
        source?.upstreamGroupKey === group.key
      )
    })
    const sameChannelPlan = plans.find(
      (plan) => plan.upstream_channel_id === target.upstream_channel_id
    )
    const suggestedPlan = currentPlan || matchingPlan || sameChannelPlan
    const upstreamChannelName =
      probeSources.find(
        (source) => source.channel_id === target.upstream_channel_id
      )?.channel_name ||
      target.upstream_channel_name ||
      `上游 #${target.upstream_channel_id}`
    const next: DedicatedProbePlanDraft = {
      ...defaultGeneration,
      targetID: target.id,
      name: `健康探测 · ${upstreamChannelName} · ${group.name}${target.backfill_model.trim() || suggestedPlan?.model ? ` · ${target.backfill_model.trim() || suggestedPlan?.model}` : ''}`,
      upstreamChannelID: target.upstream_channel_id,
      upstreamChannelName,
      upstreamGroupKey: group.key,
      upstreamGroupName: group.name,
      model: target.backfill_model.trim() || suggestedPlan?.model || '',
      apiFormat:
        target.backfill_api_format ||
        suggestedPlan?.api_format ||
        'openai_chat',
    }
    setDedicatedPlanDraft(next)
    setDedicatedBudget('')
    setDedicatedCreation(null)
    setInitialDedicatedPlan(JSON.stringify(next))
  }

  async function createDedicatedPlan() {
    if (!dedicatedPlanDraft || !dedicatedGroupReady || creatingDedicatedPlan) {
      return
    }
    const budget = Number(dedicatedBudget)
    if (!dedicatedCreation && (!Number.isFinite(budget) || budget <= 0)) {
      toast.error(t('Enter a positive finite provider budget.'))
      return
    }
    const operation = dedicatedCreation ?? {
      operation_id: crypto.randomUUID(),
      channel_id: dedicatedPlanDraft.upstreamChannelID,
      group_key: dedicatedPlanDraft.upstreamGroupKey,
      budget,
      name: dedicatedPlanDraft.name.trim(),
      model: dedicatedPlanDraft.model.trim(),
      api_format: dedicatedPlanDraft.apiFormat,
      max_output_tokens: dedicatedPlanDraft.max_output_tokens,
      reasoning_effort: dedicatedPlanDraft.reasoning_effort,
    }
    setDedicatedCreation(operation)
    setCreatingDedicatedPlan(true)
    try {
      const result = await apiFetch<HealthDedicatedProbePlanResult>(
        '/health/probe-plans/dedicated',
        {
          method: 'POST',
          body: JSON.stringify(operation),
        }
      )
      setProbeSources((items) =>
        items.map((source) =>
          source.channel_id === dedicatedPlanDraft.upstreamChannelID
            ? { ...source, keys: [...source.keys, result.key] }
            : source
        )
      )
      setPlans((items) =>
        [...items, result.plan].sort((left, right) =>
          left.name.localeCompare(right.name, 'zh-CN')
        )
      )
      assignTargets(
        new Set([dedicatedPlanDraft.targetID]),
        String(result.plan.id)
      )
      setMonitorFilter((value) => (value === 'unassigned' ? 'all' : value))
      setDedicatedPlanDraft(null)
      setDedicatedCreation(null)
      await refreshProbeKeys()
      toast.success(
        `已创建专用探测 Key“${result.key.name}”并选中计划；点击“保存配置”保存渠道分配`
      )
    } catch (error) {
      toast.error(
        error instanceof Error ? error.message : '创建专用探测 Key 失败'
      )
      await refreshProbeKeys()
    } finally {
      setCreatingDedicatedPlan(false)
    }
  }

  async function refreshProbeKeys() {
    try {
      const current = await apiFetch<HealthSettings>('/health/settings')
      setProbeKeys(current.probe_keys ?? [])
      setPlans(current.probe_plans ?? [])
    } catch {
      toast.error(t('Unable to refresh probe key records. Reload settings before creating another key.'))
    }
  }

  function selectManagedProbeKey(key: HealthProbeKey) {
    startCreatePlan()
    const channel = sourceOptions.find((source) => source.upstreamChannelID === key.upstream_channel_id)
    const next: HealthProbePlanDraft = {
      ...defaultGeneration,
      name: `健康探测 · ${channel?.upstreamChannelName || `上游 #${key.upstream_channel_id}`} · ${key.group_name}`,
      enabled: true,
      probe_only: true,
      upstream_channel_id: key.upstream_channel_id,
      upstream_key_id: key.upstream_key_id,
      model: '',
      api_format: 'openai_chat',
    }
    setPlanDraft(next)
    setInitialPlan(JSON.stringify(next))
    setSelectedProbeGroup(key.group_key)
  }

  async function reviewProbeKey(key: HealthProbeKey) {
    if (!key.operation_id || reviewingKeyID != null) return
    const prepared = key.state === 'prepared'
    const accepted = await confirm({
      title: prepared ? t('Continue probe key creation?') : t('Review probe key creation?'),
      description: prepared
        ? t('This creates the reserved provider key with its original finite budget. The operation will not be duplicated.')
        : t('This checks the original creation result at the provider. It does not create or delete a key.'),
      confirmLabel: prepared ? t('Continue creation') : t('Review creation'),
      cancelLabel: t('Cancel'),
    })
    if (!accepted) return
    setReviewingKeyID(key.id)
    try {
      await apiFetch<ChannelAPIKey>('/health/probe-keys', {
        method: 'POST',
        body: JSON.stringify({
          operation_id: key.operation_id,
          channel_id: key.upstream_channel_id,
          group_key: key.group_key,
          budget: key.budget,
        }),
      })
      toast.success(prepared ? t('Probe key creation completed.') : t('Probe key creation reviewed.'))
    } catch (error) {
      toast.error(error instanceof Error ? error.message : t('Unable to review probe key creation.'))
    } finally {
      await refreshProbeKeys()
      setReviewingKeyID(null)
    }
  }

  function settingsPayload() {
    if (!defaults) return null
    return {
      defaults,
      channels: draft
        .filter((target) => !target.retired_at)
        .map((target) => ({
          id: target.id,
          enabled: target.enabled,
          probe_plan_id: target.probe_plan_id ?? null,
          auto_backfill_enabled: false,
          backfill_model: '',
          backfill_api_format: '',
          backfill_probe_group: '',
          strategy_healthy_states: target.strategy_healthy_states,
          threshold_overrides: target.threshold_overrides ?? null,
          overrides: {
            backfill_delay_seconds:
              target.backfill_delay_seconds_override ?? null,
            stale_after_seconds: null,
            availability_degraded: null,
            availability_open: null,
            ttft_degraded_ms: null,
            poll_interval_seconds:
              target.poll_interval_seconds_override ?? null,
          },
        })),
    }
  }

  async function runPreview(showToast = true) {
    const payload = settingsPayload()
    if (!payload) return null
    setPreviewing(true)
    try {
      const result = await apiFetch<HealthThresholdPreview>(
        '/health/settings/preview',
        {
          method: 'POST',
          body: JSON.stringify(payload),
        }
      )
      setPreview(result)
      if (showToast) {
        const affected = result.changed + result.pending
        toast.success(
          affected > 0
            ? `预演完成，${affected} 个渠道会立即或延迟变化`
            : '预演完成，渠道状态不变'
        )
      }
      return result
    } catch (error) {
      toast.error(
        error instanceof Error
          ? error.message
          : t('Unable to preview health thresholds.')
      )
      return null
    } finally {
      setPreviewing(false)
    }
  }

  async function save() {
    if (
      !defaults ||
      busy ||
      expandedTarget ||
      planDraft ||
      dedicatedPlanDraft ||
      !dirty
    ) {
      return
    }
    if (!formRef.current?.reportValidity()) return
    // Inactive tabs are unmounted by Radix. Reject incomplete numbers there too.
    let incomplete = false
    JSON.stringify({ defaults, targets: draft }, (_key, value) => {
      if (typeof value === 'number' && !Number.isFinite(value)) {
        incomplete = true
      }
      return value
    })
    if (incomplete) {
      toast.error(t('Complete all numeric fields before saving.'))
      return
    }
    setSaving(true)
    try {
      if (thresholdsChanged) {
        const result = await runPreview(false)
        if (!result) return
        if (result.changed > 0 || result.pending > 0) {
          const accepted = await confirm({
            title: '确认应用健康阈值',
            description: `新阈值预计立即改变 ${result.changed} 个渠道，另有 ${result.pending} 个进入待切换；结果中故障 ${result.open} 个、降级 ${result.degraded} 个、未知 ${result.unknown} 个。`,
            confirmLabel: '应用配置',
          })
          if (!accepted) return
        }
      }
      const payload = settingsPayload()
      if (!payload) return
      await apiFetch('/health/settings', {
        method: 'PUT',
        body: JSON.stringify(payload),
      })
      toast.success('健康监控配置已保存')
      onOpenChange(false)
      onSaved()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '保存失败')
    } finally {
      setSaving(false)
    }
  }

  function startCreatePlan() {
    setKeyBudget('')
    setKeyCreation(null)
    setEditingPlanID('new')
    const draft: HealthProbePlanDraft = {
      ...defaultGeneration,

      name: '',
      enabled: true,
      probe_only: true,
      upstream_channel_id: 0,
      upstream_key_id: 0,
      model: '',
      api_format: 'openai_chat',
    }
    setSelectedProbeGroup('')
    setPlanDraft(draft)
    setInitialPlan(JSON.stringify(draft))
    setCreatedKeyNames([])
  }

  function startEditPlan(plan: HealthProbePlan) {
    setKeyBudget('')
    setKeyCreation(null)
    const source = sourceOptions.find(
      (item) =>
        item.upstreamChannelID === plan.upstream_channel_id &&
        item.upstreamKeyID === plan.upstream_key_id
    )
    setEditingPlanID(plan.id)
    const draft: HealthProbePlanDraft = {
      max_output_tokens: plan.max_output_tokens ?? defaultGeneration.max_output_tokens,
      reasoning_effort: plan.reasoning_effort || defaultGeneration.reasoning_effort,

      name: plan.name,
      enabled: plan.enabled,
      probe_only: plan.probe_only,
      upstream_channel_id: plan.upstream_channel_id,
      upstream_key_id: plan.upstream_key_id,
      model: plan.model,
      api_format: plan.api_format,
    }
    setSelectedProbeGroup(source?.upstreamGroupKey ?? '')
    setPlanDraft(draft)
    setInitialPlan(JSON.stringify(draft))
    setCreatedKeyNames([])
  }

  async function generateProbeKey() {
    if (!planDraft?.upstream_channel_id) {
      toast.error('请先选择上游渠道')
      return
    }
    if (!selectedProbeGroup) {
      toast.error('请先选择上游分组')
      return
    }
    const budget = Number(keyBudget)
    if (!keyCreation && (!Number.isFinite(budget) || budget <= 0)) {
      toast.error(t('Enter a positive finite provider budget.'))
      return
    }
    let title = t('Create an upstream key now?')
    let description = t('The key is created immediately at the provider. Closing or cancelling this editor will not delete it.')
    let confirmLabel = t('Create key now')
    if (keyCreation) {
      const record = probeKeys.find((key) => key.operation_id === keyCreation.operation_id)
      title = t('Continue probe key creation?')
      description = t('Resuming the original operation checks its result and creates the key only if creation has not started.')
      confirmLabel = t('Continue creation')
      if (record && ['creating', 'review'].includes(record.state)) {
        title = t('Review probe key creation?')
        description = t('This checks the original creation result at the provider. It does not create or delete a key.')
        confirmLabel = t('Review creation')
      }
    }
    if (
      !(await confirm({
        title,
        description,
        confirmLabel,
        cancelLabel: t('Cancel'),
      }))
    ) {
      return
    }
    const operation = keyCreation ?? {
      operation_id: crypto.randomUUID(),
      channel_id: planDraft.upstream_channel_id,
      group_key: selectedProbeGroup,
      budget,
    }
    setKeyCreation(operation)
    setSavingPlan(true)
    try {
      const key = await apiFetch<ChannelAPIKey>('/health/probe-keys', {
        method: 'POST',
        body: JSON.stringify(operation),
      })
      setProbeSources((items) =>
        items.map((source) =>
          source.channel_id === planDraft.upstream_channel_id
            ? { ...source, keys: [...source.keys, key] }
            : source
        )
      )
      setPlanDraft((current) =>
        current
          ? {
              ...current,
              upstream_key_id: key.id,
              probe_only: true,
            }
          : current
      )
      setSelectedProbeGroup(upstreamKeyGroupKey(key))
      setCreatedKeyNames((names) => [...names, key.name || `Key #${key.id}`])
      setKeyCreation(null)
      setKeyBudget('')
      await refreshProbeKeys()
      toast.success(
        `已在“${upstreamKeyGroupName(key)}”生成专用探测 Key：${key.name}`
      )
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '生成探测 Key 失败')
      await refreshProbeKeys()
    } finally {
      setSavingPlan(false)
    }
  }

  async function savePlan() {
    if (!planDraft || savingPlan) return
    setSavingPlan(true)
    try {
      const created = editingPlanID === 'new'
      const result = await apiFetch<HealthProbePlan>(
        created
          ? '/health/probe-plans'
          : `/health/probe-plans/${editingPlanID}`,
        {
          method: created ? 'POST' : 'PUT',
          body: JSON.stringify(planDraft),
        }
      )
      setPlans((items) => {
        const next = created
          ? [...items, result]
          : items.map((item) => (item.id === result.id ? result : item))
        return next.sort((left, right) =>
          left.name.localeCompare(right.name, 'zh-CN')
        )
      })
      if (created && selectedTargetIDs.size > 0) {
        assignTargets(selectedTargetIDs, String(result.id))
      }
      setEditingPlanID(null)
      setPlanDraft(null)
      await refreshProbeKeys()
      let message = t('Plan saved immediately.')
      if (created && selectedTargetIDs.size > 0) {
        message = t(
          'Plan saved immediately. Assignments for {{count}} channels still need Save settings.',
          { count: selectedTargetIDs.size }
        )
      }
      toast.success(message)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '保存探测计划失败')
    } finally {
      setSavingPlan(false)
    }
  }

  async function deletePlan(plan: HealthProbePlan) {
    if (deletingPlan) return
    const memberCount = draft.filter(
      (target) => target.probe_plan_id === plan.id
    ).length
    const accepted = await confirm({
      title: t('Delete plan immediately?'),
      description:
        memberCount > 0
          ? t(
              'Delete {{name}} immediately? {{count}} channels in this draft use it. Closing settings will not undo deletion.',
              { name: plan.name, count: memberCount }
            )
          : t(
              'Delete {{name}} immediately? Closing settings will not undo deletion.',
              {
                name: plan.name,
              }
            ),
      confirmLabel: t('Delete now'),
      destructive: true,
    })
    if (!accepted) return
    setDeletingPlan(true)
    try {
      await apiFetch(`/health/probe-plans/${plan.id}`, { method: 'DELETE' })
      setPlans((items) => items.filter((item) => item.id !== plan.id))
      setDraft((items) =>
        items.map((target) =>
          target.probe_plan_id === plan.id
            ? { ...target, probe_plan_id: null, auto_backfill_enabled: false }
            : target
        )
      )
      if (editingPlanID === plan.id) {
        setEditingPlanID(null)
        setPlanDraft(null)
      }
      toast.success('探测计划已删除')
      await refreshProbeKeys()
    } catch (error) {
      toast.error(error instanceof Error ? error.message : '删除探测计划失败')
    } finally {
      setDeletingPlan(false)
    }
  }

  return (
    <Sheet
      open={open}
      onOpenChange={(nextOpen) => void closeSettings(nextOpen)}
    >
      <SheetContent className='flex w-full flex-col gap-0 overflow-hidden sm:max-w-6xl'>
        <SheetHeader className='border-border shrink-0 border-b pr-12'>
          <SheetTitle>健康监控配置</SheetTitle>
          <SheetDescription>
            渠道决定是否监控以及使用哪个探测计划；未分配计划的渠道不会产生主动探测请求。
          </SheetDescription>
        </SheetHeader>
        <form
          ref={formRef}
          onSubmit={(event) => {
            event.preventDefault()
            void save()
          }}
          className='min-h-0 flex-1 overflow-y-auto px-4 py-4'
          id='health-settings-form'
        >
          {loading && !settings ? (
            <div
              className='text-muted-foreground flex min-h-64 flex-col items-center justify-center gap-3 text-sm'
              aria-live='polite'
            >
              <Loader2 className='text-primary size-5 animate-spin' />
              <span>正在同步渠道配置</span>
            </div>
          ) : null}
          {!loading && !settings ? (
            <Empty>
              <EmptyHeader>
                <EmptyTitle>{t('Unable to load health settings.')}</EmptyTitle>
                <EmptyDescription>
                  {t('Retry loading before making changes.')}
                </EmptyDescription>
              </EmptyHeader>
              <Button type='button' onClick={onReload}>
                {t('Retry')}
              </Button>
            </Empty>
          ) : null}
          {settings ? (
            <fieldset
              disabled={saving || previewing || deletingPlan}
              className='min-w-0'
            >
              <Tabs value={activeTab} onValueChange={setActiveTab}>
                <TabsList className='bg-muted sticky top-0 z-10 grid h-auto w-full grid-cols-3'>
                  <TabsTrigger value='channels'>渠道</TabsTrigger>
                  <TabsTrigger value='plans'>探测计划</TabsTrigger>
                  <TabsTrigger value='advanced'>高级策略</TabsTrigger>
                </TabsList>

                <TabsContent value='channels' className='mt-5 space-y-4'>
                  <div className='flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between'>
                    <div>
                      <h3 className='text-sm font-medium'>渠道监控</h3>
                      <p className='text-muted-foreground mt-1 text-xs'>
                        {
                          currentTargets.filter((target) => target.enabled)
                            .length
                        }{' '}
                        个监控中，
                        {
                          currentTargets.filter(
                            (target) => target.probe_plan_id
                          ).length
                        }{' '}
                        个已分配主动探测
                      </p>
                    </div>
                    <div className='flex flex-wrap gap-2'>
                      <Input
                        value={search}
                        aria-label={t('Search channels')}
                        onChange={(event) => {
                          setSearch(event.target.value)
                          setSelectedTargetIDs(new Set())
                        }}
                        placeholder={t(
                          'Search by channel ID, name, group or plan'
                        )}
                        className='h-9 sm:w-64'
                      />
                      <Select
                        value={monitorFilter}
                        onValueChange={(value) => {
                          setMonitorFilter(value)
                          setSelectedTargetIDs(new Set())
                        }}
                      >
                        <SelectTrigger
                          className='h-9 w-full sm:w-40'
                          aria-label={t('Monitoring filter')}
                        >
                          <SelectValue />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectGroup>
                            <SelectItem value='all'>
                              {t('All channels')}
                            </SelectItem>
                            <SelectItem value='enabled'>
                              {t('Monitoring enabled')}
                            </SelectItem>
                            <SelectItem value='disabled'>
                              {t('Monitoring disabled')}
                            </SelectItem>
                            <SelectItem value='unassigned'>
                              {t('No probe plan')}
                            </SelectItem>
                          </SelectGroup>
                        </SelectContent>
                      </Select>
                      <Select
                        value=''
                        disabled={selectedTargetIDs.size === 0}
                        onValueChange={(value) =>
                          assignTargets(selectedTargetIDs, value)
                        }
                      >
                        <SelectTrigger className='h-9 sm:w-56'>
                          <SelectValue
                            placeholder={
                              selectedTargetIDs.size > 0
                                ? `为 ${selectedTargetIDs.size} 个渠道分配`
                                : '先选择渠道'
                            }
                          />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectItem value='none'>不主动探测</SelectItem>
                          {groupedProbePlans.map((group, index) => (
                            <SelectGroup key={group.key}>
                              {index > 0 ? <SelectSeparator /> : null}
                              <SelectLabel>
                                上游渠道：{group.upstreamChannelName} ·
                                上游分组：
                                {group.upstreamGroupName}
                              </SelectLabel>
                              {group.plans.map((plan) => (
                                <SelectItem
                                  key={plan.id}
                                  value={String(plan.id)}
                                  disabled={!plan.enabled}
                                >
                                  {plan.name}
                                  {plan.enabled ? '' : '（已停用）'}
                                </SelectItem>
                              ))}
                            </SelectGroup>
                          ))}
                        </SelectContent>
                      </Select>
                    </div>
                  </div>

                  <div className='border-border bg-muted/30 flex flex-wrap items-center gap-2 rounded-md border p-3'>
                    <Label className='flex items-center gap-2 text-xs'>
                      <Checkbox
                        checked={filteredSelection}
                        onCheckedChange={(checked) =>
                          toggleFilteredSelection(checked === true)
                        }
                        aria-label='选择当前渠道'
                      />
                      {t('Select filtered channels')}
                    </Label>
                    <span className='text-muted-foreground text-xs'>
                      {t('{{count}} selected', {
                        count: selectedTargetIDs.size,
                      })}
                    </span>
                    <Button
                      type='button'
                      variant='outline'
                      size='sm'
                      disabled={!selectedTargetIDs.size}
                      onClick={() =>
                        setDraft((items) =>
                          items.map((item) =>
                            selectedTargetIDs.has(item.id)
                              ? { ...item, enabled: true }
                              : item
                          )
                        )
                      }
                    >
                      {t('Enable monitoring')}
                    </Button>
                    <Button
                      type='button'
                      variant='outline'
                      size='sm'
                      disabled={!selectedTargetIDs.size}
                      onClick={() =>
                        setDraft((items) =>
                          items.map((item) =>
                            selectedTargetIDs.has(item.id)
                              ? { ...item, enabled: false }
                              : item
                          )
                        )
                      }
                    >
                      {t('Disable monitoring')}
                    </Button>
                    <Button
                      type='button'
                      variant='ghost'
                      size='sm'
                      disabled={!selectedTargetIDs.size}
                      onClick={() => setSelectedTargetIDs(new Set())}
                    >
                      {t('Clear selection')}
                    </Button>
                  </div>
                  <div className='space-y-4'>
                    {groupedFilteredTargets.length === 0 ? (
                      <Empty>
                        <EmptyHeader>
                          <EmptyTitle>{t('No matching channels')}</EmptyTitle>
                          <EmptyDescription>
                            {t('Change the search or monitoring filter.')}
                          </EmptyDescription>
                        </EmptyHeader>
                      </Empty>
                    ) : null}
                    {groupedFilteredTargets.map((group) => (
                      <section
                        key={group.key}
                        className='border-border overflow-hidden rounded-md border'
                        aria-label={group.name}
                      >
                        <div className='bg-muted/50 flex items-center gap-2 px-3 py-2'>
                          <Checkbox
                            aria-label={t('Select group {{name}}', {
                              name: group.name,
                            })}
                            checked={channelSelection(
                              group.targets,
                              selectedTargetIDs
                            )}
                            onCheckedChange={(checked) =>
                              setSelectedTargetIDs((current) => {
                                const next = new Set(current)
                                for (const target of group.targets) {
                                  if (checked === true) next.add(target.id)
                                  else next.delete(target.id)
                                }
                                return next
                              })
                            }
                          />
                          <Layers3 className='text-primary size-4' />
                          <span className='text-sm font-medium'>
                            {group.name}
                          </span>
                          <span className='text-muted-foreground text-xs'>
                            {t('{{count}} channels', {
                              count: group.targets.length,
                            })}
                          </span>
                        </div>
                        <div className='divide-border divide-y'>
                          {group.targets.map((target) => {
                            const plan = plans.find(
                              (item) => item.id === target.probe_plan_id
                            )
                            let planLabel = '不主动探测'
                            if (plan) {
                              planLabel = `${plan.name}${plan.enabled ? '' : '（已停用）'}`
                            } else if (target.probe_plan_id) {
                              planLabel = `#${target.probe_plan_id}`
                            }
                            const assignmentChanged =
                              (settings.targets.find(
                                (item) => item.id === target.id
                              )?.probe_plan_id ?? null) !==
                              (target.probe_plan_id ?? null)
                            return (
                              <div
                                key={target.id}
                                role='group'
                                aria-label={target.name}
                                className='grid min-w-0 grid-cols-[auto_minmax(0,1fr)] gap-3 p-3 lg:grid-cols-[auto_minmax(0,1fr)_minmax(0,1fr)_minmax(0,1.2fr)_auto] lg:items-center'
                              >
                                <Checkbox
                                  className='mt-1'
                                  checked={selectedTargetIDs.has(target.id)}
                                  aria-label={`选择 ${target.name}`}
                                  onCheckedChange={(checked) =>
                                    setSelectedTargetIDs((current) => {
                                      const next = new Set(current)
                                      if (checked === true) next.add(target.id)
                                      else next.delete(target.id)
                                      return next
                                    })
                                  }
                                />
                                <div className='min-w-0'>
                                  <p className='text-sm font-medium break-words'>
                                    {target.name}
                                  </p>
                                  <p className='text-muted-foreground mt-1 text-xs'>
                                    #{target.downstream_channel_id}
                                  </p>
                                </div>
                                <div className='col-start-2 min-w-0 text-xs lg:col-start-auto'>
                                  <p className='break-words'>
                                    {target.upstream_channel_name || '未绑定'} ·{' '}
                                    {target.upstream_group || '未知'}
                                  </p>
                                  <p className='text-muted-foreground mt-1 break-words'>
                                    {target.upstream_key_name || '无 Key'}
                                  </p>
                                </div>
                                <div className='col-start-2 min-w-0 space-y-1 lg:col-start-auto'>
                                  <Label className='text-muted-foreground text-xs'>
                                    {t('Active probe plan')}
                                  </Label>
                                  <Select
                                    value={
                                      target.probe_plan_id
                                        ? String(target.probe_plan_id)
                                        : 'none'
                                    }
                                    onValueChange={(value) => {
                                      if (
                                        value === createDedicatedProbePlanValue
                                      ) {
                                        startCreateDedicatedPlan(target)
                                      } else {
                                        assignTargets(
                                          new Set([target.id]),
                                          value
                                        )
                                      }
                                    }}
                                  >
                                    <SelectTrigger
                                      className='h-9 w-full'
                                      aria-label={t('Probe plan for {{name}}', {
                                        name: target.name,
                                      })}
                                    >
                                      <SelectValue>{planLabel}</SelectValue>
                                    </SelectTrigger>
                                    <SelectContent>
                                      <SelectGroup>
                                        <SelectItem value='none'>
                                          不主动探测
                                        </SelectItem>
                                      </SelectGroup>
                                      {groupedProbePlans.map((item) => (
                                        <SelectGroup key={item.key}>
                                          <SelectLabel>
                                            {item.upstreamChannelName} ·{' '}
                                            {item.upstreamGroupName}
                                          </SelectLabel>
                                          {item.plans.map((candidate) => (
                                            <SelectItem
                                              key={candidate.id}
                                              value={String(candidate.id)}
                                              disabled={!candidate.enabled}
                                            >
                                              {candidate.name}
                                              {candidate.enabled
                                                ? ''
                                                : '（已停用）'}
                                            </SelectItem>
                                          ))}
                                        </SelectGroup>
                                      ))}
                                      <SelectSeparator />
                                      <SelectGroup>
                                        <SelectItem
                                          value={createDedicatedProbePlanValue}
                                        >
                                          <KeyRound className='size-4' />
                                          创建当前分组专用 Key
                                        </SelectItem>
                                      </SelectGroup>
                                    </SelectContent>
                                  </Select>
                                  {plan || assignmentChanged ? (
                                    <div
                                      aria-live='polite'
                                      className='space-y-1'
                                    >
                                      <Badge
                                        variant='outline'
                                        className={
                                          assignmentChanged
                                            ? 'text-warning'
                                            : 'text-success'
                                        }
                                      >
                                        {assignmentChanged
                                          ? t('Probe assignment pending save')
                                          : t('Probe assignment saved')}
                                      </Badge>
                                      {plan ? (
                                        <p className='text-muted-foreground text-xs break-words'>
                                          {t('Probe key: {{name}}', {
                                            name:
                                              plan.upstream_key_name ||
                                              `#${plan.upstream_key_id}`,
                                          })}
                                        </p>
                                      ) : null}
                                    </div>
                                  ) : null}
                                  {plan ? (
                                    <p className='text-muted-foreground text-xs break-words'>
                                      {plan.model} ·{' '}
                                      {t('Shared by {{count}} channels', {
                                        count: draft.filter(
                                          (item) =>
                                            item.probe_plan_id === plan.id
                                        ).length,
                                      })}
                                    </p>
                                  ) : null}
                                </div>
                                <div className='col-start-2 flex flex-wrap items-center gap-3 lg:col-start-auto'>
                                  <Label className='flex items-center gap-2 text-xs'>
                                    <Switch
                                      checked={target.enabled}
                                      onCheckedChange={(enabled) =>
                                        update(target.id, { enabled })
                                      }
                                      aria-label={`${target.name} 监控开关`}
                                    />
                                    {target.enabled ? '开启' : '关闭'}
                                  </Label>
                                  <Button
                                    type='button'
                                    variant='outline'
                                    size='sm'
                                    onClick={(event) => {
                                      policyTrigger.current =
                                        event.currentTarget
                                      setExpandedTargetID(target.id)
                                    }}
                                    aria-label={t('Edit policy for {{name}}', {
                                      name: target.name,
                                    })}
                                  >
                                    {t('Channel policy')}
                                    {targetHasOverride(target) ||
                                    target.strategy_healthy_states.length >
                                      0 ? (
                                      <Pencil className='size-3' />
                                    ) : null}
                                  </Button>
                                </div>
                              </div>
                            )
                          })}
                        </div>
                      </section>
                    ))}
                  </div>
                </TabsContent>

                <TabsContent value='plans' className='mt-5 space-y-4'>
                  <div className='flex items-center justify-between gap-3'>
                    <div>
                      <h3 className='text-sm font-medium'>探测计划</h3>
                      <p className='text-muted-foreground mt-1 text-xs'>
                        一个计划只发起一次实际请求，并把结果写给本轮到期的所有成员渠道。
                      </p>
                    </div>
                    <Button
                      type='button'
                      size='sm'
                      onClick={(event) => {
                        planTrigger.current = event.currentTarget
                        startCreatePlan()
                      }}
                    >
                      <Plus className='size-4' />
                      新建计划
                    </Button>
                  </div>

                  <ProbeSourcesControl
                    sources={probeSources}
                    error={probeSourcesError}
                    loading={probeSourcesLoading}
                    onLoad={() => void loadProbeSources()}
                  />
                  <p className='text-muted-foreground text-xs'>
                    {t(
                      'Plans are saved immediately. Channel assignments require Save settings.'
                    )}
                  </p>
                  {probeKeys.length > 0 ? (
                    <section className='space-y-3' aria-label={t('Probe key records')}>
                      <h3 className='text-sm font-medium'>{t('Probe key records')}</h3>
                      <p className='text-muted-foreground text-xs'>
                        {t('Deleting a plan or closing an editor keeps its provider key and history. Provider keys are never deleted automatically.')}
                      </p>
                      <div className='divide-border divide-y rounded-md border'>
                        {probeKeys.map((key) => {
                          const stateLabels: Record<string, string> = {
                            prepared: t('Key not created'),
                            creating: t('Key creation pending'),
                            review: t('Key creation needs review'),
                            unused: t('Key unused'),
                            in_use: t('Key in use'),
                            conflict: t('Key references conflict'),
                            invalid: t('Key unavailable'),
                            deleted: t('Key deleted'),
                          }
                          return (
                            <div key={key.id} className='flex min-w-0 flex-col gap-2 p-3 sm:flex-row sm:items-center'>
                              <div className='min-w-0 flex-1'>
                                <p className='text-sm break-words'>{key.name}</p>
                                <p className='text-muted-foreground mt-1 text-xs break-words'>{key.group_name}</p>
                                {key.state === 'invalid' ? <p className='text-muted-foreground mt-1 text-xs'>{t('Verify the key again before saving the plan.')}</p> : null}
                              </div>
                              <Badge variant='outline'>{stateLabels[key.state] ?? t('Key creation needs review')}</Badge>
                              {key.state === 'unused' && key.upstream_key_id > 0 ? (
                                <Button type='button' variant='outline' size='sm' onClick={() => selectManagedProbeKey(key)} aria-label={t('Use key {{name}}', { name: key.name })}>
                                  {t('Use existing probe key')}
                                </Button>
                              ) : null}
                              {['prepared', 'creating', 'review'].includes(key.state) && key.operation_id ? (
                                <Button type='button' variant='outline' size='sm' disabled={reviewingKeyID != null} onClick={() => void reviewProbeKey(key)} aria-label={key.state === 'prepared' ? t('Continue key {{name}}', { name: key.name }) : t('Review key {{name}}', { name: key.name })}>
                                  {reviewingKeyID === key.id ? <Loader2 className='size-4 animate-spin' /> : <RefreshCw className='size-4' />}
                                  {key.state === 'prepared' ? t('Continue creation') : t('Review creation')}
                                </Button>
                              ) : null}
                            </div>
                          )
                        })}
                      </div>
                    </section>
                  ) : null}
                  <div className='space-y-4'>
                    {groupedProbePlans.length === 0 ? (
                      <Empty>
                        <EmptyHeader>
                          <EmptyTitle>{t('No probe plans yet')}</EmptyTitle>
                          <EmptyDescription>
                            {t(
                              'Channels without a plan use real request history only.'
                            )}
                          </EmptyDescription>
                        </EmptyHeader>
                      </Empty>
                    ) : null}
                    {groupedProbePlans.map((group) => (
                      <section
                        key={group.key}
                        className='border-border overflow-hidden rounded-md border'
                      >
                        <div className='bg-muted/50 px-3 py-2 text-sm font-medium'>
                          {group.upstreamChannelName} ·{' '}
                          {group.upstreamGroupName}
                        </div>
                        <div className='divide-border divide-y'>
                          {group.plans.map((plan) => {
                            const source = planSourceOptions.get(plan.id)
                            const members = draft.filter(
                              (target) => target.probe_plan_id === plan.id
                            )
                            return (
                              <div
                                key={plan.id}
                                className='flex min-w-0 flex-col gap-3 p-3 sm:flex-row sm:items-center'
                              >
                                <div className='min-w-0 flex-1'>
                                  <p className='text-sm font-medium break-words'>
                                    {plan.name}
                                  </p>
                                  <p className='text-muted-foreground mt-1 text-xs break-words'>
                                    {plan.model} · {plan.api_format}
                                  </p>
                                  <p className='text-muted-foreground mt-1 text-xs break-words'>
                                    {source?.upstreamKeyName ||
                                      plan.upstream_key_name ||
                                      `Key #${plan.upstream_key_id}`}{' '}
                                    ·{' '}
                                    {t('{{count}} draft channel assignments', {
                                      count: members.length,
                                    })}
                                  </p>
                                </div>
                                <div className='flex flex-wrap items-center gap-2'>
                                  <Badge variant='outline'>
                                    {plan.enabled ? '启用' : '停用'}
                                  </Badge>
                                  <Button
                                    type='button'
                                    variant='outline'
                                    size='sm'
                                    onClick={(event) => {
                                      planTrigger.current = event.currentTarget
                                      startEditPlan(plan)
                                    }}
                                    aria-label={`编辑 ${plan.name}`}
                                  >
                                    <Pencil className='size-4' />
                                    {t('Edit')}
                                  </Button>
                                  <Button
                                    type='button'
                                    variant='outline'
                                    size='sm'
                                    className='text-danger'
                                    onClick={() => void deletePlan(plan)}
                                    aria-label={`删除 ${plan.name}`}
                                  >
                                    <Trash2 className='size-4' />
                                    {t('Delete now')}
                                  </Button>
                                </div>
                              </div>
                            )
                          })}
                        </div>
                      </section>
                    ))}
                  </div>
                </TabsContent>

                <TabsContent value='advanced' className='mt-5 space-y-5'>
                  {defaults ? (
                    <>
                      <section className='space-y-3'>
                        <h3 className='text-sm font-medium'>采集节奏</h3>
                        <p className='text-muted-foreground text-xs'>
                          {t(
                            'Collection reads request history. Active probes send real requests only when a plan is assigned.'
                          )}
                        </p>
                        <div className='grid gap-3 sm:grid-cols-2'>
                          <NumberField
                            label='无请求多久后开始探测（秒）'
                            value={defaults.backfill_delay_seconds}
                            min='1'
                            onChange={(value) =>
                              updateDefault('backfill_delay_seconds', value)
                            }
                          />
                          <NumberField
                            label='健康数据采集间隔（秒）'
                            value={defaults.poll_interval_seconds}
                            min='10'
                            max='3600'
                            step='5'
                            onChange={(value) =>
                              updateDefault('poll_interval_seconds', value)
                            }
                          />
                        </div>
                      </section>
                      <Accordion type='multiple'>
                        <AccordionItem value='probe-intervals'>
                          <AccordionTrigger>
                            {t('Probe intervals by health state')}
                          </AccordionTrigger>
                          <AccordionContent>
                            <p className='text-muted-foreground mb-3 text-xs'>
                              {t(
                                'Intervals apply to assigned probe plans. Channels without plans do not send active probes.'
                              )}
                            </p>
                            <div className='grid gap-3 sm:grid-cols-2 lg:grid-cols-3'>
                              <NumberField
                                label='健康探测间隔（秒）'
                                value={
                                  defaults.backfill_interval_healthy_seconds
                                }
                                min='10'
                                max='3600'
                                step='5'
                                onChange={(value) =>
                                  updateDefault(
                                    'backfill_interval_healthy_seconds',
                                    value
                                  )
                                }
                              />
                              <NumberField
                                label='降级探测间隔（秒）'
                                value={
                                  defaults.backfill_interval_degraded_seconds
                                }
                                min='10'
                                max='3600'
                                step='5'
                                onChange={(value) =>
                                  updateDefault(
                                    'backfill_interval_degraded_seconds',
                                    value
                                  )
                                }
                              />
                              <NumberField
                                label='故障探测间隔（秒）'
                                value={defaults.backfill_interval_open_seconds}
                                min='10'
                                max='3600'
                                step='5'
                                onChange={(value) =>
                                  updateDefault(
                                    'backfill_interval_open_seconds',
                                    value
                                  )
                                }
                              />
                              <NumberField
                                label='恢复观察间隔（秒）'
                                value={
                                  defaults.backfill_interval_half_open_seconds
                                }
                                min='10'
                                max='3600'
                                step='5'
                                onChange={(value) =>
                                  updateDefault(
                                    'backfill_interval_half_open_seconds',
                                    value
                                  )
                                }
                              />
                              <NumberField
                                label='未知探测间隔（秒）'
                                value={
                                  defaults.backfill_interval_unknown_seconds
                                }
                                min='10'
                                max='3600'
                                step='5'
                                onChange={(value) =>
                                  updateDefault(
                                    'backfill_interval_unknown_seconds',
                                    value
                                  )
                                }
                              />
                            </div>
                          </AccordionContent>
                        </AccordionItem>
                        <AccordionItem value='execution'>
                          <AccordionTrigger>
                            {t('Execution limits')}
                          </AccordionTrigger>
                          <AccordionContent>
                            <div className='grid gap-3 sm:grid-cols-3'>
                              <NumberField
                                label='同时执行的探测计划（1–10）'
                                value={defaults.probe_concurrency}
                                min='1'
                                max='10'
                                onChange={(value) =>
                                  updateDefault('probe_concurrency', value)
                                }
                              />
                              <NumberField
                                label='单计划超时（秒，5–120）'
                                value={defaults.probe_timeout_seconds}
                                min='5'
                                max='120'
                                step='5'
                                onChange={(value) =>
                                  updateDefault('probe_timeout_seconds', value)
                                }
                              />
                              <NumberField
                                label='整轮采集超时（秒，60–900）'
                                value={defaults.collect_timeout_seconds}
                                min='60'
                                max='900'
                                step='30'
                                onChange={(value) =>
                                  updateDefault(
                                    'collect_timeout_seconds',
                                    value
                                  )
                                }
                              />
                            </div>
                          </AccordionContent>
                        </AccordionItem>
                        <AccordionItem value='thresholds'>
                          <AccordionTrigger>
                            {t('Health state thresholds')}
                            {thresholdsChanged ? (
                              <Badge variant='outline'>
                                {t('Preview required')}
                              </Badge>
                            ) : null}
                          </AccordionTrigger>
                          <AccordionContent>
                            <p className='text-muted-foreground mb-3 text-xs'>
                              {t(
                                'Availability is entered as a percentage. Saving threshold changes previews their impact before applying them.'
                              )}
                            </p>
                            <ThresholdEditor
                              value={defaults.thresholds}
                              onChange={updateDefaultThresholds}
                            />
                          </AccordionContent>
                        </AccordionItem>
                      </Accordion>
                    </>
                  ) : null}
                </TabsContent>
              </Tabs>
            </fieldset>
          ) : null}
          {preview ? (
            <div className='border-border mt-5 border-y py-3'>
              <div className='flex flex-wrap items-center gap-2'>
                <span className='text-xs font-medium'>阈值预演</span>
                <Badge variant='outline'>{preview.changed} 个状态变化</Badge>
                {preview.pending > 0 ? (
                  <Badge variant='outline'>{preview.pending} 个待切换</Badge>
                ) : null}
                <Badge variant='outline' className={stateClass('open')}>
                  故障 {preview.open}
                </Badge>
                <Badge variant='outline' className={stateClass('degraded')}>
                  降级 {preview.degraded}
                </Badge>
                <Badge variant='outline' className={stateClass('healthy')}>
                  健康 {preview.healthy}
                </Badge>
                <Badge variant='outline'>未知 {preview.unknown}</Badge>
              </div>
              {preview.items.some(
                (item) =>
                  item.before_state !== item.after_state || item.pending_state
              ) ? (
                <div className='border-border mt-3 max-h-40 overflow-y-auto border-t'>
                  {preview.items
                    .filter(
                      (item) =>
                        item.before_state !== item.after_state ||
                        item.pending_state
                    )
                    .map((item) => (
                      <div
                        key={item.target_id}
                        className='border-border flex items-center gap-2 border-b px-2 py-2 text-xs last:border-b-0'
                      >
                        <span className='min-w-0 flex-1 truncate'>
                          {item.name}
                        </span>
                        <StateBadge state={item.before_state} />
                        <ChevronRight className='text-muted-foreground size-3.5' />
                        <StateBadge state={item.after_state} />
                        {item.pending_state ? (
                          <Badge variant='outline'>
                            待切换 {stateText[item.pending_state]}
                          </Badge>
                        ) : null}
                      </div>
                    ))}
                </div>
              ) : null}
            </div>
          ) : null}
        </form>
        <SheetFooter className='border-border bg-background shrink-0 border-t sm:flex-row sm:items-center'>
          <p className='text-muted-foreground mr-auto text-xs' role='status'>
            {dirty
              ? t('Unsaved channel or default settings')
              : t('No unsaved settings')}
          </p>
          <Button
            type='button'
            variant='outline'
            disabled={busy}
            onClick={() => void closeSettings(false)}
          >
            {t('Close')}
          </Button>
          {activeTab === 'advanced' && thresholdsChanged ? (
            <Button
              type='button'
              variant='outline'
              onClick={() => void runPreview()}
              disabled={
                loading ||
                saving ||
                previewing ||
                !defaults ||
                draft.length === 0
              }
            >
              {previewing ? (
                <Loader2 className='animate-spin' />
              ) : (
                <ShieldAlert />
              )}
              预演阈值影响
            </Button>
          ) : null}
          <Button
            type='submit'
            form='health-settings-form'
            disabled={
              loading ||
              busy ||
              !defaults ||
              !dirty ||
              expandedTarget != null ||
              planDraft != null ||
              dedicatedPlanDraft != null
            }
          >
            {saving ? <Loader2 className='animate-spin' /> : <CheckCircle2 />}
            {t('Save settings')}
          </Button>
        </SheetFooter>
        <Dialog
          open={expandedTarget != null}
          onOpenChange={(nextOpen) => {
            if (!nextOpen) setExpandedTargetID(null)
          }}
        >
          <DialogContent
            className='sm:max-w-4xl'
            onCloseAutoFocus={(event) => {
              event.preventDefault()
              policyTrigger.current?.focus()
            }}
          >
            {expandedTarget ? (
              <section className='border-border border-y py-4'>
                <div>
                  <DialogTitle>{expandedTarget.name} 的渠道策略</DialogTitle>
                  <DialogDescription>
                    {t(
                      'Changes here are drafts. Use Save settings to apply them.'
                    )}
                  </DialogDescription>
                </div>
                <div className='border-border mt-4 border-y py-4'>
                  <p className='text-xs font-medium'>策略健康豁免</p>
                  <p className='text-muted-foreground mt-1 text-xs'>
                    选中的真实健康状态会在该渠道参与策略决策时按健康处理。
                  </p>
                  <div className='mt-3 flex flex-wrap gap-x-4 gap-y-2'>
                    {strategyHealthyStateOptions.map((option) => (
                      <Label
                        key={option.state}
                        className='flex cursor-pointer items-center gap-2 text-xs font-normal'
                      >
                        <Checkbox
                          checked={expandedTarget.strategy_healthy_states.includes(
                            option.state
                          )}
                          onCheckedChange={(checked) => {
                            const states = new Set(
                              expandedTarget.strategy_healthy_states
                            )
                            if (checked === true) states.add(option.state)
                            else states.delete(option.state)
                            update(expandedTarget.id, {
                              strategy_healthy_states:
                                strategyHealthyStateOptions
                                  .filter((item) => states.has(item.state))
                                  .map((item) => item.state),
                            })
                          }}
                        />
                        {option.label}
                      </Label>
                    ))}
                  </div>
                </div>
                <div className='mt-4 grid gap-4 sm:grid-cols-2'>
                  <div className='space-y-2'>
                    <Label className='flex items-center gap-2 text-xs'>
                      <Switch
                        aria-label={t('Override probe delay')}
                        checked={
                          expandedTarget.backfill_delay_seconds_override != null
                        }
                        onCheckedChange={(enabled) =>
                          update(expandedTarget.id, {
                            backfill_delay_seconds_override: enabled
                              ? (defaults?.backfill_delay_seconds ??
                                expandedTarget.backfill_delay_seconds)
                              : null,
                          })
                        }
                      />
                      {t('Override probe delay')}
                    </Label>
                    {expandedTarget.backfill_delay_seconds_override != null ? (
                      <NumberField
                        label='无请求多久后开始探测（秒）'
                        min='1'
                        value={expandedTarget.backfill_delay_seconds_override}
                        onChange={(value) =>
                          updateOverride(
                            expandedTarget.id,
                            'backfill_delay_seconds',
                            value
                          )
                        }
                      />
                    ) : (
                      <p className='text-muted-foreground text-xs'>
                        {t('Inherited from global settings')}:{' '}
                        {defaults?.backfill_delay_seconds}s
                      </p>
                    )}
                  </div>
                  <div className='space-y-2'>
                    <Label className='flex items-center gap-2 text-xs'>
                      <Switch
                        aria-label={t('Override collection interval')}
                        checked={
                          expandedTarget.poll_interval_seconds_override != null
                        }
                        onCheckedChange={(enabled) =>
                          update(expandedTarget.id, {
                            poll_interval_seconds_override: enabled
                              ? (defaults?.poll_interval_seconds ??
                                expandedTarget.poll_interval_seconds)
                              : null,
                          })
                        }
                      />
                      {t('Override collection interval')}
                    </Label>
                    {expandedTarget.poll_interval_seconds_override != null ? (
                      <NumberField
                        label='采集间隔（秒）'
                        min='10'
                        max='3600'
                        step='5'
                        value={expandedTarget.poll_interval_seconds_override}
                        onChange={(value) =>
                          updateOverride(
                            expandedTarget.id,
                            'poll_interval_seconds',
                            value
                          )
                        }
                      />
                    ) : (
                      <p className='text-muted-foreground text-xs'>
                        {t('Inherited from global settings')}:{' '}
                        {defaults?.poll_interval_seconds}s
                      </p>
                    )}
                  </div>
                </div>
                <div className='mt-4 flex items-start justify-between gap-3'>
                  <div>
                    <p className='text-xs font-medium'>健康判定覆写</p>
                    <p className='text-muted-foreground mt-1 text-xs'>
                      仅在该渠道确实需要不同的判定节奏时启用。
                    </p>
                  </div>
                  <div className='flex items-center gap-2 text-xs'>
                    <Switch
                      aria-label={t('Override health thresholds')}
                      checked={expandedTarget.threshold_overrides != null}
                      onCheckedChange={(enabled) =>
                        setOverride(expandedTarget.id, enabled)
                      }
                    />
                    <span>{t('Override health thresholds')}</span>
                  </div>
                </div>
                {expandedTarget.threshold_overrides != null ? (
                  <div className='mt-4 space-y-4'>
                    <ThresholdEditor
                      value={
                        expandedTarget.threshold_overrides ??
                        expandedTarget.effective_thresholds
                      }
                      onChange={(value) =>
                        updateThresholdOverride(expandedTarget.id, value)
                      }
                    />
                    <Button
                      type='button'
                      variant='ghost'
                      size='sm'
                      onClick={() => setOverride(expandedTarget.id, false)}
                    >
                      <RotateCcw className='size-4' />
                      {t('Reset health thresholds only')}
                    </Button>
                  </div>
                ) : (
                  <p className='text-muted-foreground mt-4 text-xs'>
                    {t(
                      'Health thresholds follow global settings. Timing overrides are independent.'
                    )}
                  </p>
                )}
              </section>
            ) : null}
            <DialogFooter>
              <Button type='button' onClick={() => setExpandedTargetID(null)}>
                {t('Back to channels')}
              </Button>
            </DialogFooter>
          </DialogContent>
        </Dialog>
        <Dialog
          open={planDraft != null}
          onOpenChange={(nextOpen) => {
            if (!nextOpen) void closePlan()
          }}
        >
          <DialogContent
            className='sm:max-w-3xl'
            onCloseAutoFocus={(event) => {
              event.preventDefault()
              planTrigger.current?.focus()
            }}
            onEscapeKeyDown={(event) => {
              event.preventDefault()
              void closePlan()
            }}
          >
            {planDraft ? (
              <fieldset disabled={savingPlan} className='min-w-0 space-y-4'>
                <div className='flex items-center justify-between gap-3'>
                  <div>
                    <DialogTitle>
                      {editingPlanID === 'new'
                        ? '新建探测计划'
                        : '编辑探测计划'}
                    </DialogTitle>
                    <DialogDescription>
                      {t(
                        'Plans are saved immediately. Channel assignments require Save settings.'
                      )}
                    </DialogDescription>
                  </div>
                  <div className='flex items-center gap-2 text-xs'>
                    <Switch
                      checked={planDraft.enabled}
                      onCheckedChange={(enabled) =>
                        setPlanDraft((current) =>
                          current ? { ...current, enabled } : current
                        )
                      }
                    />
                    <span>{planDraft.enabled ? '启用' : '停用'}</span>
                  </div>
                </div>
                <ProbeSourcesControl
                  sources={probeSources.filter(
                    (source) =>
                      source.channel_id === planDraft.upstream_channel_id
                  )}
                  error={probeSourcesError}
                  loading={probeSourcesLoading}
                  onLoad={() =>
                    void loadProbeSources(planDraft.upstream_channel_id)
                  }
                />
                {selectedTargetIDs.size > 0 && editingPlanID === 'new' ? (
                  <p className='mt-3 text-sm'>
                    {t(
                      'After creating this plan, {{count}} selected channels will have draft assignments.',
                      { count: selectedTargetIDs.size }
                    )}
                  </p>
                ) : null}
                {createdKeyNames.length > 0 ? (
                  <Alert className='mt-3'>
                    <AlertTitle>{t('Keys already created')}</AlertTitle>
                    <AlertDescription>
                      {createdKeyNames.join(', ')} ·{' '}
                      {t('Closing this editor does not delete these keys.')}
                    </AlertDescription>
                  </Alert>
                ) : null}
                <div className='mt-4 grid gap-3 md:grid-cols-2'>
                  <div className='space-y-1'>
                    <Label htmlFor='health-plan-name' className='text-xs'>
                      {t('Plan name')}
                    </Label>
                    <Input
                      id='health-plan-name'
                      value={planDraft.name}
                      onChange={(event) =>
                        setPlanDraft({ ...planDraft, name: event.target.value })
                      }
                      placeholder='例如 OpenAI 主线路探测'
                    />
                  </div>
                  <div className='space-y-1'>
                    <Label className='text-xs'>上游渠道</Label>
                    <Select
                      disabled={keyCreation != null}
                      value={
                        planDraft.upstream_channel_id
                          ? String(planDraft.upstream_channel_id)
                          : undefined
                      }
                      onValueChange={(value) => {
                        setSelectedProbeGroup('')
                        setPlanDraft({
                          ...planDraft,
                          upstream_channel_id: Number(value),
                          upstream_key_id: 0,
                        })
                      }}
                    >
                      <SelectTrigger>
                        <SelectValue
                          placeholder={
                            probeSourcesLoading
                              ? '正在加载上游渠道'
                              : '选择上游渠道'
                          }
                        />
                      </SelectTrigger>
                      <SelectContent>
                        {sourceChannels.map((source) => (
                          <SelectItem key={source.id} value={String(source.id)}>
                            {source.name}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  </div>
                  <div className='space-y-1'>
                    <Label className='text-xs'>上游分组</Label>
                    <Select
                      value={selectedProbeGroup || undefined}
                      disabled={!planDraft.upstream_channel_id || keyCreation != null}
                      onValueChange={(value) => {
                        setSelectedProbeGroup(value)
                        const channelName = sourceChannels.find((source) => source.id === planDraft.upstream_channel_id)?.name || `上游 #${planDraft.upstream_channel_id}`
                        const groupName = upstreamGroupOptions.find((group) => group.key === value)?.name || value
                        setPlanDraft({
                          ...planDraft,
                          upstream_key_id: 0,
                          name: planDraft.name.trim() || `健康探测 · ${channelName} · ${groupName}`,
                        })
                      }}
                    >
                      <SelectTrigger>
                        <SelectValue
                          placeholder={
                            planDraft.upstream_channel_id
                              ? '选择上游 Key 分组'
                              : '先选择上游渠道'
                          }
                        />
                      </SelectTrigger>
                      <SelectContent>
                        {upstreamGroupOptions.map((group) => (
                          <SelectItem key={group.key} value={group.key}>
                            {group.name} · {group.keyCount} 个 Key
                            {group.ratio != null && group.ratio > 0
                              ? ` · 倍率 ${decimal(group.ratio, 3)}`
                              : ''}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                    {upstreamGroupOptions.find(
                      (group) => group.key === selectedProbeGroup
                    )?.description ? (
                      <p className='text-muted-foreground text-[10px]'>
                        {
                          upstreamGroupOptions.find(
                            (group) => group.key === selectedProbeGroup
                          )?.description
                        }
                      </p>
                    ) : null}
                  </div>
                  <div className='space-y-1'>
                    <Label className='text-xs'>
                      上游 API Key（可选，或直接生成专用 Key）
                    </Label>
                    <div className='flex gap-2'>
                      <Select
                        value={
                          planDraft.upstream_key_id
                            ? String(planDraft.upstream_key_id)
                            : undefined
                        }
                        disabled={
                          !planDraft.upstream_channel_id || !selectedProbeGroup
                        }
                        onValueChange={(value) =>
                          setPlanDraft({
                            ...planDraft,
                            upstream_key_id: Number(value),
                          })
                        }
                      >
                        <SelectTrigger className='min-w-0 flex-1'>
                          <SelectValue
                            placeholder={
                              selectedProbeGroup
                                ? '选择该分组中的 API Key'
                                : '先选择上游分组'
                            }
                          />
                        </SelectTrigger>
                        <SelectContent>
                          <SelectGroup>
                            <SelectLabel>
                              上游分组：
                              {upstreamGroupOptions.find(
                                (group) => group.key === selectedProbeGroup
                              )?.name || '未选择'}
                            </SelectLabel>
                            {selectedGroupKeys.map((source) => (
                              <SelectItem
                                key={source.value}
                                value={String(source.upstreamKeyID)}
                              >
                                {source.upstreamKeyName}
                              </SelectItem>
                            ))}
                          </SelectGroup>
                        </SelectContent>
                      </Select>
                      <Button
                        type='button'
                        variant='outline'
                        size='sm'
                        onClick={() => void generateProbeKey()}
                        disabled={
                          savingPlan ||
                          (!keyCreation && (!Number.isFinite(Number(keyBudget)) || Number(keyBudget) <= 0)) ||
                          !planDraft.upstream_channel_id ||
                          !selectedProbeGroup ||
                          !probeSources.some(
                            (source) =>
                              source.channel_id ===
                                planDraft.upstream_channel_id &&
                              source.groups.some(
                                (group) =>
                                  upstreamAPIKeyGroupKey(group) ===
                                  selectedProbeGroup
                              )
                          )
                        }
                        title='在所选上游分组中生成专用探测 Key'
                      >
                        <KeyRound className='size-4' />
                        生成专用 Key
                      </Button>
                    </div>
                    <Field className='mt-3 gap-1'>
                      <FieldLabel htmlFor='probe-key-budget' className='text-xs'>{t('Provider key budget')}</FieldLabel>
                      <Input
                        id='probe-key-budget'
                        type='number'
                        min='0.000001'
                        step='any'
                        value={keyBudget}
                        disabled={keyCreation != null}
                        onChange={(event) => setKeyBudget(event.target.value)}
                        placeholder={t('Enter a finite amount in provider currency')}
                      />
                      <p className='text-muted-foreground text-xs'>{t('Required only when creating a new key. No unlimited budget or automatic refill.')}</p>
                    </Field>
                    {keyCreation ? <p role='status' className='text-muted-foreground text-xs'>{t('Creation needs review. Retry checks the same operation; its provider, group and budget are locked.')}</p> : null}
                    {selectedProbeSource ? (
                      <p className='text-muted-foreground text-[10px]'>
                        当前来源：上游渠道“
                        {selectedProbeSource.upstreamChannelName}” / 上游分组“
                        {selectedProbeSource.upstreamGroupName}” / Key“
                        {selectedProbeSource.upstreamKeyName}”
                      </p>
                    ) : null}
                    <div className='flex items-center gap-2 pt-1'>
                      <Checkbox
                        id='probe-only'
                        checked={planDraft.probe_only}
                        disabled={probeKeys.some((key) => key.upstream_channel_id === planDraft.upstream_channel_id && key.upstream_key_id === planDraft.upstream_key_id)}
                        onCheckedChange={(checked) =>
                          setPlanDraft((current) =>
                            current
                              ? { ...current, probe_only: checked === true }
                              : current
                          )
                        }
                      />
                      <Label
                        htmlFor='probe-only'
                        className='text-xs font-normal'
                      >
                        标记为专用探测 Key，不用于业务毛利归集
                      </Label>
                    </div>
                  </div>
                  <div className='space-y-1'>
                    <Label htmlFor='health-plan-model' className='text-xs'>
                      探测模型
                    </Label>
                    <Input
                      id='health-plan-model'
                      value={planDraft.model}
                      onChange={(event) =>
                        setPlanDraft({
                          ...planDraft,
                          model: event.target.value,
                          reasoning_effort: generationForModel(event.target.value, planDraft.reasoning_effort),
                        })
                      }
                      placeholder='例如 gpt-4.1-mini'
                    />
                  </div>
                  <div className='space-y-1'>
                    <Label className='text-xs'>API 格式</Label>
                    <Select
                      value={planDraft.api_format}
                      onValueChange={(value) =>
                        setPlanDraft({
                          ...planDraft,
                          api_format: value as HealthBackfillAPIFormat,
                          reasoning_effort: value === 'anthropic_messages' ? 'auto' : planDraft.reasoning_effort,
                        })
                      }
                    >
                      <SelectTrigger>
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value='openai_chat'>
                          OpenAI Chat Completions
                        </SelectItem>
                        <SelectItem value='openai_responses'>
                          OpenAI Responses
                        </SelectItem>
                        <SelectItem value='anthropic_messages'>
                          Anthropic Messages
                        </SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                </div>
                <ProbeGenerationFields
                  draft={planDraft}
                  format={planDraft.api_format}
                  disabled={savingPlan}
                  onChange={(changes) => setPlanDraft({ ...planDraft, ...changes })}
                />
                <div className='mt-4 flex justify-end gap-2'>
                  <Button
                    type='button'
                    variant='outline'
                    onClick={() => void closePlan()}
                  >
                    {createdKeyNames.length > 0
                      ? t('Close editor')
                      : t('Cancel')}
                  </Button>
                  <Button
                    type='button'
                    onClick={() => void savePlan()}
                    disabled={
                      savingPlan ||
                      !validTokens(planDraft.max_output_tokens, planDraft.api_format) ||
                      !planDraft.name.trim() ||
                      !planDraft.model.trim() ||
                      !planDraft.upstream_channel_id ||
                      !planDraft.upstream_key_id
                    }
                  >
                    {savingPlan ? (
                      <Loader2 className='animate-spin' />
                    ) : (
                      <CheckCircle2 />
                    )}
                    {t('Save plan now')}
                  </Button>
                </div>
              </fieldset>
            ) : null}
          </DialogContent>
        </Dialog>
        <Dialog
          open={dedicatedPlanDraft != null}
          onOpenChange={(nextOpen) => {
            if (!nextOpen) void closeDedicatedPlan()
          }}
        >
          <DialogContent>
            <DialogHeader>
              <DialogTitle>创建专用探测 Key</DialogTitle>
              <DialogDescription>
                {t(
                  'Create a provider key and plan immediately. The channel assignment still requires Save settings.'
                )}
              </DialogDescription>
            </DialogHeader>
            {dedicatedPlanDraft ? (
              <form
                className='space-y-4'
                onSubmit={(event) => {
                  event.preventDefault()
                  void createDedicatedPlan()
                }}
              >
                <fieldset
                  disabled={creatingDedicatedPlan}
                  className='space-y-4'
                >
                  <ProbeSourcesControl
                    sources={probeSources.filter(
                      (source) =>
                        source.channel_id ===
                        dedicatedPlanDraft.upstreamChannelID
                    )}
                    groupsOnly
                    error={probeSourcesError}
                    loading={probeSourcesLoading}
                    onLoad={() =>
                      void loadProbeSources(
                        dedicatedPlanDraft.upstreamChannelID,
                        true
                      )
                    }
                  />
                  <div className='border-border bg-muted/30 grid gap-3 rounded-md border p-3 text-xs sm:grid-cols-2'>
                    <div className='min-w-0'>
                      <p className='text-muted-foreground'>上游渠道</p>
                      <p className='mt-1 truncate font-medium'>
                        {dedicatedPlanDraft.upstreamChannelName}
                      </p>
                    </div>
                    <div className='min-w-0'>
                      <p className='text-muted-foreground'>上游分组</p>
                      <p className='mt-1 truncate font-medium'>
                        {dedicatedPlanDraft.upstreamGroupName}
                      </p>
                    </div>
                  </div>
                  <div className='space-y-1'>
                    <Label htmlFor='dedicated-plan-name' className='text-xs'>
                      计划名称
                    </Label>
                    <Input
                      id='dedicated-plan-name'
                      disabled={dedicatedCreation != null}
                      value={dedicatedPlanDraft.name}
                      onChange={(event) =>
                        setDedicatedPlanDraft({
                          ...dedicatedPlanDraft,
                          name: event.target.value,
                        })
                      }
                      autoFocus
                    />
                  </div>
                  <Field className='gap-1'>
                    <FieldLabel htmlFor='dedicated-key-budget' className='text-xs'>{t('Provider key budget')}</FieldLabel>
                    <Input
                      id='dedicated-key-budget'
                      type='number'
                      min='0.000001'
                      step='any'
                      value={dedicatedBudget}
                      disabled={dedicatedCreation != null}
                      onChange={(event) => setDedicatedBudget(event.target.value)}
                      placeholder={t('Enter a finite amount in provider currency')}
                      required
                    />
                    <p className='text-muted-foreground text-xs'>{t('No unlimited budget or automatic refill. Keys receive readable Chinese names automatically.')}</p>
                  </Field>
                  {dedicatedCreation ? <p role='status' className='text-muted-foreground text-xs'>{t('Creation needs review. Retry checks the same operation; its provider, group and budget are locked.')}</p> : null}
                  <div className='space-y-1'>
                    <Label htmlFor='dedicated-plan-model' className='text-xs'>
                      探测模型
                    </Label>
                    <Input
                      id='dedicated-plan-model'
                      disabled={dedicatedCreation != null}
                      value={dedicatedPlanDraft.model}
                      onChange={(event) =>
                        setDedicatedPlanDraft({
                          ...dedicatedPlanDraft,
                          model: event.target.value,
                          reasoning_effort: generationForModel(event.target.value, dedicatedPlanDraft.reasoning_effort),
                        })
                      }
                      placeholder='例如 gpt-4.1-mini'
                    />
                  </div>
                  <div className='space-y-1'>
                    <Label className='text-xs'>API 格式</Label>
                    <Select
                      disabled={dedicatedCreation != null}
                      value={dedicatedPlanDraft.apiFormat}
                      onValueChange={(value) =>
                        setDedicatedPlanDraft({
                          ...dedicatedPlanDraft,
                          apiFormat: value as HealthBackfillAPIFormat,
                          reasoning_effort: value === 'anthropic_messages' ? 'auto' : dedicatedPlanDraft.reasoning_effort,
                        })
                      }
                    >
                      <SelectTrigger>
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent>
                        <SelectItem value='openai_chat'>
                          OpenAI Chat Completions
                        </SelectItem>
                        <SelectItem value='openai_responses'>
                          OpenAI Responses
                        </SelectItem>
                        <SelectItem value='anthropic_messages'>
                          Anthropic Messages
                        </SelectItem>
                      </SelectContent>
                    </Select>
                  </div>
                  <ProbeGenerationFields
                    draft={dedicatedPlanDraft}
                    format={dedicatedPlanDraft.apiFormat}
                    disabled={dedicatedCreation != null || creatingDedicatedPlan}
                    onChange={(changes) => setDedicatedPlanDraft({ ...dedicatedPlanDraft, ...changes })}
                  />
                  <DialogFooter>
                    <Button
                      type='button'
                      variant='outline'
                      disabled={creatingDedicatedPlan}
                      onClick={() => void closeDedicatedPlan()}
                    >
                      取消
                    </Button>
                    <Button
                      type='submit'
                      disabled={
                        creatingDedicatedPlan ||
                        (!dedicatedCreation && (!Number.isFinite(Number(dedicatedBudget)) || Number(dedicatedBudget) <= 0)) ||
                        !dedicatedGroupReady ||
                        !validTokens(dedicatedPlanDraft.max_output_tokens, dedicatedPlanDraft.apiFormat) ||
                        !dedicatedPlanDraft.name.trim() ||
                        !dedicatedPlanDraft.model.trim()
                      }
                    >
                      {creatingDedicatedPlan ? (
                        <Loader2 className='animate-spin' />
                      ) : (
                        <KeyRound />
                      )}
                      {dedicatedActionLabel}
                    </Button>
                  </DialogFooter>
                </fieldset>
              </form>
            ) : null}
          </DialogContent>
        </Dialog>
        {dialog}
      </SheetContent>
    </Sheet>
  )
}
