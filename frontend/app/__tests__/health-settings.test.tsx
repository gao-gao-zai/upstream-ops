import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { apiFetch } from '@/lib/api'
import * as auth from '@/lib/auth-context'
import type { HealthSettings } from '@/lib/api-types'
import { healthSettingsSnapshot } from '@/components/health/health-settings-draft'

import HealthPage from '../health-page'

vi.mock('@/lib/i18n', async () => {
  const { default: i18next } = await import('i18next')
  const instance = i18next.createInstance()
  await instance.init({
    lng: 'en',
    resources: {},
    react: { useSuspense: false },
  })
  return { rechargeI18n: instance }
})
vi.mock('@/lib/auth-context', () => ({
  useAuth: () => ({ nativePartialScope: false, can: () => true }),
}))
vi.mock('@/lib/api', () => ({
  apiFetch: vi.fn(),
  isApiError: (error: unknown) => error instanceof Error && 'status' in error,
}))
vi.mock('@/lib/queries', () => ({
  useHealthOverview: () => ({
    data: null,
    refetch: vi.fn(),
    loading: false,
    error: null,
  }),
  useHealthObservations: vi.fn(),
  useHealthTransitions: vi.fn(),
  useHealthTrend: vi.fn(),
}))

const thresholds = {
  evaluation_window_seconds: 300,
  observation_filter: {
    ignored_status_codes: [400, 429],
    ignore_client_cancelled: true,
  },
  unknown: { stale_after_seconds: 600, minimum_samples: 3 },
  open: {
    availability_enter: 0.6,
    minimum_samples: 10,
    consecutive_failures: 5,
    consecutive_auth_failures: 3,
    consecutive_quota_failures: 3,
    enter_for_seconds: 30,
  },
  degraded: {
    availability_enter: 0.9,
    minimum_samples: 5,
    minimum_failures: 3,
    ttft_enter_ms: 3000,
    enter_for_seconds: 30,
  },
  half_open: {
    open_cooldown_seconds: 60,
    consecutive_probe_successes: 2,
    observation_seconds: 60,
    maximum_failures: 1,
  },
  healthy: {
    availability_recover: 0.98,
    ttft_recover_ms: 2000,
    consecutive_successes: 3,
    recover_for_seconds: 30,
  },
}
const settings = {
  defaults: {
    id: 1,
    backfill_delay_seconds: 120,
    poll_interval_seconds: 30,
    thresholds,
    probe_concurrency: 3,
    probe_timeout_seconds: 30,
    collect_timeout_seconds: 180,
    backfill_interval_healthy_seconds: 300,
    backfill_interval_degraded_seconds: 60,
    backfill_interval_open_seconds: 30,
    backfill_interval_half_open_seconds: 30,
    backfill_interval_unknown_seconds: 60,
  },
  targets: [1, 2].map((id) => ({
    id,
    name: `Channel ${id}`,
    downstream_channel_id: 100 + id,
    enabled: true,
    strategy_healthy_states: [],
    downstream_groups: ['GPT'],
    upstream_channel_id: 1,
    upstream_channel_name: 'Supplier',
    upstream_key_id: 11,
    upstream_key_name: 'Business key',
    upstream_group: 'Standard',
    probe_plan_id: null,
    backfill_model: '',
    backfill_api_format: 'openai_chat',
    effective_thresholds: thresholds,
    backfill_delay_seconds: 120,
    poll_interval_seconds: 30,
  })),
  probe_plans: [
    {
      id: 1,
      name: 'Shared plan',
      enabled: true,
      probe_only: true,
      upstream_channel_id: 1,
      upstream_key_id: 11,
      model: 'model',
      api_format: 'openai_chat',
    },
  ],
} as HealthSettings

beforeEach(() => {
  vi.mocked(apiFetch)
    .mockReset()
    .mockImplementation(async (path, options) => {
      if (path === '/health/settings') {
        return options?.method === 'PUT' ? {} : structuredClone(settings)
      }
      if (path.startsWith('/health/probe-sources')) {
        return [
          {
            channel_id: 1,
            channel_name: 'Supplier',
            groups: [{ id: 1, name: 'Standard' }],
            keys: [
              {
                id: 11,
                name: 'Business key',
                status: 'active',
                group_id: 1,
                group_name: 'Standard',
              },
            ],
          },
        ]
      }
      if (path === '/health/settings/preview') {
        return { changed: 0, pending: 0, items: [] }
      }
      return {
        ...settings.probe_plans[0],
        ...JSON.parse(String(options?.body || '{}')),
      }
    })
})
afterEach(cleanup)

async function openSettings() {
  render(<HealthPage />)
  fireEvent.click(screen.getByRole('button', { name: '健康配置', exact: true }))
  await screen.findByText('Channel 1', { exact: true })
  return screen.getByRole('dialog', { name: '健康监控配置' })
}

function editOpenThreshold(sheet: HTMLElement, value: string) {
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '高级策略', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: 'Health state thresholds' })
  )
  fireEvent.change(within(sheet).getByLabelText('保守可用率 ≤ (%)'), {
    target: { value },
  })
}

function settingsWrites() {
  return vi.mocked(apiFetch).mock.calls.filter(
    ([path, options]) =>
      path === '/health/settings/preview' ||
      (path === '/health/settings' && options?.method === 'PUT')
  )
}

function mockHealthReader() {
  vi.spyOn(auth, 'useAuth').mockReturnValue({
    nativePartialScope: false,
    can: (permission: string) => permission === 'health:read',
  } as ReturnType<typeof auth.useAuth>)
}

it('lets readers inspect settings without editing, contacting providers or writing', async () => {
  mockHealthReader()
  const fixture = structuredClone(settings)
  fixture.targets[0].threshold_overrides = structuredClone(thresholds)
  const key = {
    id: 7, operation_id: 'prepared-operation', upstream_channel_id: 1,
    upstream_key_id: 0, name: 'Pending', group_key: 'id:1',
    group_name: 'Standard', source: 'system', state: 'prepared',
    budget: 1, quota_per_unit: 500000,
    created_at: '2026-01-01T00:00:00Z', updated_at: '2026-01-01T00:00:00Z',
  }
  fixture.probe_keys = [
    key,
    { ...key, id: 8, name: 'Spare', state: 'unused', upstream_key_id: 77 },
  ]
  vi.mocked(apiFetch).mockResolvedValueOnce(fixture)
  const sheet = await openSettings()
  const ui = within(sheet)
  fireEvent.change(ui.getByRole('textbox', { name: 'Search channels' }), {
    target: { value: '101' },
  })
  expect(ui.queryByText('Channel 2')).toBeNull()
  expect(ui.getByRole('combobox', { name: 'Monitoring filter' })).toBeEnabled()
  expect(ui.getByRole('checkbox', { name: '选择 Channel 1' })).toBeDisabled()
  expect(ui.getByRole('switch', { name: 'Channel 1 监控开关' })).toBeDisabled()
  expect(ui.getByRole('combobox', { name: 'Probe plan for Channel 1' })).toBeDisabled()
  fireEvent.click(ui.getByRole('button', { name: 'Channel policy · Channel 1' }))
  const policy = await screen.findByRole('dialog', { name: 'Channel 1 的渠道策略' })
  expect(within(policy).getByLabelText('保守可用率 ≤ (%)')).toBeDisabled()
  expect(within(policy).getByRole('switch', { name: 'Override collection interval' })).toBeDisabled()
  fireEvent.click(within(policy).getByRole('button', { name: 'Back to channels' }))
  await waitFor(() => expect(policy).not.toBeInTheDocument())

  fireEvent.mouseDown(ui.getByRole('tab', { name: '探测计划' }), { button: 0, ctrlKey: false })
  for (const name of [
    '新建计划', '编辑 Shared plan', '删除 Shared plan',
    'Use key Spare', 'Continue key Pending', 'Load upstream groups and keys',
  ]) {
    expect(ui.getByRole('button', { name })).toBeDisabled()
  }
  fireEvent.mouseDown(ui.getByRole('tab', { name: '高级策略' }), { button: 0, ctrlKey: false })
  fireEvent.click(ui.getByRole('button', { name: 'Health state thresholds' }))
  expect(ui.getByLabelText('健康数据采集间隔（秒）')).toBeDisabled()
  expect(ui.getByLabelText('保守可用率 ≤ (%)')).toBeDisabled()
  expect(ui.queryByRole('button', { name: '预演阈值影响' })).toBeNull()
  const save = ui.getByRole('button', { name: 'Save settings' })
  expect(save).toBeDisabled()
  fireEvent.submit((save as HTMLButtonElement).form!)
  expect(vi.mocked(apiFetch).mock.calls).toEqual([['/health/settings']])
  fireEvent.keyDown(sheet, { key: 'Escape' })
  await waitFor(() => expect(sheet).not.toBeInTheDocument())
})

it('drops the pending save if management access is revoked during preview', async () => {
  const { rerender } = render(<HealthPage />)
  fireEvent.click(screen.getByRole('button', { name: '健康配置', exact: true }))
  await screen.findByText('Channel 1', { exact: true })
  const sheet = screen.getByRole('dialog', { name: '健康监控配置' })
  editOpenThreshold(sheet, '65.5')
  let finish!: () => void
  const pending = new Promise((resolve) => {
    finish = () => resolve({ changed: 0, pending: 0, items: [] })
  })
  vi.mocked(apiFetch).mockReturnValueOnce(pending)
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(1))
  mockHealthReader()
  rerender(<HealthPage />)
  await act(async () => {
    finish()
    await pending
  })
  expect(settingsWrites()).toEqual([
    ['/health/settings/preview', expect.objectContaining({ method: 'POST' })],
  ])
  expect(await screen.findByRole('switch', { name: 'Channel 1 监控开关' })).toBeDisabled()
  expect(screen.getByRole('button', { name: 'Save settings' })).toBeDisabled()
})

it('opens settings without contacting providers and protects unsaved changes on Escape', async () => {
  const sheet = await openSettings()
  expect(
    vi
      .mocked(apiFetch)
      .mock.calls.some(([path]) => path === '/health/probe-sources')
  ).toBe(false)
  fireEvent.click(
    within(sheet).getByRole('switch', { name: 'Channel 1 监控开关' })
  )
  fireEvent.keyDown(sheet, { key: 'Escape' })
  const confirmation = await screen.findByRole('alertdialog')
  fireEvent.click(
    within(confirmation).getByRole('button', { name: 'Keep editing' })
  )
  expect(
    within(sheet).getByRole('switch', { name: 'Channel 1 监控开关' })
  ).not.toBeChecked()
})

it('edits plans in a separate dialog so the outer save cannot discard a plan draft', async () => {
  const sheet = await openSettings()
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '探测计划', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: '编辑 Shared plan' })
  )
  const plan = await screen.findByRole('dialog', { name: '编辑探测计划' })
  expect(plan).not.toBe(sheet)
  const tokens = within(plan).getByLabelText('Max output tokens')
  expect(tokens).toHaveValue(64)
  fireEvent.change(tokens, { target: { value: '' } })
  expect(within(plan).getByRole('button', { name: 'Save plan now' })).toBeDisabled()
  fireEvent.change(tokens, { target: { value: '96' } })
  const model = within(plan).getByLabelText('探测模型')
  fireEvent.change(model, { target: { value: 'gpt-6.1-terra' } })
  const reasoning = within(plan).getByRole('combobox', { name: 'Reasoning Effort' })
  expect(reasoning).toHaveTextContent('Auto · none')
  fireEvent.change(model, { target: { value: 'gpt-6.1-sol' } })
  expect(reasoning).toHaveTextContent('Auto · low')
  fireEvent.click(reasoning)
  expect(screen.queryByRole('option', { name: 'none' })).not.toBeInTheDocument()
  fireEvent.click(await screen.findByRole('option', { name: 'medium' }))
  const input = within(plan).getByLabelText('Plan name')
  fireEvent.change(input, { target: { value: 'Renamed' } })
  fireEvent.click(within(plan).getByRole('button', { name: 'Save plan now' }))
  await waitFor(() =>
    expect(apiFetch).toHaveBeenCalledWith(
      '/health/probe-plans/1',
      expect.objectContaining({
        method: 'PUT',
        body: expect.stringContaining('"reasoning_effort":"medium"'),
      })
    )
  )
  const saved = vi.mocked(apiFetch).mock.calls.find(([path]) => path === '/health/probe-plans/1')
  expect(JSON.parse(String(saved?.[1]?.body)).max_output_tokens).toBe(96)
  expect(apiFetch).not.toHaveBeenCalledWith(
    '/health/settings',
    expect.objectContaining({ method: 'PUT' })
  )
})

it('keeps a cleared numeric field empty and blocks submitting the invalid draft', async () => {
  const sheet = await openSettings()
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '高级策略', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  const input = within(sheet).getByLabelText('无请求多久后开始探测（秒）')
  fireEvent.change(input, { target: { value: '' } })
  expect(input).toHaveValue(null)
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  expect(apiFetch).not.toHaveBeenCalledWith(
    '/health/settings',
    expect.objectContaining({ method: 'PUT' })
  )
})

it('saves whole-second intervals and timeouts with the editors expanded', async () => {
  const fixture = structuredClone(settings)
  const timing = {
    poll_interval_seconds: 11,
    backfill_interval_healthy_seconds: 3599,
    backfill_interval_degraded_seconds: 12,
    backfill_interval_open_seconds: 13,
    backfill_interval_half_open_seconds: 14,
    backfill_interval_unknown_seconds: 16,
    probe_timeout_seconds: 6,
    collect_timeout_seconds: 61,
  }
  Object.assign(fixture.defaults, timing)
  fixture.targets[0].poll_interval_seconds_override = 17
  vi.mocked(apiFetch).mockResolvedValueOnce(fixture)
  const sheet = await openSettings()
  fireEvent.click(
    within(sheet).getByRole('button', { name: 'Edit policy for Channel 1' })
  )
  const policy = await screen.findByRole('dialog', { name: 'Channel 1 的渠道策略' })
  const override = within(policy).getByLabelText('采集间隔（秒）')
  expect(override).toBeValid()
  for (const value of ['9', '10.5', '3601']) {
    fireEvent.change(override, { target: { value } })
    expect(override).toBeInvalid()
  }
  for (const value of ['10', '3600', '19']) {
    fireEvent.change(override, { target: { value } })
    expect(override).toBeValid()
  }
  fireEvent.click(
    within(policy).getByRole('button', { name: 'Back to channels' })
  )
  await waitFor(() => expect(policy).not.toBeInTheDocument())
  fireEvent.mouseDown(within(sheet).getByRole('tab', { name: '高级策略' }), {
    button: 0,
    ctrlKey: false,
  })
  for (const name of ['Probe intervals by health state', 'Execution limits']) {
    fireEvent.click(within(sheet).getByRole('button', { name }))
  }
  expect(within(sheet).getByLabelText('健康数据采集间隔（秒）')).toHaveValue(11)
  expect(within(sheet).getByLabelText('未知探测间隔（秒）')).toHaveValue(16)
  expect(within(sheet).getByLabelText('整轮采集超时（秒，60–900）')).toHaveValue(61)
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(1))
  const [path, options] = settingsWrites()[0]
  expect(path).toBe('/health/settings')
  expect(options?.method).toBe('PUT')
  const payload = JSON.parse(String(options?.body))
  expect(payload.defaults).toMatchObject(timing)
  expect(payload.channels[0].overrides.poll_interval_seconds).toBe(19)
})

it.each([
  ['poll_interval_seconds', 10, 3600],
  ['backfill_interval_healthy_seconds', 10, 3600],
  ['backfill_interval_degraded_seconds', 10, 3600],
  ['backfill_interval_open_seconds', 10, 3600],
  ['backfill_interval_half_open_seconds', 10, 3600],
  ['backfill_interval_unknown_seconds', 10, 3600],
  ['probe_timeout_seconds', 5, 120],
  ['collect_timeout_seconds', 60, 900],
] as const)('checks whole seconds and inclusive bounds for %s', (field, min, max) => {
  const { defaults, targets } = structuredClone(settings)
  // Keep both policy durations valid even at a one-hour polling interval.
  defaults.thresholds.unknown.stale_after_seconds = 7200
  defaults.thresholds.half_open.observation_seconds = 7200
  for (const value of [min, min + 1, max - 1, max]) {
    defaults[field] = value
    expect(healthSettingsSnapshot(defaults, targets).invalidRange).toBe(false)
  }
  for (const value of [min - 1, min + 0.5, max + 1]) {
    defaults[field] = value
    expect(healthSettingsSnapshot(defaults, targets).invalidRange).toBe(true)
  }
})

it('clears hidden selections when filtering and offers bulk monitoring controls', async () => {
  const sheet = await openSettings()
  fireEvent.click(
    within(sheet).getByRole('checkbox', { name: '选择 Channel 1' })
  )
  fireEvent.change(
    within(sheet).getByRole('textbox', { name: 'Search channels' }),
    {
      target: { value: '102' },
    }
  )
  expect(
    within(sheet).queryByText('Channel 1', { exact: true })
  ).not.toBeInTheDocument()
  expect(within(sheet).getByText('Channel 2', { exact: true })).toBeVisible()
  fireEvent.click(
    within(sheet).getByRole('checkbox', { name: '选择 Channel 2' })
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: 'Disable monitoring' })
  )
  expect(
    within(sheet).getByRole('switch', { name: 'Channel 2 监控开关' })
  ).not.toBeChecked()
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() =>
    expect(apiFetch).toHaveBeenCalledWith(
      '/health/settings',
      expect.objectContaining({ method: 'PUT' })
    )
  )
  const call = vi
    .mocked(apiFetch)
    .mock.calls.find(
      ([path, options]) =>
        path === '/health/settings' && options?.method === 'PUT'
    )
  expect(settingsWrites()).toEqual([call])
  expect(JSON.parse(String(call?.[1]?.body)).channels).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ id: 1, enabled: true }),
      expect.objectContaining({ id: 2, enabled: false }),
    ])
  )
})

it('resets threshold overrides without clearing an independently configured collection interval', async () => {
  const sheet = await openSettings()
  fireEvent.click(
    within(sheet).getByRole('button', { name: 'Edit policy for Channel 1' })
  )
  const policy = await screen.findByRole('dialog', {
    name: 'Channel 1 的渠道策略',
  })
  fireEvent.click(
    within(policy).getByRole('switch', { name: 'Override collection interval' })
  )
  fireEvent.change(within(policy).getByLabelText('采集间隔（秒）'), {
    target: { value: '60' },
  })
  fireEvent.click(
    within(policy).getByRole('switch', { name: 'Override health thresholds' })
  )
  expect(within(policy).getByLabelText('保守可用率 ≤ (%)')).toHaveValue(60)
  fireEvent.click(
    within(policy).getByRole('button', { name: 'Reset health thresholds only' })
  )
  expect(within(policy).getByLabelText('采集间隔（秒）')).toHaveValue(60)
  fireEvent.click(
    within(policy).getByRole('button', { name: 'Back to channels' })
  )
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() =>
    expect(apiFetch).toHaveBeenCalledWith(
      '/health/settings',
      expect.objectContaining({ method: 'PUT' })
    )
  )
  const call = vi
    .mocked(apiFetch)
    .mock.calls.find(
      ([path, options]) =>
        path === '/health/settings' && options?.method === 'PUT'
    )
  expect(settingsWrites()).toEqual([call])
  expect(JSON.parse(String(call?.[1]?.body)).channels[0]).toMatchObject({
    threshold_overrides: null,
    overrides: { poll_interval_seconds: 60, backfill_delay_seconds: null },
  })
})

it('loads provider metadata only after confirmation and shows partial failures with a retry action', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  vi.mocked(apiFetch).mockImplementation(async (path, options) =>
    path === '/health/probe-sources'
      ? [
          {
            channel_id: 1,
            channel_name: 'Unavailable supplier',
            groups: [],
            keys: [],
            error: 'provider failure',
          },
        ]
      : fetch(path, options)
  )
  const sheet = await openSettings()
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '探测计划', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: 'Load upstream groups and keys' })
  )
  expect(
    vi
      .mocked(apiFetch)
      .mock.calls.some(([path]) => path === '/health/probe-sources')
  ).toBe(false)
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  expect(
    await screen.findByText('Some upstream sources are unavailable')
  ).toBeVisible()
  expect(
    screen.getByText('Unavailable supplier: provider failure', { exact: true })
  ).toBeVisible()
  expect(
    screen.getByRole('button', { name: 'Reload upstream sources' })
  ).toBeEnabled()
})

it('protects unsaved plan edits and requires explicit confirmation before creating a persistent key', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  vi.mocked(apiFetch).mockImplementation(async (path, options) =>
    path === '/health/probe-keys'
      ? {
          id: 99,
          name: 'Persistent key',
          group_id: 1,
          group_name: 'Standard',
          status: 'active',
        }
      : fetch(path, options)
  )
  const sheet = await openSettings()
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '探测计划', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: '编辑 Shared plan' })
  )
  const plan = await screen.findByRole('dialog', { name: '编辑探测计划' })
  fireEvent.change(within(plan).getByLabelText('Plan name'), {
    target: { value: 'Unsaved plan' },
  })
  fireEvent.keyDown(plan, { key: 'Escape' })
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Keep editing',
    })
  )
  expect(within(plan).getByLabelText('Plan name')).toHaveValue('Unsaved plan')
  fireEvent.click(
    within(plan).getByRole('button', { name: 'Load upstream groups and keys' })
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  fireEvent.change(within(plan).getByLabelText('Provider key budget'), {
    target: { value: '1' },
  })
  await waitFor(() =>
    expect(
      within(plan).getByRole('button', { name: '生成专用 Key' })
    ).toBeEnabled()
  )
  fireEvent.click(within(plan).getByRole('button', { name: '生成专用 Key' }))
  expect(apiFetch).not.toHaveBeenCalledWith(
    '/health/probe-keys',
    expect.anything()
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Create key now',
    })
  )
  expect(await screen.findByText('Keys already created')).toBeVisible()
  expect(
    screen.getByText('Closing this editor does not delete these keys.', {
      exact: false,
    })
  ).toBeVisible()
})

it('loads only the selected provider when editing a plan', async () => {
  const sheet = await openSettings()
  fireEvent.mouseDown(
    within(sheet).getByRole('tab', { name: '探测计划', exact: true }),
    {
      button: 0,
      ctrlKey: false,
    }
  )
  fireEvent.click(
    within(sheet).getByRole('button', { name: '编辑 Shared plan' })
  )
  const plan = await screen.findByRole('dialog', { name: '编辑探测计划' })
  fireEvent.click(
    within(plan).getByRole('button', { name: 'Load upstream groups and keys' })
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  await waitFor(() =>
    expect(apiFetch).toHaveBeenCalledWith(
      '/health/probe-sources?channel_id=1',
      expect.objectContaining({ signal: expect.any(AbortSignal) })
    )
  )
  expect(apiFetch).not.toHaveBeenCalledWith(
    '/health/probe-sources',
    expect.anything()
  )
})

it('shows HTTP failures and retries only group metadata before enabling dedicated key creation', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  let failed = true
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (
      path === '/health/probe-sources?channel_id=1&groups_only=true' &&
      failed
    ) {
      failed = false
      throw Object.assign(new Error('hidden upstream failure'), { status: 503 })
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  fireEvent.click(
    within(sheet).getByRole('combobox', { name: 'Probe plan for Channel 1' })
  )
  fireEvent.click(
    await screen.findByRole('option', { name: '创建当前分组专用 Key' })
  )
  const editor = await screen.findByRole('dialog', { name: '创建专用探测 Key' })
  fireEvent.change(within(editor).getByLabelText('Provider key budget'), {
    target: { value: '1' },
  })
  expect(
    within(editor).getByRole('button', { name: '创建并选中' })
  ).toBeDisabled()
  fireEvent.click(
    within(editor).getByRole('button', { name: 'Load upstream groups' })
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  expect(
    await within(editor).findByText(
      'Upstream sources are temporarily unavailable (HTTP 503). Please retry.'
    )
  ).toBeVisible()
  expect(
    within(editor).getByRole('button', { name: '创建并选中' })
  ).toBeDisabled()
  fireEvent.click(
    within(editor).getByRole('button', { name: 'Reload upstream groups' })
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  await waitFor(() =>
    expect(
      within(editor).getByRole('button', { name: '创建并选中' })
    ).toBeEnabled()
  )
  const reads = vi
    .mocked(apiFetch)
    .mock.calls.filter(([path]) => path.startsWith('/health/probe-sources'))
  expect(reads.map(([path]) => path)).toEqual([
    '/health/probe-sources?channel_id=1&groups_only=true',
    '/health/probe-sources?channel_id=1&groups_only=true',
  ])
  expect(
    vi
      .mocked(apiFetch)
      .mock.calls.some(([, options]) => options?.method === 'POST')
  ).toBe(false)
})

it('shows a newly created probe plan on its channel before opening the selector again and after saving', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  const stored = structuredClone(settings)
  const plan = {
    ...stored.probe_plans[0],
    id: 42,
    name: 'Channel 1 dedicated probe',
    upstream_key_id: 42,
    upstream_key_name: 'Dedicated probe key',
  }
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (path === '/health/probe-plans/dedicated') {
      stored.probe_plans.push(plan)
      return {
        plan,
        key: {
          id: 42,
          name: 'Dedicated probe key',
          group_id: 1,
          group_name: 'Standard',
        },
      }
    }
    if (path === '/health/settings') {
      if (options?.method === 'PUT') {
        const body = JSON.parse(String(options.body))
        stored.targets = stored.targets.map((target) => ({
          ...target,
          probe_plan_id: body.channels.find(
            (item: { id: number }) => item.id === target.id
          ).probe_plan_id,
        }))
        return {}
      }
      return structuredClone(stored)
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  fireEvent.click(
    within(sheet).getByRole('combobox', { name: 'Monitoring filter' })
  )
  fireEvent.click(
    await screen.findByRole('option', { name: 'No probe plan', exact: true })
  )
  const selector = within(sheet).getByRole('combobox', {
    name: 'Probe plan for Channel 1',
  })
  fireEvent.click(selector)
  fireEvent.click(
    await screen.findByRole('option', { name: '创建当前分组专用 Key' })
  )
  const editor = await screen.findByRole('dialog', { name: '创建专用探测 Key' })
  fireEvent.change(within(editor).getByLabelText('Provider key budget'), {
    target: { value: '1' },
  })
  fireEvent.click(
    within(editor).getByRole('button', { name: 'Load upstream groups' })
  )
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', {
      name: 'Load sources',
    })
  )
  await waitFor(() =>
    expect(
      within(editor).getByRole('button', { name: '创建并选中' })
    ).toBeEnabled()
  )
  fireEvent.click(within(editor).getByRole('button', { name: '创建并选中' }))
  await waitFor(() =>
    expect(
      screen.queryByRole('dialog', { name: '创建专用探测 Key' })
    ).not.toBeInTheDocument()
  )
  const dedicated = vi.mocked(apiFetch).mock.calls.find(
    ([path]) => path === '/health/probe-plans/dedicated'
  )
  expect(JSON.parse(String(dedicated?.[1]?.body))).toMatchObject({
    max_output_tokens: 64,
    reasoning_effort: 'auto',
  })
  await waitFor(() =>
    expect(
      within(sheet).getByRole('combobox', { name: 'Probe plan for Channel 1' })
    ).toHaveTextContent(plan.name)
  )
  const channel = within(sheet).getByRole('group', {
    name: 'Channel 1',
    exact: true,
  })
  expect(
    within(channel).getByText('Probe assignment pending save')
  ).toBeVisible()
  expect(
    within(channel).getByText('Probe key: Dedicated probe key')
  ).toBeVisible()
  expect(within(channel).getByText('Business key')).toBeVisible()
  expect(
    within(sheet).getByRole('combobox', { name: 'Probe plan for Channel 2' })
  ).not.toHaveTextContent(plan.name)
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(sheet).not.toBeInTheDocument())
  const write = vi
    .mocked(apiFetch)
    .mock.calls.find(
      ([path, options]) =>
        path === '/health/settings' && options?.method === 'PUT'
    )
  expect(
    JSON.parse(String(write?.[1]?.body)).channels.map(
      (target: { id: number; probe_plan_id: number | null }) => [
        target.id,
        target.probe_plan_id,
      ]
    )
  ).toEqual([
    [1, 42],
    [2, null],
  ])
  fireEvent.click(screen.getByRole('button', { name: '健康配置', exact: true }))
  const reopened = await screen.findByRole('dialog', { name: '健康监控配置' })
  await waitFor(() =>
    expect(
      within(reopened).getByRole('combobox', {
        name: 'Probe plan for Channel 1',
      })
    ).toHaveTextContent(plan.name)
  )
  expect(within(reopened).getByText('Probe assignment saved')).toBeVisible()
  expect(
    within(reopened).queryByText('Probe assignment pending save')
  ).not.toBeInTheDocument()
  fireEvent.click(
    within(reopened).getByRole('combobox', { name: 'Probe plan for Channel 1' })
  )
  fireEvent.click(
    await screen.findByRole('option', { name: '不主动探测', exact: true })
  )
  expect(
    within(reopened).getByRole('combobox', { name: 'Probe plan for Channel 1' })
  ).toHaveTextContent('不主动探测')
  expect(
    within(reopened).getByText('Probe assignment pending save')
  ).toBeVisible()
  fireEvent.click(
    within(reopened).getByRole('button', { name: 'Save settings' })
  )
  await waitFor(() => expect(reopened).not.toBeInTheDocument())
  const cleared = vi
    .mocked(apiFetch)
    .mock.calls.findLast(
      ([path, options]) =>
        path === '/health/settings' && options?.method === 'PUT'
    )
  expect(
    JSON.parse(String(cleared?.[1]?.body)).channels[0].probe_plan_id
  ).toBeNull()
})

it.each([true, false])('saves demand and continuous assignments separately (initial demand %s)', async (demand) => {
  const fixture = structuredClone(settings)
  fixture.demand_probe_available = true
  fixture.probe_plans[0].upstream_key_id = 99
  fixture.probe_keys = [{
    id: 1, upstream_channel_id: 1, upstream_key_id: 99, name: 'Dedicated',
    group_key: 'id:1', group_name: 'Standard', source: 'system', state: 'in_use',
    budget: 2, quota_per_unit: 100, probe_plan_id: 1, created_at: '', updated_at: '',
  }]
  if (demand) {
    fixture.targets[0].demand_probe_plan_id = 1
    fixture.targets[0].demand_probe_group = 'GPT'
  } else {
    fixture.targets[0].probe_plan_id = 1
  }
  vi.mocked(apiFetch).mockResolvedValueOnce(fixture)
  const sheet = await openSettings()
  const toggle = within(sheet).getByRole('switch', { name: 'Channel 1 仅按需补测' })
  expect(toggle).toHaveAttribute('aria-checked', String(demand))
  expect(toggle).toBeEnabled()
  fireEvent.click(toggle)
  expect(settingsWrites()).toHaveLength(0)
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(1))
  const channel = JSON.parse(String(settingsWrites()[0][1]?.body)).channels[0]
  expect(channel).toMatchObject({
    auto_backfill_enabled: false,
    probe_plan_id: demand ? 1 : null,
    demand_probe_plan_id: demand ? null : 1,
    demand_probe_group: demand ? '' : 'GPT',
  })
})

it('applies exactly the previewed settings after confirmation, excluding retired targets', async () => {
  const fixture = structuredClone(settings)
  fixture.targets[0].probe_plan_id = 1
  fixture.targets[0].poll_interval_seconds_override = 60
  fixture.targets[1].retired_at = '2026-01-01T00:00:00Z'
  vi.mocked(apiFetch).mockResolvedValueOnce(fixture)
  const sheet = await openSettings()
  expect(within(sheet).queryByText('Channel 2')).not.toBeInTheDocument()
  expect(within(sheet).queryByRole('switch', { name: 'Channel 1 仅按需补测' })).toBeNull()
  editOpenThreshold(sheet, '65.5')
  vi.mocked(apiFetch).mockResolvedValueOnce({
    changed: 1, pending: 0, open: 1, degraded: 0, unknown: 0, items: [],
  })
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  const confirmation = await screen.findByRole('alertdialog', {
    name: '确认应用健康阈值',
  })
  expect(settingsWrites()).toHaveLength(1)
  const body = settingsWrites()[0][1]?.body
  expect(settingsWrites()[0]).toEqual([
    '/health/settings/preview',
    { method: 'POST', body },
  ])
  const payload = JSON.parse(String(body))
  expect(payload.defaults.thresholds.open.availability_enter).toBe(0.655)
  expect(payload.channels).toEqual([
    {
      id: 1,
      enabled: true,
      probe_plan_id: 1,
      auto_backfill_enabled: false,
      backfill_model: '',
      backfill_api_format: '',
      backfill_probe_group: '',
      strategy_healthy_states: [],
      threshold_overrides: null,
      overrides: {
        backfill_delay_seconds: null,
        stale_after_seconds: null,
        availability_degraded: null,
        availability_open: null,
        ttft_degraded_ms: null,
        poll_interval_seconds: 60,
      },
    },
  ])
  fireEvent.click(within(confirmation).getByRole('button', { name: '应用配置' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(2))
  expect(settingsWrites()[1]).toEqual([
    '/health/settings',
    { method: 'PUT', body },
  ])
})

it('keeps the draft and never writes when pending threshold changes are declined', async () => {
  const sheet = await openSettings()
  editOpenThreshold(sheet, '66')
  vi.mocked(apiFetch).mockResolvedValueOnce({
    changed: 0, pending: 1, open: 0, degraded: 0, unknown: 0, items: [],
  })
  const save = within(sheet).getByRole('button', { name: 'Save settings' })
  fireEvent.click(save)
  const confirmation = await screen.findByRole('alertdialog')
  fireEvent.click(within(confirmation).getByRole('button', { name: '取消' }))
  await waitFor(() => expect(save).toBeEnabled())
  expect(settingsWrites()).toEqual([
    ['/health/settings/preview', expect.objectContaining({ method: 'POST' })],
  ])
  expect(within(sheet).getByLabelText('保守可用率 ≤ (%)')).toHaveValue(66)
})

it('stops before PUT if the automatic preview fails', async () => {
  const sheet = await openSettings()
  editOpenThreshold(sheet, '66')
  vi.mocked(apiFetch).mockRejectedValueOnce(new Error('fixture preview failed'))
  const save = within(sheet).getByRole('button', { name: 'Save settings' })
  fireEvent.click(save)
  await waitFor(() => expect(save).toBeEnabled())
  expect(settingsWrites()).toEqual([
    ['/health/settings/preview', expect.objectContaining({ method: 'POST' })],
  ])
  expect(within(sheet).getByLabelText('保守可用率 ≤ (%)')).toHaveValue(66)
})

it('invalidates the manual preview when the request changes and previews again on save', async () => {
  const sheet = await openSettings()
  editOpenThreshold(sheet, '66')
  fireEvent.click(within(sheet).getByRole('button', { name: '预演阈值影响' }))
  expect(await within(sheet).findByText('阈值预演')).toBeVisible()
  expect(settingsWrites()).toHaveLength(1)
  fireEvent.change(within(sheet).getByLabelText('健康数据采集间隔（秒）'), {
    // The fixture has a 60s half-open observation period (at least two polls).
    target: { value: '20' },
  })
  expect(within(sheet).queryByText('阈值预演')).toBeNull()
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(3))
  const [manual, automatic, saved] = settingsWrites()
  expect(manual[0]).toBe('/health/settings/preview')
  expect(automatic[0]).toBe('/health/settings/preview')
  expect(automatic[1]?.body).not.toBe(manual[1]?.body)
  expect(saved).toEqual([
    '/health/settings',
    { method: 'PUT', body: automatic[1]?.body },
  ])
})

it('accepts positive percentages below one hundredth with the editor open or closed', async () => {
  const sheet = await openSettings()
  editOpenThreshold(sheet, '0.005')
  expect(within(sheet).getByLabelText('保守可用率 ≤ (%)')).toBeValid()
  fireEvent.click(within(sheet).getByRole('button', { name: /Health state thresholds/ }))
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() => expect(settingsWrites()).toHaveLength(2))
  for (const [, init] of settingsWrites()) {
    expect(JSON.parse(String(init?.body)).defaults.thresholds.open.availability_enter)
      .toBeCloseTo(0.00005, 8)
  }
})

it.each([
  ['保守可用率 ≤ (%)', ''],
  ['评估窗口（秒）', '0'],
])('blocks preview and save after an invalid %s is unmounted', async (label, value) => {
  const sheet = await openSettings()
  editOpenThreshold(sheet, '65.5')
  fireEvent.change(within(sheet).getByLabelText(label), { target: { value } })
  expect(within(sheet).getByLabelText(label)).toHaveValue(value === '' ? null : 0)
  fireEvent.click(
    within(sheet).getByRole('button', { name: /Health state thresholds/ })
  )
  await waitFor(() =>
    expect(within(sheet).queryByLabelText('保守可用率 ≤ (%)')).toBeNull()
  )
  fireEvent.click(within(sheet).getByRole('button', { name: '预演阈值影响' }))
  fireEvent.mouseDown(within(sheet).getByRole('tab', { name: '渠道' }), {
    button: 0,
    ctrlKey: false,
  })
  expect(within(sheet).getByRole('tab', { name: '渠道' })).toHaveAttribute(
    'aria-selected',
    'true'
  )
  const save = within(sheet).getByRole('button', { name: 'Save settings' })
  expect(save).toBeEnabled()
  fireEvent.click(save)
  expect(settingsWrites()).toEqual([])
  const alert = within(sheet).getByRole('alert')
  expect(alert).toHaveTextContent('全局默认')
  expect(alert).toHaveTextContent(value === '' ? '保守可用率' : '30–86400')
  fireEvent.click(within(alert).getByRole('button', { name: '定位设置' }))
  expect(await within(sheet).findByLabelText(label)).toHaveValue(value === '' ? null : 0)
})

it('rejects a hidden channel policy with a zero window, then saves valid zeros and inherited timing', async () => {
  const sheet = await openSettings()
  async function editPolicy() {
    fireEvent.click(within(sheet).getByRole('button', { name: 'Edit policy for Channel 1' }))
    return screen.findByRole('dialog', { name: 'Channel 1 的渠道策略' })
  }
  async function closePolicy(dialog: HTMLElement) {
    fireEvent.click(within(dialog).getByRole('button', { name: 'Back to channels' }))
    await waitFor(() => expect(dialog).not.toBeInTheDocument())
  }
  const policy = await editPolicy()
  fireEvent.click(within(policy).getByRole('switch', { name: 'Override health thresholds' }))
  fireEvent.change(within(policy).getByLabelText('评估窗口（秒）'), { target: { value: '0' } })
  await closePolicy(policy)
  const save = within(sheet).getByRole('button', { name: 'Save settings' })
  expect(save).toBeEnabled()
  fireEvent.click(save)
  expect(settingsWrites()).toEqual([])

  const alert = within(sheet).getByRole('alert')
  expect(alert).toHaveTextContent(/Channel 1.*评估窗口.*30–86400/)
  fireEvent.click(within(alert).getByRole('button', { name: '定位设置' }))
  const reopened = await screen.findByRole('dialog', { name: 'Channel 1 的渠道策略' })
  const evaluationWindow = within(reopened).getByLabelText('评估窗口（秒）')
  expect(evaluationWindow).toHaveValue(0)
  fireEvent.change(evaluationWindow, { target: { value: '31' } })
  fireEvent.change(within(reopened).getByLabelText('允许失败数'), { target: { value: '0' } })
  await closePolicy(reopened)
  fireEvent.click(save)
  await waitFor(() => expect(settingsWrites()).toHaveLength(2))
  const [preview, saved] = settingsWrites()
  expect(preview[0]).toBe('/health/settings/preview')
  expect(saved[0]).toBe('/health/settings')
  expect(saved[1]?.body).toBe(preview[1]?.body)
  expect(JSON.parse(String(saved[1]?.body)).channels[0]).toMatchObject({
    threshold_overrides: { evaluation_window_seconds: 31, half_open: { maximum_failures: 0 } },
    overrides: { poll_interval_seconds: null, backfill_delay_seconds: null },
  })
})

it('checks the channel poll interval only for supplied policies and preserves valid zero counters', () => {
  const { defaults, targets } = structuredClone(settings)
  const snapshot = () => healthSettingsSnapshot(defaults, targets)
  const target = targets[0]
  target.poll_interval_seconds_override = 60
  target.threshold_overrides = null
  expect(snapshot().invalidRange).toBe(false)
  const policy = structuredClone(defaults.thresholds)
  target.threshold_overrides = policy
  expect(snapshot().invalidRange).toBe(true)
  expect(snapshot().issue).toMatchObject({
    targetID: target.id,
    section: 'thresholds',
    message: expect.stringMatching(/观察时间.*至少为 120/),
  })
  policy.half_open.observation_seconds = 120
  policy.half_open.maximum_failures = 0
  policy.half_open.open_cooldown_seconds = 0
  policy.open.enter_for_seconds = 0
  policy.degraded.enter_for_seconds = 0
  policy.healthy.recover_for_seconds = 0
  expect(snapshot().invalidRange).toBe(false)
  target.backfill_delay_seconds_override = 0
  expect(snapshot().invalidRange).toBe(true)
  target.backfill_delay_seconds_override = null
  target.poll_interval_seconds_override = 0
  expect(snapshot().invalidRange).toBe(true)
  target.poll_interval_seconds_override = null
  expect(snapshot().invalidRange).toBe(false)
  policy.evaluation_window_seconds = 86400
  expect(snapshot().invalidRange).toBe(false)
  policy.evaluation_window_seconds = 86401
  expect(snapshot().invalidRange).toBe(true)
  target.threshold_overrides = null
  defaults.probe_timeout_seconds = 0
  expect(snapshot().invalidRange).toBe(true)
})

it('keeps drafts open after a failed save and saves percentage thresholds as ratios', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (path === '/health/settings' && options?.method === 'PUT') {
      throw new Error('fixture save failed')
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  editOpenThreshold(sheet, '65.5')
  fireEvent.click(within(sheet).getByRole('button', { name: 'Save settings' }))
  await waitFor(() =>
    expect(apiFetch).toHaveBeenCalledWith(
      '/health/settings',
      expect.objectContaining({ method: 'PUT' })
    )
  )
  const call = vi
    .mocked(apiFetch)
    .mock.calls.find(
      ([path, options]) =>
        path === '/health/settings' && options?.method === 'PUT'
    )
  expect(
    JSON.parse(String(call?.[1]?.body)).defaults.thresholds.open
      .availability_enter
  ).toBe(0.655)
  expect(sheet).toBeVisible()
  expect(within(sheet).getByLabelText('保守可用率 ≤ (%)')).toHaveValue(65.5)
})

it('requires a finite budget and reuses the same creation operation after an uncertain response', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  const requests: Array<Record<string, unknown>> = []
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (path === '/health/probe-keys') {
      requests.push(JSON.parse(String(options?.body)))
      if (requests.length === 1) throw new Error('Creation result needs review')
      return { id: 99, name: '健康探测 · Supplier · Standard · 001', status: 'active', group_id: 1, group_name: 'Standard' }
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  fireEvent.mouseDown(within(sheet).getByRole('tab', { name: '探测计划', exact: true }), { button: 0, ctrlKey: false })
  fireEvent.click(within(sheet).getByRole('button', { name: '编辑 Shared plan' }))
  const plan = await screen.findByRole('dialog', { name: '编辑探测计划' })
  fireEvent.click(within(plan).getByRole('button', { name: 'Load upstream groups and keys' }))
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Load sources' }))
  const create = within(plan).getByRole('button', { name: '生成专用 Key' })
  expect(create).toBeDisabled()
  fireEvent.change(within(plan).getByLabelText('Provider key budget'), { target: { value: '0' } })
  expect(create).toBeDisabled()
  fireEvent.change(within(plan).getByLabelText('Provider key budget'), { target: { value: '2.5' } })
  await waitFor(() => expect(create).toBeEnabled())
  fireEvent.click(create)
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Create key now' }))
  await waitFor(() => expect(requests).toHaveLength(1))
  await waitFor(() => expect(create).toBeEnabled())
  expect(within(plan).getByLabelText('Provider key budget')).toBeDisabled()
  fireEvent.click(create)
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Continue creation' }))
  await screen.findByText('Keys already created')
  expect(requests).toHaveLength(2)
  expect(requests[0]).toEqual(requests[1])
  expect(requests[0]).toMatchObject({ budget: 2.5, operation_id: expect.any(String) })
  expect(requests[0]).not.toHaveProperty('name')
})

it('offers an unused managed key without contacting the supplier or deleting it', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (path === '/health/settings' && !options?.method) {
      return {
        ...structuredClone(settings),
        probe_keys: [{ id: 7, operation_id: 'existing-operation', upstream_channel_id: 1, upstream_key_id: 77, name: '健康探测 · Supplier · Standard · 007', group_key: 'id:1', group_name: 'Standard', source: 'system', state: 'unused', budget: 1, quota_per_unit: 500000 }],
      }
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  fireEvent.mouseDown(within(sheet).getByRole('tab', { name: '探测计划', exact: true }), { button: 0, ctrlKey: false })
  expect(await within(sheet).findByText('健康探测 · Supplier · Standard · 007')).toBeVisible()
  fireEvent.click(within(sheet).getByRole('button', { name: 'Use key 健康探测 · Supplier · Standard · 007' }))
  const editor = await screen.findByRole('dialog', { name: '新建探测计划' })
  expect(within(editor).getByText('健康探测 · Supplier · Standard · 007')).toBeVisible()
  expect(vi.mocked(apiFetch).mock.calls.some(([path]) => path.startsWith('/health/probe-sources'))).toBe(false)
  expect(vi.mocked(apiFetch).mock.calls.some(([, options]) => options?.method === 'DELETE')).toBe(false)
})

it('resumes a prepared key after reopening settings only after confirming provider creation', async () => {
  const fetch = vi.mocked(apiFetch).getMockImplementation()
  if (!fetch) throw new Error('Missing fixture implementation')
  const key = { id: 8, operation_id: 'prepared-operation', upstream_channel_id: 1, upstream_key_id: 0, name: '健康探测 · Supplier · Standard · 008', group_key: 'id:1', group_name: 'Standard', source: 'system', state: 'prepared', budget: 1, quota_per_unit: 500000 }
  vi.mocked(apiFetch).mockImplementation(async (path, options) => {
    if (path === '/health/settings' && !options?.method) return { ...structuredClone(settings), probe_keys: [{ ...key }] }
    if (path === '/health/probe-keys') {
      key.state = 'unused'
      key.upstream_key_id = 88
      return { id: 88, name: key.name, status: 'active', group_id: 1, group_name: 'Standard' }
    }
    return fetch(path, options)
  })
  const sheet = await openSettings()
  fireEvent.keyDown(sheet, { key: 'Escape' })
  await waitFor(() => expect(sheet).not.toBeInTheDocument())
  fireEvent.click(screen.getByRole('button', { name: '健康配置', exact: true }))
  const reopened = await screen.findByRole('dialog', { name: '健康监控配置' })
  await within(reopened).findByText('Channel 1', { exact: true })
  fireEvent.mouseDown(within(reopened).getByRole('tab', { name: '探测计划', exact: true }), { button: 0, ctrlKey: false })
  expect(await within(reopened).findByText('Key not created')).toBeVisible()
  fireEvent.click(within(reopened).getByRole('button', { name: `Continue key ${key.name}` }))
  expect(vi.mocked(apiFetch).mock.calls.some(([path]) => path === '/health/probe-keys')).toBe(false)
  const confirmation = await screen.findByRole('alertdialog')
  expect(within(confirmation).getByText('This creates the reserved provider key with its original finite budget. The operation will not be duplicated.')).toBeVisible()
  fireEvent.click(within(confirmation).getByRole('button', { name: 'Continue creation' }))
  await waitFor(() => expect(apiFetch).toHaveBeenCalledWith('/health/probe-keys', expect.objectContaining({ method: 'POST' })))
  const call = vi.mocked(apiFetch).mock.calls.find(([path]) => path === '/health/probe-keys')
  expect(JSON.parse(String(call?.[1]?.body))).toEqual({ operation_id: 'prepared-operation', channel_id: 1, group_key: 'id:1', budget: 1 })
  expect(await within(reopened).findByText('Key unused')).toBeVisible()
})
