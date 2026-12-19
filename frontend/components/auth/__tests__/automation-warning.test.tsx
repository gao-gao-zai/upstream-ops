import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import StrategyPage from '@/app/strategy-page'
import { AuthGate } from '@/components/auth/auth-gate'
import { AuthProvider } from '@/lib/auth-context'
import { setNativeAuth } from '@/lib/native-auth'

const nativeMe = { username: 'newapi:1', auth_provider: 'newapi', is_super_admin: true, permissions: [] }
const policy = {
  id: 1, version: 3, enabled: true, mode: 'execute', target_margin: 0.2, band_low: 0.15, band_high: 0.25,
  hard_floor: 0.1, max_primary_share: 1, max_raise_pct: 0.5, max_lower_pct: 0.5,
  raise_min_coverage: 0.5, lower_min_coverage: 0.8, daily_max_raise_pct: 0.5, daily_max_lower_pct: 0.5,
  raise_window_minutes: 60, lower_window_minutes: 60, lower_stable_window_minutes: 60, lower_confirmations: 2,
  raise_cooldown_minutes: 60, lower_cooldown_minutes: 60, raise_to_lower_lock_minutes: 60, lower_to_raise_lock_minutes: 60,
  max_consecutive_raises: 2, max_consecutive_lowers: 2, ratio_precision: 4, event_debounce_seconds: 30,
  min_primary_channels: 1, min_revenue: 0, price_gain: 0.5, cooldown_minutes: 60,
  group_target_margins: {}, group_band_lows: {}, group_band_highs: {}, group_price_controls: {}, event_triggers: [], model_exclusions: {},
}
const automation = { available: true, configured: true, enabled: true, can_authorize: true, can_enable: true, enable_body: '{"limits":{}}', disable_body: '{"limits":{}}', current_policy_version: 3 }
const response = (status: number, data: unknown) => new Response(JSON.stringify(data), { status, headers: { 'Content-Type': 'application/json' } })

function setup(options: { routing: boolean | null; pricing: boolean | null; native?: boolean; saveFails?: boolean; checkFails?: boolean }) {
  vi.spyOn(window, 'parent', 'get').mockReturnValue({} as Window)
  const reads: RequestInit[] = []
  const writes: string[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, request: RequestInit = {}) => {
    const path = String(input)
    if (path.endsWith('/auth/me')) return response(200, { data: options.native === false ? { username: 'local', is_super_admin: true } : nativeMe })
    if (request.method === 'PUT' || request.method === 'POST') {
      writes.push(path)
      return options.saveFails ? response(500, { error: 'Save rejected' }) : response(200, { data: policy })
    }
    if (path.endsWith('/strategy/automation-status')) {
      reads.push(request)
      return options.checkFails ? response(503, { error: 'Unavailable' }) : response(200, { data: { routing_enabled: options.routing, pricing_enabled: options.pricing } })
    }
    if (path.endsWith('/strategy/overview')) return response(200, { data: { policy, native_routing_ready: true, native_pricing_allowed: true, native_automation: automation, native_pricing_automation: automation } })
    if (path.includes('/strategy/native-')) return response(200, { data: automation })
    return response(200, { data: [] })
  }))
  const page = render(<AuthProvider><AuthGate><StrategyPage /></AuthGate></AuthProvider>)
  return { reads, writes, page }
}

async function savePolicy() {
  fireEvent.click(await screen.findByRole('button', { name: '策略配置' }))
  fireEvent.click(await screen.findByRole('button', { name: '保存', exact: true }))
}

afterEach(() => { setNativeAuth(false); vi.unstubAllGlobals(); vi.restoreAllMocks() })

it.each([
  { routing: false, pricing: true, missing: ['Automatic routing is disabled or its authorization is no longer valid.'] },
  { routing: true, pricing: false, missing: ['Automatic pricing is disabled or its authorization is no longer valid.'] },
  { routing: false, pricing: false, missing: ['Automatic routing is disabled or its authorization is no longer valid.', 'Automatic pricing is disabled or its authorization is no longer valid.'] },
])('checks fresh state after policy save and names only missing automation: %j', async ({ missing, ...status }) => {
  const { reads, page } = setup(status)
  await screen.findByRole('button', { name: '策略配置' })
  expect(reads).toEqual([])
  await savePolicy()
  const warning = await screen.findByRole('alertdialog', { name: 'Automation is not fully enabled' })
  for (const message of missing) expect(warning).toHaveTextContent(message)
  if (status.routing) expect(warning).not.toHaveTextContent('Automatic routing is disabled')
  if (status.pricing) expect(warning).not.toHaveTextContent('Automatic pricing is disabled')
  await waitFor(() => expect(within(warning).getByRole('button', { name: 'Got it' })).toHaveFocus())
  expect(within(warning).getAllByRole('button')).toHaveLength(1)
  expect(reads).toHaveLength(1)
  expect(reads[0].cache).toBe('no-store')
  fireEvent.click(within(warning).getByRole('button', { name: 'Got it' }))
  page.rerender(<AuthProvider><AuthGate><StrategyPage /></AuthGate></AuthProvider>)
  await waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
  expect(reads).toHaveLength(1)
})

it('does not warn after saving when both server authorizations are effective', async () => {
  const { reads } = setup({ routing: true, pricing: true })
  await savePolicy()
  await waitFor(() => expect(reads).toHaveLength(1))
  expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
})

it.each([{ saveFails: true }, { native: false }])('does not check for rejected saves or local authentication: %j', async (option) => {
  const { writes, reads } = setup({ routing: false, pricing: false, ...option })
  await savePolicy()
  await waitFor(() => expect(writes).toHaveLength(1))
  expect(reads).toEqual([])
  expect(screen.queryByRole('alertdialog', { name: 'Automation is not fully enabled' })).not.toBeInTheDocument()
})

it.each([{ routing: null, pricing: null }, { routing: true, pricing: true, checkFails: true }])('does not turn unknown or failed reads into disabled automation: %j', async (status) => {
  const { reads } = setup(status)
  await savePolicy()
  await waitFor(() => expect(reads).toHaveLength(1))
  expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
})

it.each(['routing', 'pricing'])('checks both statuses after changing %s authorization', async (kind) => {
  const { reads, writes } = setup({ routing: false, pricing: true })
  fireEvent.click(await screen.findByRole('button', { name: kind === 'routing' ? '停用自动路由' : '停用自动调价' }))
  fireEvent.click(await screen.findByRole('button', { name: '确认停用' }))
  expect(await screen.findByRole('alertdialog', { name: 'Automation is not fully enabled' })).toHaveTextContent('Automatic routing is disabled')
  expect(reads).toHaveLength(1)
  expect(writes).toHaveLength(1)
})

it('checks a directly opened native app without requiring the strategy page', async () => {
  const { reads, page } = setup({ routing: false, pricing: true })
  vi.restoreAllMocks()
  page.unmount()
  render(<AuthProvider><AuthGate><div>Dashboard</div></AuthGate></AuthProvider>)
  expect(await screen.findByRole('alertdialog', { name: 'Automation is not fully enabled' })).toHaveTextContent('Automatic routing is disabled')
  expect(reads).toHaveLength(1)
})

it('ignores an old disabled result after a newer change has started its check', async () => {
  setup({ routing: true, pricing: true })
  const initialFetch = globalThis.fetch
  const pending: Array<(result: Response) => void> = []
  vi.stubGlobal('fetch', (input: string | URL | Request, options?: RequestInit) => {
    if (String(input).endsWith('/strategy/automation-status')) return new Promise<Response>((resolve) => { pending.push(resolve) })
    return initialFetch(input, options)
  })
  await savePolicy()
  await waitFor(() => expect(pending).toHaveLength(1))
  await savePolicy()
  await waitFor(() => expect(pending).toHaveLength(2))
  await act(async () => { pending[1](response(200, { data: { routing_enabled: true, pricing_enabled: true } })) })
  await act(async () => { pending[0](response(200, { data: { routing_enabled: false, pricing_enabled: false } })) })
  expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
})


it('does not check after an authorization write fails', async () => {
  const { reads, writes } = setup({ routing: false, pricing: false, saveFails: true })
  fireEvent.click(await screen.findByRole('button', { name: '停用自动路由' }))
  fireEvent.click(await screen.findByRole('button', { name: '确认停用' }))
  await waitFor(() => expect(writes).toHaveLength(1))
  await waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
  expect(reads).toEqual([])
})

it('does not check a directly opened native session without strategy read permission', async () => {
  const { reads, page } = setup({ routing: false, pricing: false })
  const initialFetch = globalThis.fetch
  vi.restoreAllMocks()
  page.unmount()
  vi.stubGlobal('fetch', (input: string | URL | Request, options?: RequestInit) => {
    if (String(input).endsWith('/auth/me')) return Promise.resolve(response(200, { data: { ...nativeMe, is_super_admin: false } }))
    return initialFetch(input, options)
  })
  render(<AuthProvider><AuthGate><div>Dashboard</div></AuthGate></AuthProvider>)
  await screen.findByText('Dashboard')
  expect(reads).toEqual([])
  expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
})
