import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import DownstreamPage from '../downstream-page'

const fixture = vi.hoisted(() => ({ native: true, abnormal: false, pricingEdge: false, orphans: false, cleanupError: false, calls: [] as string[], writes: [] as string[], confirm: vi.fn() }))
vi.mock('react-router-dom', () => ({ useSearchParams: () => [new URLSearchParams('tab=bindings'), vi.fn()] }))
vi.mock('@/lib/auth-context', () => ({ useAuth: () => ({ nativePartialScope: false, status: 'authenticated' }) }))
vi.mock('@/components/ui/confirm-dialog', () => ({ useConfirm: () => ({ confirm: fixture.confirm, dialog: null }) }))
vi.mock('@/components/downstream/margin-analytics', () => ({ DownstreamMarginAnalytics: () => null }))
vi.mock('@/components/downstream/native-group-ratio-control', () => ({ NativeGroupRatioControl: () => null, NativeGroupRatioButton: () => null }))
vi.mock('@/components/downstream/native-channel-control', () => ({ NativeChannelControl: () => null }))
vi.mock('@/components/downstream/native-association-control', () => ({ NativeAssociationControl: () => null }))
vi.mock('@/components/downstream/native-relay-key-control', () => ({ NativeRelayKeyControl: () => null }))
vi.mock('@/lib/api', () => ({ apiFetch: vi.fn(async (path: string, options?: RequestInit) => {
  fixture.calls.push(path)
  if (options?.method === 'DELETE') {
    fixture.writes.push(String(options.body))
    if (fixture.cleanupError) throw new Error('Binding changed; refresh before cleanup')
    return { deleted: true, orphan_cleanup: true }
  }
  if (path === '/downstream') return { id: 1, enabled: true, name: 'NewAPI', native_data_enabled: fixture.native, local_writes_ready: !fixture.native, excluded_user_ids: [] }
  if (path === '/downstream/temporary-group-ratios') return []
  if (path === '/downstream/key-options') return { items: [], errors: {} }
  if (path.startsWith('/downstream/channels')) {
    return { items: [{
      id: 107, name: 'AI886-CCMAX', status: 1, models: '', group: 'default', groups: fixture.pricingEdge ? ['free', 'Removed group'] : ['default'], downstream_group_ratios: fixture.pricingEdge ? { free: 0 } : { default: 1 }, priority: 0, weight: 1,
      native_association_status: fixture.abnormal ? 'pending' : 'matched',
      binding: fixture.abnormal ? null : { upstream_channel_id: 8, upstream_key_id: 230, upstream_channel_name: 'ai886', upstream_key_name: 'observed key', upstream_key_group: 'ccmax', upstream_group_description: 'Observed group description', upstream_key_status: 'active', upstream_ratio: 0.6 },
      native_key_diagnostics: fixture.abnormal ? [{ upstream_channel_id: 8, upstream_channel_name: 'ai886', upstream_key_name: 'observed key', upstream_key_status: 'expired', group_name: 'ccmax', group_description: 'Observed group description' }] : [],
    }], orphan_bindings: fixture.orphans ? [{ id: 3, downstream_id: 1, downstream_channel_id: 99, downstream_channel_name: 'Deleted channel', upstream_channel_id: 8, upstream_channel_name: 'ai886', upstream_key_id: 231, upstream_key_name: 'Retained supplier key', cleanup_version: 'expected-binding-version' }] : [] }
  }
  throw new Error(`Unexpected read: ${path}`)
}) }))

beforeEach(() => { fixture.native = true; fixture.abnormal = false; fixture.pricingEdge = false; fixture.orphans = false; fixture.cleanupError = false; fixture.calls = []; fixture.writes = []; fixture.confirm.mockReset().mockResolvedValue(true) })
afterEach(cleanup)

function openPage() {
  render(<DownstreamPage />)
}

it('shows observed status and group description without offering unsupported overrides', async () => {
  openPage()
  const row = await screen.findByRole('row', { name: /AI886-CCMAX/ })
  expect(within(row).getByText('Observed group description')).toBeInTheDocument()
  expect(within(row).getAllByText('启用').length).toBeGreaterThan(0)
  expect(within(row).queryByTitle('设置上游倍率覆写')).not.toBeInTheDocument()
  expect(fixture.calls).not.toContain('/downstream/key-options')
})

it('shows the specific unavailable key status even when no eligible binding exists', async () => {
  fixture.abnormal = true
  openPage()
  const row = await screen.findByRole('row', { name: /AI886-CCMAX/ })
  expect(within(row).getByText('已过期')).toBeInTheDocument()
  expect(within(row).getByText('Observed group description')).toBeInTheDocument()
  expect(within(row).getByText(/ai886 · observed key/)).toBeInTheDocument()
})

it('keeps the supported ratio override entry for standalone installations', async () => {
  fixture.native = false
  openPage()
  const row = await screen.findByRole('row', { name: /AI886-CCMAX/ })
  expect(within(row).getByTitle('设置上游倍率覆写')).toBeInTheDocument()
})

it('retains a free group and diagnoses stale memberships without deleting the business channel', async () => {
  fixture.pricingEdge = true
  openPage()
  expect(await screen.findByText('AI886-CCMAX')).toBeVisible()
  expect(screen.getByText('free', { exact: true })).toBeVisible()
  expect(screen.getByText(/下游倍率 0/)).toBeVisible()
  expect(screen.getByText(/Invalid references: Removed group/)).toBeVisible()
  expect(screen.queryByText('Removed group', { exact: true })).not.toBeInTheDocument()
})

it('cleans an orphan binding with its version while retaining the supplier key', async () => {
  fixture.orphans = true
  openPage()
  const row = (await screen.findByRole('cell', { name: /Deleted channel/ })).closest('tr')
  if (!row) {
    throw new Error('The orphan binding cell must belong to a table row')
  }
  expect(within(row).getByText('Retained supplier key')).toBeVisible()
  fireEvent.click(within(row).getByRole('button', { name: 'Clean orphan binding' }))
  await waitFor(() => expect(fixture.writes).toEqual([JSON.stringify({ expected_version: 'expected-binding-version' })]))
  await waitFor(() => expect(screen.queryByText('Deleted channel')).not.toBeInTheDocument())
  expect(fixture.calls.filter(path => path.includes('/api-keys'))).toEqual([])
  expect(fixture.confirm).toHaveBeenCalledWith(expect.objectContaining({ description: expect.stringContaining('history') }))
})

it('retains the orphan row when cleanup conflicts and does not delete the key', async () => {
  fixture.orphans = true
  fixture.cleanupError = true
  openPage()
  const row = (await screen.findByRole('cell', { name: /Deleted channel/ })).closest('tr')
  if (!row) {
    throw new Error('The orphan binding cell must belong to a table row')
  }
  fireEvent.click(within(row).getByRole('button', { name: 'Clean orphan binding' }))
  await waitFor(() => expect(fixture.writes).toHaveLength(1))
  expect(screen.getByRole('cell', { name: /Deleted channel/ })).toBeVisible()
  expect(fixture.calls.filter(path => path.includes('/api-keys'))).toEqual([])
})

it('does not clean an orphan binding when confirmation is cancelled', async () => {
  fixture.orphans = true
  fixture.confirm.mockResolvedValue(false)
  openPage()
  const row = (await screen.findByRole('cell', { name: /Deleted channel/ })).closest('tr')
  if (!row) {
    throw new Error('The orphan binding cell must belong to a table row')
  }
  fireEvent.click(within(row).getByRole('button', { name: 'Clean orphan binding' }))
  await waitFor(() => expect(fixture.confirm).toHaveBeenCalled())
  expect(fixture.writes).toEqual([])
})
