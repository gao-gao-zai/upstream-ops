import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import HealthPage from '../health-page'

vi.mock('@/lib/i18n', async () => {
  const { default: i18next } = await import('i18next')
  const instance = i18next.createInstance()
  await instance.init({ lng: 'en', fallbackLng: 'en', resources: {}, react: { useSuspense: false } })
  return { rechargeI18n: instance }
})
vi.mock('@/lib/auth-context', () => ({ useAuth: () => ({ nativePartialScope: true }) }))
vi.mock('@/components/ui/confirm-dialog', () => ({ useConfirm: () => ({ confirm: vi.fn(), dialog: null }) }))
vi.mock('@/lib/queries', () => {
  const metrics = { request_count: 0, failure_count: 0, ignored_error_count: 0, downstream_count: 0, upstream_count: 0 }
  const channel = (id: number, name: string, groups: string[], extra = {}) => ({
    target: { id, name, downstream_channel_id: id }, downstream_groups: groups,
    state: 'unknown', metrics, downstream_failure_matched: 0, ...extra,
  })
  const group = { state: 'unknown', trend: [], metrics: {}, channel_count: 0 }
  const overview = {
    data: {
      start: '2026-10-10T00:00:00Z', end: '2026-10-10T01:00:00Z', channels: [
        channel(1, 'Current channel', ['Current group']),
        channel(2, 'Invalid-only channel', ['Removed group']),
        channel(3, 'Mixed channel', ['Current group', 'Removed group']),
        channel(4, 'Retired channel', ['Current group'], { target: { id: 4, name: 'Retired channel', downstream_channel_id: 4, retired_at: '2026-10-09T00:00:00Z' } }),
        channel(5, 'Missing channel', ['Current group'], { missing_from_inventory: true }),
      ],
      groups: [{ ...group, key: 'downstream:Current group', name: 'Current group', metrics: { request_count: 99, success_count: 99, failure_count: 0, ignored_error_count: 0 }, request_metrics: { request_count: 2, success_count: 1, failure_count: 0, unknown_count: 1, ignored_error_count: 0, availability: 1 } }],
      invalid_groups: [{ ...group, key: 'downstream:Removed group', name: 'Removed group', missing_configuration: true }],
    },
    refetch: vi.fn(), loading: false, error: null,
  }
  return { useHealthOverview: () => overview, useHealthObservations: vi.fn(), useHealthTransitions: vi.fn(), useHealthTrend: vi.fn() }
})

afterEach(cleanup)

it('hides invalid group references by default and allows inspecting them explicitly', async () => {
  render(<HealthPage />)
  expect(screen.getByRole('heading', { name: 'Current group' })).toBeInTheDocument()
  expect(screen.queryByRole('heading', { name: 'Removed group' })).not.toBeInTheDocument()
  const toggle = await screen.findByRole('checkbox', { name: /Show invalid references/ })
  fireEvent.click(toggle)
  expect(screen.getByRole('heading', { name: 'Removed group' })).toBeInTheDocument()
  expect(screen.getAllByText('Invalid reference').length).toBeGreaterThan(0)
  fireEvent.click(toggle)
  expect(screen.queryByRole('heading', { name: 'Removed group' })).not.toBeInTheDocument()
  expect(screen.getByRole('heading', { name: 'Current group' })).toBeInTheDocument()
})

it('applies invalid-reference filtering to current channel rows while retaining mixed memberships', async () => {
  render(<HealthPage />)
  expect(screen.getByText('Current channel')).toBeVisible()
  expect(screen.getByText('Mixed channel')).toBeVisible()
  expect(screen.queryByText('Invalid-only channel')).not.toBeInTheDocument()
  expect(screen.queryByText('Retired channel')).not.toBeInTheDocument()
  expect(screen.queryByText('Missing channel')).not.toBeInTheDocument()
  fireEvent.click(await screen.findByRole('checkbox', { name: /Show invalid references/ }))
  expect(screen.getByText('Invalid-only channel')).toBeVisible()
  expect(screen.queryByText('Retired channel')).not.toBeInTheDocument()
  expect(screen.queryByText('Missing channel')).not.toBeInTheDocument()
})

it('keeps deleted channel history available through the explicit history scope', async () => {
  render(<HealthPage />)
  fireEvent.click(screen.getAllByRole('combobox')[0])
  fireEvent.click(await screen.findByRole('option', { name: '历史渠道' }))
  expect(screen.getByText('Retired channel')).toBeVisible()
  expect(screen.getByText('Missing channel')).toBeVisible()
  expect(screen.queryByText('Current channel')).not.toBeInTheDocument()
  expect(screen.queryByText('Mixed channel')).not.toBeInTheDocument()
})

it('uses real request metrics and displays unknown outcomes instead of substituting probe samples', () => {
  render(<HealthPage />)
  expect(screen.getByText('2 / 0')).toBeVisible()
  expect(screen.getByText(/Unknown outcome 1/)).toBeVisible()
  expect(screen.queryByText('99 / 0')).not.toBeInTheDocument()
})
