import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { AddChannelProvider } from '@/lib/add-channel-context'
import { setStepUpPrompter } from '@/lib/api'
import type { Channel } from '@/lib/api-types'
import { ChannelCards } from '../channel-cards'
import { DockBar } from '../dock-bar'

const state = vi.hoisted(() => ({
  manage: true,
  partial: false,
  channels: [] as Channel[],
  pages: 1,
  loadingPage: null as number | null,
  refresh: vi.fn(),
}))

vi.mock('@/lib/auth-context', () => ({
  useAuth: () => ({
    can: (perm: string) => state.manage && perm === 'channels:manage',
    nativePartialScope: state.partial,
  }),
}))
vi.mock('@/lib/queries', () => ({
  useChannels: () => ({ data: state.channels, loading: false }),
  useChannelsPage: (page: number) => page === state.loadingPage
    ? { data: null, loading: true }
    : {
        data: { items: state.channels, total: (state.pages - 1) * 9 + state.channels.length, pages: state.pages },
        loading: false,
      },
  useSystemConfig: () => ({}),
  useRateGroups: () => ({ data: [], loading: false }),
  useCaptchaConfigs: () => ({ data: [] }),
}))
vi.mock('@/lib/refresh-context', () => ({ useTriggerRefresh: () => state.refresh }))
vi.mock('../channel-recharge-dialog', () => ({ ChannelRechargeDialog: () => null }))
vi.mock('../channel-redeem-dialog', () => ({ ChannelRedeemDialog: () => null }))
vi.mock('../channel-api-keys-dialog', () => ({ ChannelAPIKeysDialog: () => null }))
vi.mock('../channel-subscription-usage-dialog', () => ({ ChannelSubscriptionUsageMetricTiles: () => null }))

const channel = {
  id: 8, name: 'supplier', type: 'newapi', site_url: 'https://example.test',
  credential_mode: 'token', user_id: '17', monitor_enabled: true,
} as Channel

const request = vi.fn<typeof fetch>()

beforeEach(() => {
  state.manage = true
  state.partial = false
  state.channels = []
  state.pages = 1
  state.loadingPage = null
  vi.stubGlobal('fetch', request.mockReset())
})

afterEach(() => {
  setStepUpPrompter(null)
  vi.unstubAllGlobals()
})

function Entries() {
  return (
    <MemoryRouter>
      <AddChannelProvider>
        <ChannelCards />
        <DockBar />
      </AddChannelProvider>
    </MemoryRouter>
  )
}

it('opens one clean create form from the empty state, toolbar and Dock', () => {
  render(<Entries />)
  for (const name of ['添加第一个渠道', '新增', '添加渠道']) {
    fireEvent.click(screen.getByRole('button', { name }))
    expect(screen.getByRole('dialog', { name: '新增渠道' })).toBeVisible()
    expect(screen.getByLabelText('密码')).toHaveValue('')
    fireEvent.change(screen.getByLabelText('密码'), { target: { value: 'discard' } })
    fireEvent.click(screen.getByRole('button', { name: '取消' }))
    expect(screen.queryByRole('dialog')).toBeNull()
  }
  expect(request).not.toHaveBeenCalled()
})

it('edits the selected card through the existing step-up prompt and retries exactly once', async () => {
  state.channels = [channel]
  const prompt = vi.fn(async () => true)
  setStepUpPrompter(prompt)
  request
    .mockResolvedValueOnce(Response.json({ code: 'step_up_required', required: 'channels:manage' }, { status: 403 }))
    .mockResolvedValueOnce(Response.json({ data: channel }))
  render(<Entries />)
  fireEvent.click(screen.getByRole('button', { name: '编辑' }))
  expect(screen.getByRole('dialog', { name: '编辑渠道' })).toBeVisible()
  expect(screen.getByLabelText('渠道名')).toHaveValue('supplier')
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  await waitFor(() => expect(state.refresh).toHaveBeenCalledTimes(1))
  expect(prompt).toHaveBeenCalledWith({ required: 'channels:manage' })
  expect(request).toHaveBeenCalledTimes(2)
  for (const [url, init] of request.mock.calls) {
    expect(url).toMatch(/\/api\/channels\/8$/)
    expect(init?.method).toBe('PUT')
    expect(init?.body).toEqual(request.mock.calls[0][1]?.body)
  }
  expect(screen.queryByRole('dialog')).toBeNull()
})

it.each([
  { manage: false, partial: false },
  { manage: true, partial: true },
])('hides configuration entries for manage=$manage, partial=$partial', async ({ manage, partial }) => {
  state.manage = manage
  state.partial = partial
  const view = render(<Entries />)
  expect(screen.queryByRole('button', { name: /添加第一个渠道|新增|添加渠道/ })).toBeNull()
  state.channels = [channel]
  view.rerender(<Entries />)
  expect(screen.queryByRole('button', { name: '编辑' })).toBeNull()
  if (manage) {
    expect(screen.getByRole('button', { name: '暂停监控' })).toBeEnabled()
    fireEvent.keyDown(screen.getByRole('button', { name: '更多' }), { key: 'Enter' })
    expect(await screen.findByRole('menuitem', { name: '清空登录信息' })).toBeVisible()
    expect(screen.queryByRole('menuitem', { name: '删除' })).toBeNull()
  } else {
    expect(screen.queryByRole('button', { name: /暂停监控|更多/ })).toBeNull()
  }
  expect(request).not.toHaveBeenCalled()
})

it('discards the active editor when channel scope is reduced', () => {
  state.channels = [channel]
  const view = render(<Entries />)
  fireEvent.click(screen.getByRole('button', { name: '编辑' }))
  expect(screen.getByRole('dialog')).toBeVisible()
  state.partial = true
  view.rerender(<Entries />)
  expect(screen.queryByRole('dialog')).toBeNull()
  state.partial = false
  view.rerender(<Entries />)
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(request).not.toHaveBeenCalled()
})

it('keeps a pending page and clamps it only after the result confirms fewer pages', () => {
  state.channels = [channel]
  state.pages = 2
  state.loadingPage = 2
  const view = render(<Entries />)
  fireEvent.click(screen.getByRole('button', { name: '下一页' }))
  expect(screen.getByText('加载中…')).toBeVisible()
  state.loadingPage = null
  view.rerender(<Entries />)
  expect(screen.getByText('显示 10-10 / 10 个渠道')).toBeVisible()

  state.pages = 1
  view.rerender(<Entries />)
  state.pages = 2
  view.rerender(<Entries />)
  expect(screen.getByRole('button', { name: '上一页' })).toBeDisabled()
})
