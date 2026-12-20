import { act, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import type { Channel } from '@/lib/api-types'
import { ChannelAPIKeysDialog } from '../channel-api-keys-dialog'

const state = vi.hoisted(() => ({
  read: true,
  write: true,
  native: false,
  partial: false,
  downstreamRead: false,
  mutationAllowed: undefined as boolean | undefined,
  fetch: vi.fn(),
  reveal: vi.fn(),
}))
vi.mock('@/lib/auth-context', () => ({
  useAuth: () => ({
    authProvider: state.native ? 'newapi' : null,
    nativePartialScope: state.partial,
    nativeKeyMutationAllowed: state.mutationAllowed,
    can: (permission: string) => permission === 'channels:credentials:read'
      ? state.read
      : permission === 'downstream:read' ? state.downstreamRead : permission === 'channels:credentials:write' && state.write,
  }),
}))
vi.mock('@/lib/api', () => ({ apiFetch: state.fetch }))

const channel = { id: 7, name: 'supplier', type: 'newapi' } as Channel
function dialog() {
  return <ChannelAPIKeysDialog open onOpenChange={vi.fn()} channel={channel} />
}

beforeEach(() => {
  state.read = true
  state.write = true
  state.native = state.partial = state.downstreamRead = false
  state.mutationAllowed = undefined
  state.reveal.mockReset().mockResolvedValue({ key: 'fixture-revealed' })
  state.fetch.mockReset().mockImplementation(async (path: string) => {
    if (path.endsWith('/groups')) return []
    if (path.endsWith('/reveal')) return state.reveal()
    if (path.includes('/api-keys?')) {
      const legacy = state.write ? {} : { key: 'short' }
      return { items: [{ id: 1, name: 'fixture row', ...legacy, status: 'active', quota: 10 }], total: 1, pages: 1 }
    }
    throw new Error('Unexpected request')
  })
})
afterEach(() => { vi.unstubAllGlobals() })

it.each([
  { reason: 'partial scope', partial: true, downstreamRead: true, mutationAllowed: false },
  { reason: 'missing gateway read', partial: false, downstreamRead: true, mutationAllowed: false },
  { reason: 'legacy partial scope', partial: true, downstreamRead: true, mutationAllowed: undefined },
  { reason: 'legacy missing downstream read', partial: false, downstreamRead: false, mutationAllowed: undefined },
])('keeps reveal and create but hides edit and delete for $reason', async (grants) => {
  Object.assign(state, grants, { native: true })
  render(dialog())
  fireEvent.click(await screen.findByTitle('点击显示完整密钥'))
  expect(await screen.findByDisplayValue('fixture-revealed')).toBeVisible()
  expect(screen.queryByTitle('编辑')).toBeNull()
  expect(screen.queryByTitle('删除')).toBeNull()
  fireEvent.click(screen.getByRole('button', { name: '新建密钥' }))
  expect(screen.getByRole('button', { name: '创建' })).toBeEnabled()
  expect(state.fetch.mock.calls.some(([path]) => path.includes('native-impact'))).toBe(false)
})

it('preserves foreign downstream mutations and drops open editors when impact access changes', async () => {
  state.native = state.partial = true
  state.mutationAllowed = true
  const view = render(dialog())
  fireEvent.click(await screen.findByTitle('编辑'))
  expect(screen.getByRole('button', { name: '保存' })).toBeEnabled()
  state.mutationAllowed = false
  view.rerender(dialog())
  expect(screen.queryByRole('button', { name: '保存' })).toBeNull()
  expect(await screen.findByText('fixture row')).toBeVisible()
  expect(screen.queryByTitle('删除')).toBeNull()
})

it('requires read permission and limits readers to metadata even if the list includes a short key', async () => {
  state.read = false
  const view = render(dialog())
  expect(screen.queryByRole('dialog')).toBeNull()
  expect(state.fetch).not.toHaveBeenCalled()
  state.read = true
  state.write = false
  view.rerender(dialog())
  expect(await screen.findByText('fixture row')).toBeVisible()
  expect(screen.queryByDisplayValue('short')).toBeNull()
  expect(screen.queryByRole('button', { name: '新建密钥' })).toBeNull()
  for (const title of ['点击显示完整密钥', '复制完整密钥', '编辑', '删除']) {
    expect(screen.queryByTitle(title)).toBeNull()
  }
  expect(state.fetch).toHaveBeenCalledTimes(1)
})

it('discards the editor and revealed values when write permission is revoked and regranted', async () => {
  const view = render(dialog())
  fireEvent.click(await screen.findByTitle('点击显示完整密钥'))
  expect(state.fetch).toHaveBeenCalledWith('/channels/7/api-keys/1/reveal', expect.objectContaining({ method: 'POST' }))
  expect(await screen.findByDisplayValue('fixture-revealed')).toBeVisible()
  fireEvent.click(screen.getByTitle('编辑'))
  expect(screen.getByRole('button', { name: '保存' })).toBeVisible()
  state.write = false
  view.rerender(dialog())
  expect(screen.queryByRole('button', { name: '保存' })).toBeNull()
  expect(await screen.findByText('fixture row')).toBeVisible()
  state.write = true
  view.rerender(dialog())
  expect(await screen.findByTitle('点击显示完整密钥')).toHaveValue('—')
  state.read = false
  view.rerender(dialog())
  expect(screen.queryByRole('dialog')).toBeNull()
})

it('does not copy a late reveal after the current write session ends', async () => {
  const writeText = vi.fn().mockResolvedValue(undefined)
  vi.stubGlobal('navigator', Object.create(navigator, { clipboard: { value: { writeText } } }))
  let resolve!: (value: { key: string }) => void
  const pending = new Promise<{ key: string }>(done => { resolve = done })
  state.reveal.mockReturnValueOnce(pending)
  const view = render(dialog())
  fireEvent.click(await screen.findByTitle('复制完整密钥'))
  expect(state.reveal).toHaveBeenCalledTimes(1)
  state.write = false
  view.rerender(dialog())
  await act(async () => { resolve({ key: 'late fixture' }) })
  expect(await screen.findByText('fixture row')).toBeVisible()
  expect(writeText).not.toHaveBeenCalled()
  expect(screen.queryByDisplayValue('late fixture')).toBeNull()
})
