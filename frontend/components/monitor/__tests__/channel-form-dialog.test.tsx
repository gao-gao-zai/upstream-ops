import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { beforeEach, expect, it, vi } from 'vitest'
import { ChannelFormDialog } from '../channel-form-dialog'
import type { Channel } from '@/lib/api-types'
import { apiFetch } from '@/lib/api'

vi.mock('@/lib/i18n', async () => {
  const { default: i18next } = await import('i18next')
  const instance = i18next.createInstance()
  await instance.init({ lng: 'en', resources: {}, react: { useSuspense: false } })
  return { rechargeI18n: instance }
})
vi.mock('@/lib/api', () => ({ apiFetch: vi.fn(async () => ({})) }))
vi.mock('@/lib/queries', () => ({
  useCaptchaConfigs: () => ({ data: [{ id: 9, name: 'Test provider', type: 'capsolver', enabled: true }] }),
}))
vi.mock('@/lib/refresh-context', () => ({ useTriggerRefresh: () => vi.fn() }))

const channel = {
  id: 4, name: 'supplier', type: 'sub2api', site_url: 'https://management.example.test',
  credential_mode: 'token', relay_urls: ['https://relay.example.test'],
} as Channel

beforeEach(() => vi.mocked(apiFetch).mockReset().mockResolvedValue({}))

function fill(label: string, value: string) {
  fireEvent.change(screen.getByLabelText(label), { target: { value } })
}

async function selectOption(label: string, name: string) {
  fireEvent.keyDown(screen.getByLabelText(label), { key: 'Enter' })
  fireEvent.click(await screen.findByRole('option', { name }))
}

it('creates a password channel with the selected GeeTest challenge and provider', async () => {
  render(<ChannelFormDialog open onOpenChange={vi.fn()} />)
  fill('渠道名', 'supplier')
  fill('站点地址', channel.site_url)
  fill('账号 / 邮箱', 'test-user')
  fill('密码', 'test-password')
  await selectOption('验证码类型', 'GeeTest v4')
  await selectOption('打码 provider', 'Test provider')
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  await waitFor(() => expect(apiFetch).toHaveBeenCalledTimes(1))
  const [path, options] = vi.mocked(apiFetch).mock.calls[0]
  expect(path).toBe('/channels')
  expect(options?.method).toBe('POST')
  expect(JSON.parse(options?.body as string)).toMatchObject({
    type: 'sub2api', captcha_type: 'geetest_v4', turnstile_enabled: true, captcha_config_id: 9,
  })
})

it('saves explicit relay mappings while retaining the management URL and existing credentials', async () => {
  const close = vi.fn()
  render(<ChannelFormDialog open onOpenChange={close} channel={channel} />)
  const urls = screen.getByLabelText('API relay URLs (optional)')
  expect(urls).toHaveValue('https://relay.example.test')
  fireEvent.change(urls, { target: { value: ' https://relay.example.test\nhttps://second.example.test\nhttps://relay.example.test\n' } })
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  await waitFor(() => expect(close).toHaveBeenCalledWith(false))
  expect(apiFetch).toHaveBeenCalledTimes(1)
  const [path, options] = vi.mocked(apiFetch).mock.calls[0]
  expect(path).toBe('/channels/4')
  const body = JSON.parse(options?.body as string)
  expect(body).toMatchObject({ site_url: channel.site_url, relay_urls: ['https://relay.example.test', 'https://second.example.test'] })
  expect(body).not.toHaveProperty('token_credential')
  expect(body).not.toHaveProperty('password')
})

it('removes all relay mappings when the optional field is cleared', async () => {
  render(<ChannelFormDialog open onOpenChange={vi.fn()} channel={channel} />)
  fireEvent.change(screen.getByLabelText('API relay URLs (optional)'), { target: { value: '' } })
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  await waitFor(() => expect(apiFetch).toHaveBeenCalledTimes(1))
  expect(JSON.parse(vi.mocked(apiFetch).mock.calls[0][1]?.body as string).relay_urls).toEqual([])
})

it('rejects more than eight relay URLs before submitting the account', async () => {
  render(<ChannelFormDialog open onOpenChange={vi.fn()} channel={channel} />)
  fireEvent.change(screen.getByLabelText('API relay URLs (optional)'), { target: { value: Array.from({ length: 9 }, (_, i) => `https://relay${i}.example.test`).join('\n') } })
  fireEvent.click(screen.getByRole('button', { name: '保存' }))
  expect(await screen.findByText('At most 8 relay URLs are allowed.')).toBeVisible()
  expect(apiFetch).not.toHaveBeenCalled()
})
