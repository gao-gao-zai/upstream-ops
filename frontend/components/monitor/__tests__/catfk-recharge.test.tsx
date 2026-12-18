import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { CatfkRecharge } from '../catfk-recharge'
import { ChannelRechargeDialog } from '../channel-recharge-dialog'
import type { Channel } from '@/lib/api-types'

type TestOrder = { id: string; goods_name: string; trade_no: string; amount_cents: number; state: string; payment_method?: string }
const fixture = vi.hoisted(() => ({ saved: null as TestOrder | null, poll: null as TestOrder | null, pollFails: false, resolveFails: false, quoteError: '', paymentMethod: 'AlipayPc', qrTTL: 90_000, calls: [] as Array<{ path: string; options?: RequestInit }>, refresh: vi.fn() }))
vi.mock('@/lib/i18n', async () => {
  const { default: i18next } = await import('i18next')
  const instance = i18next.createInstance()
  void instance.init({ lng: 'en', fallbackLng: 'en', resources: {}, react: { useSuspense: false } })
  return { rechargeI18n: instance }
})
vi.mock('@/lib/refresh-context', () => ({ useTriggerRefresh: () => fixture.refresh }))
vi.mock('../recharge-qr-code', () => ({ RechargeQRCode: ({ label, value }: { label: string; value: string }) => <div role="img" aria-label={label} data-qr={value} /> }))
vi.mock('@/lib/api', () => ({
  apiFetch: vi.fn(async (path: string, options?: RequestInit) => {
    fixture.calls.push({ path, options })
    if (path.endsWith('/recharge-info')) throw new Error('no upstream payment methods')
    if (path.endsWith('/products')) return [{ goods_key: 'card50', name: '50 CNY recharge', price: 50, extend: { stock_count: 9 } }]
    if (path.includes('/quote?')) {
      if (fixture.quoteError) throw new Error(fixture.quoteError)
      return { amount_cents: 5090, payment_method: fixture.paymentMethod }
    }
    if (path.endsWith('/order')) return fixture.saved
    if (path.endsWith('/orders')) return { id: 'saved-purchase', goods_name: '50 CNY recharge', goods_key: 'card50', trade_no: 'CATTEST', amount_cents: 5090, state: 'pending' }
    if (path.endsWith('/qr')) return { qr_code: fixture.paymentMethod === 'WeixinJspay' ? 'https://catfk.com/shopApi/Pay/payment?trade_no=CATTEST' : 'https://qr.alipay.com/synthetic', expires_at: new Date(Date.now() + fixture.qrTTL).toISOString(), payment_method: fixture.paymentMethod }
    if (path.endsWith('/resolve')) {
      if (fixture.resolveFails) throw new Error('verification failed')
      return { ...fixture.saved, state: 'resolved' }
    }
    if (path.endsWith('/poll')) {
      if (fixture.pollFails) throw new Error('merchant query unavailable')
      return fixture.poll ?? { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5090, state: 'pending' }
    }
    throw new Error(`unexpected API path ${path}`)
  }),
}))

const channel = { id: 7, name: 'upstream', type: 'newapi', catfk_url: 'https://catfk.com/shop/STORE/CATEGORY' } as Channel

beforeEach(() => { fixture.calls = []; fixture.saved = null; fixture.poll = null; fixture.pollFails = false; fixture.resolveFails = false; fixture.quoteError = ''; fixture.paymentMethod = 'AlipayPc'; fixture.qrTTL = 90_000; fixture.refresh.mockClear() })
afterEach(() => vi.useRealTimers())

it('explains missing supported payment channels while preserving a completed order and blocking purchases', async () => {
  fixture.saved = { id: 'old-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'completed' }
  fixture.quoteError = 'Catfk supported payment channel unavailable'
  render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: /50 CNY recharge/ }))
  expect(await screen.findByRole('alert')).toHaveTextContent('This store has no supported payment channel. Catfk recharge supports Alipay and WeChat.')
  expect(screen.getByText('Recharge completed. Upstream balance refreshed.')).toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Buy recharge card' })).toBeDisabled()
  expect(fixture.calls.every(({ options }) => options?.method !== 'POST')).toBe(true)
})

it('shows the quoted WeChat method and opens the saved merchant cashier through a QR', async () => {
  fixture.paymentMethod = 'WeixinJspay'
  const open = vi.spyOn(window, 'open')
  render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: /50 CNY recharge/ }))
  const buy = screen.getByRole('button', { name: 'Buy recharge card' })
  await waitFor(() => expect(buy).not.toBeDisabled())
  expect(screen.getByText(/CNY · WeChat/)).toBeInTheDocument()
  fireEvent.click(buy)
  expect(await screen.findByRole('img', { name: 'WeChat cashier QR code' })).toHaveAttribute('data-qr', 'https://catfk.com/shopApi/Pay/payment?trade_no=CATTEST')
  expect(screen.getByText('Scan with WeChat to open the Catfk cashier. After payment, this order will be redeemed automatically.')).toBeInTheDocument()
  const creates = fixture.calls.filter(({ path }) => path.endsWith('/orders'))
  expect(creates).toHaveLength(1)
  expect(JSON.parse(creates[0].options?.body as string)).toMatchObject({ payment_method: 'WeixinJspay', amount_cents: 5090 })
  expect(open).not.toHaveBeenCalled()
})

it('keeps unexpected quote errors private and purchasing blocked', async () => {
  fixture.quoteError = 'unexpected merchant response with private details'
  render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: /50 CNY recharge/ }))
  expect(await screen.findByRole('alert')).toHaveTextContent('Could not load Catfk recharge. Try again.')
  expect(screen.queryByText(/private details/)).not.toBeInTheDocument()
  expect(screen.getByRole('button', { name: 'Buy recharge card' })).toBeDisabled()
  expect(fixture.calls.every(({ options }) => options?.method !== 'POST')).toBe(true)
})

it('uses the merchant quote, blocks duplicate clicks and displays a QR without opening a window', async () => {
  const open = vi.spyOn(window, 'open')
  render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: /50 CNY recharge/ }))
  const buy = screen.getByRole('button', { name: 'Buy recharge card' })
  await waitFor(() => expect(buy).not.toBeDisabled())
  fireEvent.click(buy)
  fireEvent.click(buy)
  expect(await screen.findByRole('img', { name: 'Alipay payment QR code' })).toHaveAttribute('data-qr', 'https://qr.alipay.com/synthetic')
  const creates = fixture.calls.filter(({ path }) => path.endsWith('/orders'))
  expect(creates).toHaveLength(1)
  expect(JSON.parse(creates[0].options?.body as string)).toMatchObject({ goods_key: 'card50', amount_cents: 5090 })
  expect(creates[0].options?.headers).toMatchObject({ 'X-Requested-With': 'XMLHttpRequest' })
  expect(open).not.toHaveBeenCalled()
})

it('recovers an existing purchase and refreshes its QR without creating another order', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'pending' }
  const view = render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: 'Refresh payment QR' }))
  await screen.findByRole('img', { name: 'Alipay payment QR code' })
  expect(fixture.calls.filter(({ path }) => path.endsWith('/orders'))).toHaveLength(0)
  expect(fixture.calls.some(({ path }) => path.endsWith('/saved-purchase/qr'))).toBe(true)
  const polls = fixture.calls.filter(({ path }) => path.endsWith('/poll')).length
  view.rerender(<CatfkRecharge channel={channel} active={false} />)
  vi.useFakeTimers()
  await act(() => vi.advanceTimersByTimeAsync(10_000))
  expect(fixture.calls.filter(({ path }) => path.endsWith('/poll'))).toHaveLength(polls)
})

it('refreshes upstream data after confirmed redemption and stops polling', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'pending' }
  fixture.poll = { ...fixture.saved, state: 'completed' }
  render(<CatfkRecharge channel={channel} active />)
  expect(await screen.findByText('Recharge completed. Upstream balance refreshed.')).toBeInTheDocument()
  expect(fixture.refresh).toHaveBeenCalledTimes(1)
  expect(fixture.calls.filter(({ path }) => path.endsWith('/orders'))).toHaveLength(0)
})

it('hides an expired QR and refreshes the same merchant order', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'pending' }
  fixture.qrTTL = 1000
  render(<CatfkRecharge channel={channel} active />)
  const refreshQR = await screen.findByRole('button', { name: 'Refresh payment QR' })
  vi.useFakeTimers()
  await act(async () => { fireEvent.click(refreshQR) })
  expect(screen.getByRole('img', { name: 'Alipay payment QR code' })).toBeInTheDocument()
  await act(() => vi.advanceTimersByTimeAsync(1001))
  expect(screen.queryByRole('img', { name: 'Alipay payment QR code' })).not.toBeInTheDocument()
  await act(async () => { fireEvent.click(refreshQR) })
  expect(fixture.calls.filter(({ path }) => path.endsWith('/saved-purchase/qr'))).toHaveLength(2)
  expect(fixture.calls.filter(({ path }) => path.endsWith('/orders'))).toHaveLength(0)
})

it('keeps the Catfk entry usable when native recharge information fails', async () => {
  render(<ChannelRechargeDialog channel={channel} open onOpenChange={vi.fn()} />)
  expect(await screen.findByRole('button', { name: /50 CNY recharge/ })).toBeInTheDocument()
  expect(screen.getByRole('tab', { name: 'Catfk recharge' })).toHaveAttribute('data-state', 'active')
})

it('does not offer a new purchase or automatic redemption for an uncertain order', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'uncertain' }
  render(<CatfkRecharge channel={channel} active />)
  await screen.findByText('The purchase or redemption result is uncertain. Verify this order manually; automatic retries are paused.')
  expect(screen.queryByRole('button', { name: 'Buy recharge card' })).not.toBeInTheDocument()
  expect(fixture.calls.filter(({ path }) => path.endsWith('/poll'))).toHaveLength(0)
})

it('requires explicit unpaid confirmation to release an old order when merchant polling fails', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'pending' }
  fixture.pollFails = true
  render(<CatfkRecharge channel={channel} active />)
  await screen.findByRole('alert')
  fireEvent.click(screen.getByRole('button', { name: 'Close unpaid order' }))
  expect(await screen.findByRole('alertdialog')).toHaveTextContent('Do not pay the old order after closing it.')
  fireEvent.click(screen.getByRole('button', { name: 'Cancel' }))
  expect(fixture.calls.filter(({ path }) => path.endsWith('/resolve'))).toHaveLength(0)
  expect(screen.queryByRole('button', { name: 'Buy recharge card' })).not.toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: 'Close unpaid order' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Confirm unpaid and close' }))
  await screen.findByRole('button', { name: 'Buy recharge card' })
  expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  const resolution = fixture.calls.find(({ path }) => path.endsWith('/resolve'))
  expect(JSON.parse(resolution?.options?.body as string)).toEqual({ confirmed: true, confirmed_unpaid: true })
  expect(fixture.calls.filter(({ path }) => path.endsWith('/orders'))).toHaveLength(0)
})

it('keeps purchasing blocked when closing the unpaid order fails', async () => {
  fixture.saved = { id: 'saved-purchase', goods_name: '50 CNY recharge', trade_no: 'CATTEST', amount_cents: 5000, state: 'pending' }
  fixture.resolveFails = true
  render(<CatfkRecharge channel={channel} active />)
  fireEvent.click(await screen.findByRole('button', { name: 'Close unpaid order' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Confirm unpaid and close' }))
  expect(await screen.findByRole('alert')).toHaveTextContent('Manual recovery failed.')
  expect(screen.queryByRole('button', { name: 'Buy recharge card' })).not.toBeInTheDocument()
})
