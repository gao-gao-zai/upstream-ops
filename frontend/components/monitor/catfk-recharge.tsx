import { useEffect, useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { useConfirm } from '@/components/ui/confirm-dialog'
import { RechargeQRCode } from '@/components/monitor/recharge-qr-code'
import { apiFetch } from '@/lib/api'
import { rechargeI18n } from '@/lib/i18n'
import { decimal } from '@/lib/format'
import { useTriggerRefresh } from '@/lib/refresh-context'
import type { Channel } from '@/lib/api-types'

type Product = { goods_key: string; name: string; price: number; extend: { stock_count: number } }
type PaymentQuote = { amount_cents: number; payment_method?: 'AlipayPc' | 'WeixinJspay' }
type Order = { id: string; goods_name: string; goods_key: string; amount_cents: number; payment_method?: string; trade_no: string; state: 'creating' | 'pending' | 'paid' | 'redeeming' | 'completed' | 'uncertain' | 'resolved' }
type PaymentQR = { qr_code: string; expires_at: string; payment_method?: string }
const terminal = (order: Order | null) => !order || order.state === 'completed' || order.state === 'resolved'
const postHeaders = { 'X-Requested-With': 'XMLHttpRequest' }
const pollableStates = ['creating', 'pending', 'paid', 'redeeming']

export function CatfkRecharge({ channel, active }: { channel: Channel; active: boolean }) {
  const { t } = useTranslation(undefined, { i18n: rechargeI18n })
  const refresh = useTriggerRefresh()
  const { confirm, dialog } = useConfirm()
  const [products, setProducts] = useState<Product[]>([])
  const [selected, setSelected] = useState('')
  const [quote, setQuote] = useState<PaymentQuote | null>(null)
  const [order, setOrder] = useState<Order | null>(null)
  const [qr, setQR] = useState<PaymentQR | null>(null)
  const [code, setCode] = useState('')
  const [busy, setBusy] = useState(false)
  const [loaded, setLoaded] = useState(false)
  const [error, setError] = useState('')
  const [reload, setReload] = useState(0)
  const purchase = useRef<{ id: string; goods_key: string; amount_cents: number; payment_method: string } | null>(null)
  const base = `/channels/${channel.id}/catfk`
  const orderID = order?.id
  const orderState = order?.state
  const canPurchase = terminal(order)

  useEffect(() => {
    if (!active) return
    const abort = new AbortController()
    setLoaded(false)
    setError('')
    // Recover the durable order even when the store is temporarily unreachable.
    void Promise.allSettled([
      apiFetch<Product[]>(`${base}/products`, { signal: abort.signal }),
      apiFetch<Order | null>(`${base}/order`, { signal: abort.signal }),
    ]).then(([goods, saved]) => {
      if (abort.signal.aborted) return
      if (goods.status === 'fulfilled') setProducts(goods.value)
      if (saved.status === 'fulfilled') {
        setOrder(saved.value)
        setLoaded(true)
      }
      if (goods.status === 'rejected' || saved.status === 'rejected') setError(t('Could not load Catfk recharge. Try again.'))
    })
    return () => abort.abort()
  }, [active, base, reload, t])

  useEffect(() => {
    setQuote(null)
    if (!active || !selected || !canPurchase) return
    const abort = new AbortController()
    void apiFetch<PaymentQuote>(`${base}/quote?goods_key=${encodeURIComponent(selected)}`, { signal: abort.signal })
      .then((result) => { if (!abort.signal.aborted) setQuote(result) })
      .catch((err: unknown) => {
        if (abort.signal.aborted) return
        setError(err instanceof Error && ['Catfk Alipay QR payment unavailable', 'Catfk supported payment channel unavailable'].includes(err.message)
          ? t('This store has no supported payment channel. Catfk recharge supports Alipay and WeChat.')
          : t('Could not load Catfk recharge. Try again.'))
      })
    return () => abort.abort()
  }, [active, base, selected, canPurchase, reload, t])

  useEffect(() => {
    if (!active || !orderID || !orderState || !pollableStates.includes(orderState)) return
    const abort = new AbortController()
    let timer: ReturnType<typeof setTimeout>
    async function poll() {
      try {
        const result = await apiFetch<Order>(`${base}/orders/${orderID}/poll`, { method: 'POST', headers: postHeaders, signal: abort.signal })
        if (abort.signal.aborted) return
        setOrder(result)
        if (result.state !== 'pending') setQR(null)
        if (result.state === 'completed') refresh()
        if (!pollableStates.includes(result.state)) return
      } catch {
        if (abort.signal.aborted) return
        setError(t('Payment check failed. The existing order is saved.'))
        try {
          const saved = await apiFetch<Order | null>(`${base}/order`, { signal: abort.signal })
          if (!abort.signal.aborted) setOrder(saved)
        } catch { /* Keep the existing purchase locked until status can be read. */ }
      }
      if (!abort.signal.aborted) timer = setTimeout(poll, 3000)
    }
    void poll()
    return () => { abort.abort(); clearTimeout(timer) }
  }, [active, base, orderID, orderState, refresh, t])

  useEffect(() => {
    if (!qr) return
    const timer = setTimeout(() => setQR(null), Math.max(0, Date.parse(qr.expires_at) - Date.now()))
    return () => clearTimeout(timer)
  }, [qr])

  async function loadQR(current: Order) {
    setQR(null)
    setBusy(true)
    setError('')
    try {
      const result = await apiFetch<PaymentQR>(`${base}/orders/${current.id}/qr`, { method: 'POST', headers: postHeaders })
      setQR(result)
    } catch { setError(t('QR unavailable. Refresh this order or check its payment status.')) }
    finally { setBusy(false) }
  }

  async function buy() {
    if (!quote || busy || !loaded || !terminal(order)) return
    setBusy(true)
    setError('')
    // Keep the same ID after a lost response. Reload also recovers the server
    // journal, so a new browser instance cannot silently buy another product.
    purchase.current ??= { id: crypto.randomUUID(), goods_key: selected, amount_cents: quote.amount_cents, payment_method: quote.payment_method ?? 'AlipayPc' }
    try {
      const result = await apiFetch<Order>(`${base}/orders`, { method: 'POST', headers: postHeaders, body: JSON.stringify(purchase.current) })
      setOrder(result)
      purchase.current = null
      if (result.state === 'pending') await loadQR(result)
    } catch {
      setError(t('Purchase failed. Reload the saved order before trying again.'))
      setLoaded(false)
    } finally { setBusy(false) }
  }

  async function recover(action: 'reveal' | 'resolve' | 'close-unpaid') {
    if (!order || busy) return
    if (action !== 'reveal') {
      const options = action === 'close-unpaid' ? {
        title: t('Close unpaid order'),
        description: t('Confirm in Alipay and the store that this order was not paid. This releases the saved order even if payment checks fail. Do not pay the old order after closing it. Any later payment must be handled manually.'),
        confirmLabel: t('Confirm unpaid and close'), cancelLabel: t('Cancel'),
      } : {
        title: t('Mark manually verified'),
        description: t('Check this purchase and upstream redemption manually first. This action clears the block without buying or redeeming again.'),
        confirmLabel: t('Confirm'), cancelLabel: t('Cancel'),
      }
      if (!await confirm(options)) return
    }
    setBusy(true)
    setError('')
    try {
      if (action === 'reveal') {
        const result = await apiFetch<{ code: string }>(`${base}/orders/${order.id}/reveal`, { method: 'POST', headers: postHeaders })
        setCode(result.code)
        setOrder((current) => current ? { ...current, state: 'uncertain' } : current)
      } else {
        const result = await apiFetch<Order>(`${base}/orders/${order.id}/resolve`, { method: 'POST', headers: postHeaders, body: JSON.stringify({ confirmed: true, confirmed_unpaid: action === 'close-unpaid' }) })
        setOrder(result)
        setQR(null)
        setCode('')
        setError('')
        refresh()
      }
    } catch { setError(t('Manual recovery failed. Verify the existing purchase before proceeding.')) }
    finally { setBusy(false) }
  }

  const uncertain = order && ['creating', 'uncertain', 'redeeming', 'paid'].includes(order.state)
  return <div className="space-y-4">
    <p className="text-sm text-muted-foreground">{t('Choose a recharge card, pay with Alipay or WeChat, then redeem it automatically to this upstream account.')}</p>
    {order ? <div className="space-y-2 rounded-lg border p-3 text-sm" aria-live="polite">
      <p className="break-words">{order.goods_name} · {decimal(order.amount_cents / 100, 2)} CNY</p>
      <p className="break-all">{t('Order number')}: {order.trade_no || order.id}</p>
      {order.state === 'completed' ? <p>{t('Recharge completed. Upstream balance refreshed.')}</p> : null}
      {order.state === 'resolved' ? <p>{t('Purchase manually verified.')}</p> : null}
      {order.state === 'paid' || order.state === 'redeeming' ? <p>{t('Payment received. Waiting for delivery or upstream redemption.')}</p> : null}
      {order.state === 'creating' ? <p>{t('Purchase is being created. Do not place another order.')}</p> : null}
      {order.state === 'pending' ? <>
        {qr ? <div className="flex flex-col items-center gap-2">
          <RechargeQRCode value={qr.qr_code} label={qr.payment_method === 'WeixinJspay' ? t('WeChat cashier QR code') : t('Alipay payment QR code')} />
          <p>{qr.payment_method === 'WeixinJspay'
            ? t('Scan with WeChat to open the Catfk cashier. After payment, this order will be redeemed automatically.')
            : t('Scan with Alipay. Payment and redemption status update automatically.')}</p>
        </div> : <p>{t('Awaiting payment. Refresh the QR code if it expires.')}</p>}
        <Button variant="outline" disabled={busy} onClick={() => void loadQR(order)}>{t('Refresh payment QR')}</Button>
        <Button variant="outline" disabled={busy} onClick={() => void recover('close-unpaid')}>{t('Close unpaid order')}</Button>
      </> : null}
      {uncertain ? <>
        {order.state === 'uncertain' ? <p>{t('The purchase or redemption result is uncertain. Verify this order manually; automatic retries are paused.')}</p> : null}
        <div className="flex flex-wrap gap-2">
          <Button variant="outline" disabled={busy} onClick={() => void recover('reveal')}>{t('Reveal delivered code')}</Button>
          <Button variant="outline" disabled={busy} onClick={() => void recover('resolve')}>{t('Mark manually verified')}</Button>
        </div>
        {code ? <div className="space-y-1"><Label htmlFor="catfk-recovery-code">{t('Delivered code')}</Label><Input id="catfk-recovery-code" value={code} readOnly /></div> : null}
      </> : null}
    </div> : null}
    {terminal(order) ? <div className="space-y-3">
      <div className="grid max-h-56 gap-2 overflow-y-auto">
        {products.map((product) => <Button key={product.goods_key} variant={selected === product.goods_key ? 'default' : 'outline'} className="h-auto justify-between gap-3 whitespace-normal text-left" disabled={busy || product.extend.stock_count <= 0} onClick={() => { purchase.current = null; if (selected !== product.goods_key) setQuote(null); setSelected(product.goods_key); setError('') }}>
          <span>{product.name}</span><span className="shrink-0">{decimal(product.price, 2)} CNY</span>
        </Button>)}
      </div>
      {products.length === 0 ? <p className="text-sm">{t('No recharge cards available.')}</p> : null}
      {quote != null ? <p className="text-sm">{t('Total payable')}: {decimal(quote.amount_cents / 100, 2)} CNY · {quote.payment_method === 'WeixinJspay' ? t('WeChat') : t('Alipay')}</p> : null}
      <Button disabled={!selected || quote == null || busy || !loaded} onClick={() => void buy()}>{t('Buy recharge card')}</Button>
    </div> : null}
    {error ? <p className="text-sm text-destructive" role="alert">{error}</p> : null}
    <Button variant="outline" disabled={busy} onClick={() => { setQR(null); setCode(''); setReload((value) => value + 1) }}>{t('Reload saved order')}</Button>
    {dialog}
  </div>
}
