import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { NativeGroupRatioControl } from '../../components/downstream/native-group-ratio-control'
import { NativeAssociationControl } from '../../components/downstream/native-association-control'
import { NativeRelayKeyControl } from '../../components/downstream/native-relay-key-control'
import { ChannelAPIKeysDialog } from '../../components/monitor/channel-api-keys-dialog'
import DownstreamPage from '../../app/downstream-page'
import EventsPage from '../../app/events-page'
import StrategyPage from '../../app/strategy-page'
import { AuthGate } from '../../components/auth/auth-gate'
import { apiFetch } from '../api'
import type { TemporaryGroupRatio, NativeControlResult } from '../api-types'
import { AuthProvider, useAuth } from '../auth-context'
import { rechargeI18n } from '../i18n'
import { setNativeAuth } from '../native-auth'
import { executeNativeRouting } from '../native-strategy'
import { syncChannelStream } from '../sync-stream'

const routeFixture = vi.hoisted(() => ({ tab: 'settings' }))
vi.mock('react-router-dom', () => ({
  useSearchParams: () => [
    new URLSearchParams(`tab=${routeFixture.tab}`),
    vi.fn(),
  ],
}))

const operation = {
  method: 'PUT',
  path: '/api/channels/7',
  query_hash: 'a'.repeat(64),
  body_hash: 'b'.repeat(64),
}
const nativeMe = {
  username: 'newapi:1',
  auth_provider: 'newapi',
  native_user_id: 1,
  is_super_admin: true,
  permissions: [],
}
const response = (status: number, data: unknown) =>
  new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json' },
  })

it('reports a strategy preparation conflict without navigating away or requesting a proof', async () => {
  setNativeAuth(true)
  const fetchHTTP = vi.fn(async () => response(409, { error: '下游配置已变化，请重新生成建议' }))
  vi.stubGlobal('fetch', fetchHTTP)
  const post = vi.spyOn(window.parent, 'postMessage')
  await expect(executeNativeRouting(77)).rejects.toMatchObject({ status: 409, message: '下游配置已变化，请重新生成建议' })
  expect(fetchHTTP).toHaveBeenCalledTimes(1)
  expect(post).not.toHaveBeenCalled()
})

it('reports a streaming conflict without opening security settings or replaying the request', async () => {
  setNativeAuth(true)
  const fetchHTTP = vi.fn(async () => response(409, { error: '任务状态冲突' }))
  vi.stubGlobal('fetch', fetchHTTP)
  const post = vi.spyOn(window.parent, 'postMessage')
  await expect(syncChannelStream(7, { onEvent: vi.fn() })).rejects.toThrow('任务状态冲突')
  expect(fetchHTTP).toHaveBeenCalledTimes(1)
  expect(post).not.toHaveBeenCalled()
})

function renderNativePage(page: React.ReactNode, me: Record<string, unknown> = nativeMe) {
  const originalFetch = globalThis.fetch
  vi.stubGlobal('fetch', (input: string | URL | Request, options?: RequestInit) => {
    if (String(input).endsWith('/auth/me')) return Promise.resolve(response(200, { data: me }))
    return originalFetch(input, options)
  })
  return render(<AuthProvider>{page}</AuthProvider>)
}

const realNow = Date.now.bind(Date)
let queryCacheEpoch = 0

it('hides the old V2 advice while evaluating and after a failed evaluation', async () => {
  setNativeAuth(true)
  let finish!: (res: Response) => void
  const pending = new Promise<Response>((resolve) => { finish = resolve })
  const advice = {
    status: 'ready', policy_version: 37, observed_at: new Date().toISOString(),
    valid_until: new Date(Date.now() + 60000).toISOString(),
    groups: [{ group: 'old-route', decision_kind: 'blocked', blocked_reason: '缺少合同' }],
  }
  let reads = 0
  vi.stubGlobal('fetch', async (input: string | URL | Request) => {
    const path = String(input)
    if (path.endsWith('/strategy/evaluate')) return pending
    if (path.endsWith('/strategy/overview')) {
      reads++
      return response(200, { data: { policy: { version: 37, enabled: true, mode: 'execute' }, v2_advice: advice } })
    }
    return response(200, { data: [] })
  })
  renderNativePage(<StrategyPage />)
  fireEvent.mouseDown(await screen.findByRole('tab', { name: 'V2 建议' }), { button: 0, ctrlKey: false })
  expect(await screen.findByText('old-route')).toBeVisible()
  const before = reads
  fireEvent.click(screen.getByRole('button', { name: '立即评估' }))
  expect(screen.queryByText('old-route')).toBeNull()
  await act(async () => { finish(response(502, { error: '评估失败' })) })
  await waitFor(() => expect(reads).toBeGreaterThan(before))
  expect(screen.queryByText('old-route')).toBeNull()
})

it('shows only currently configured groups in the strategy matrix and policy choices while retaining free groups', async () => {
  setNativeAuth(true)
  const policy = {
    id: 1, version: 1, enabled: true, mode: 'recommend', target_margin: 0.2, band_low: 0.15, band_high: 0.25,
    raise_window_minutes: 60, lower_window_minutes: 60, lower_stable_window_minutes: 60, lower_confirmations: 2,
    raise_cooldown_minutes: 60, lower_cooldown_minutes: 60, raise_to_lower_lock_minutes: 60, lower_to_raise_lock_minutes: 60,
    max_consecutive_raises: 2, max_consecutive_lowers: 2, ratio_precision: 4, event_debounce_secs: 30,
    min_primary_channels: 1, min_revenue: 0, price_gain: 0.5, cooldown_minutes: 60, group_target_margins: { Removed: 0.2 }, group_band_lows: {},
    group_band_highs: {}, group_price_controls: {}, event_triggers: [], model_exclusions: {},
  }
  const groups = ['Plus', 'free', 'Removed'].map((group) => ({ group, current_ratio: group === 'free' ? 0 : 0.17, proposed_ratio: group === 'free' ? 0 : 0.17, channels: [], confidence: 'low' }))
  const read = vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    expect(options.method ?? 'GET').toBe('GET')
    const path = String(input)
    if (path.endsWith('/strategy/overview')) return response(200, { data: { policy, latest_plan: { id: 15, summary: { groups }, actions: [] }, native_routing_ready: true } })
    if (path.endsWith('/downstream/channels')) return response(200, { data: [{ id: 10, name: 'unchanged', status: 1, models: '', priority: 0, weight: 1, groups: ['Plus', 'free', 'Removed'], downstream_group_ratios: { Plus: 0.17, free: 0 } }] })
    return response(200, { data: [] })
  })
  vi.stubGlobal('fetch', read)
  renderNativePage(<StrategyPage />)
  fireEvent.mouseDown(await screen.findByRole('tab', { name: '路由矩阵' }), { button: 0, ctrlKey: false })
  expect(await screen.findByText('free', { exact: true })).toBeVisible()
  expect(screen.getByText('Plus', { exact: true })).toBeVisible()
  expect(screen.queryByText('Removed', { exact: true })).not.toBeInTheDocument()
  fireEvent.click(screen.getByRole('button', { name: '策略配置' }))
  expect(await screen.findByRole('switch', { name: 'free 单独利润区间' })).toBeVisible()
  expect(screen.getByRole('switch', { name: 'Plus 单独利润区间' })).toBeVisible()
  expect(screen.queryByRole('switch', { name: 'Removed 单独利润区间' })).not.toBeInTheDocument()
})

it('saves only manually selected group directions independently of custom profit targets', async () => {
  setNativeAuth(true)
  let policy = {
    id: 1, version: 1, enabled: true, mode: 'execute', target_margin: 0.2, band_low: 0.15, band_high: 0.25,
    hard_floor: 0.1, max_primary_share: 1, max_raise_pct: 0.5, max_lower_pct: 0.5,
    raise_min_coverage: 0.5, lower_min_coverage: 0.8, daily_max_raise_pct: 0.5, daily_max_lower_pct: 0.5,
    raise_window_minutes: 60, lower_window_minutes: 60, lower_stable_window_minutes: 60, lower_confirmations: 2,
    raise_cooldown_minutes: 60, lower_cooldown_minutes: 60, raise_to_lower_lock_minutes: 60, lower_to_raise_lock_minutes: 60,
    max_consecutive_raises: 2, max_consecutive_lowers: 2, ratio_precision: 4, event_debounce_seconds: 30,
    min_primary_channels: 1, min_revenue: 0, price_gain: 0.5, cooldown_minutes: 60,
    auto_raise_price: true, auto_lower_price: true,
    group_target_margins: {}, group_band_lows: {}, group_band_highs: {}, group_price_controls: {},
    event_triggers: [], model_exclusions: {},
  }
  const saves: typeof policy[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    if (path.endsWith('/strategy/policy') && options.method === 'PUT') {
      policy = JSON.parse(String(options.body))
      saves.push(policy)
      return response(200, { data: policy })
    }
    if (path.endsWith('/strategy/overview')) return response(200, { data: { policy, native_routing_ready: true } })
    if (path.endsWith('/downstream/channels')) return response(200, { data: [{ id: 1, name: 'provider', status: 1, models: '', groups: ['Plus', 'Pro', 'free', 'Removed'], downstream_group_ratios: { Plus: 0.17, Pro: 0.22, free: 0 } }] })
    return response(200, { data: [] })
  }))
  renderNativePage(<StrategyPage />)
  fireEvent.click(await screen.findByRole('button', { name: '策略配置' }))
  const raise = await screen.findByRole('checkbox', { name: 'Plus: allow automatic price increases' })
  const lower = screen.getByRole('checkbox', { name: 'Plus: allow automatic price decreases' })
  expect(raise).not.toBeChecked()
  expect(lower).not.toBeChecked()
  expect(screen.queryByRole('checkbox', { name: /Removed:/ })).not.toBeInTheDocument()
  expect(screen.getByRole('checkbox', { name: 'free: allow automatic price increases' })).toBeDisabled()
  fireEvent.click(lower)
  expect(lower).toBeChecked()
  expect(raise).not.toBeChecked()
  const master = screen.getByRole('switch', { name: 'Automatic price decreases master switch' })
  fireEvent.click(master)
  expect(lower).toBeDisabled()
  expect(lower).toBeChecked()
  expect(screen.getByRole('checkbox', { name: 'Pro: allow automatic price decreases' })).not.toBeChecked()
  fireEvent.click(master)
  expect(lower).toBeEnabled()
  const customTarget = screen.getByRole('switch', { name: 'Plus 单独利润区间' })
  expect(customTarget).not.toBeChecked()
  fireEvent.click(customTarget)
  fireEvent.click(customTarget)
  expect(lower).toBeChecked()
  expect(raise).not.toBeChecked()
  fireEvent.click(screen.getByRole('button', { name: '保存', exact: true }))
  await waitFor(() => expect(saves).toHaveLength(1))
  expect(saves[0].group_price_controls).toMatchObject({ Plus: { auto_lower_price: true } })
  expect(saves[0].group_price_controls).not.toHaveProperty('Pro')
  expect(saves[0].group_target_margins).not.toHaveProperty('Plus')
  await waitFor(() => expect(screen.queryByRole('dialog')).not.toBeInTheDocument())
  fireEvent.click(screen.getByRole('button', { name: '策略配置' }))
  expect(await screen.findByRole('checkbox', { name: 'Plus: allow automatic price decreases' })).toBeChecked()
  expect(screen.getByRole('checkbox', { name: 'Pro: allow automatic price decreases' })).not.toBeChecked()
})

it.each([{refresh:false,kind:'single'},{refresh:true,kind:'single'},{refresh:false,kind:'slot'},{refresh:false,kind:'binding'}])('recovers relay key replacement with exact metadata and a fresh proof (%s)',async ({refresh,kind})=>{
  setNativeAuth(true)
  const command={command_id:'00000000-0000-4000-8000-000000000001',channel_id:7,candidate_id:9,upstream_channel_id:8,upstream_key_id:91,expected_version:'a'.repeat(64),expected_configuration_version:'b'.repeat(64),inventory_version:'c'.repeat(64),target_digest:'d'.repeat(64),epoch:'e'.repeat(64),endpoint:'https://relay.example.test',expires_at:'2030-01-01T00:00:00Z',reason:'',...(kind==='slot'?{replace_digest:'f'.repeat(64)}:{}),...(kind==='binding'?{binding_version:'f'.repeat(64)}:{})}
  const body=JSON.stringify({...command,reason:'轮换维护'})
  const writes:{path:string;body:unknown;proof:string|null}[]=[]
  let pending=refresh
  vi.stubGlobal('fetch',vi.fn(async(input:string|URL|Request,options:RequestInit={})=>{
    const path=String(input)
    if(!options.method||options.method==='GET') return response(200,{data:{choices:pending?[]:[{slot_label:kind==='slot'?'Key 2（已禁用）':undefined,account_name:'候选供应商',key_name:'替换记录',group_name:'default',ratio:1.5,command}],pending,pending_body:pending?body:undefined}})
    const proof=new Headers(options.headers).get('X-Security-Proof')
    if(!proof) return response(403,{code:'SECURITY_PROOF_REQUIRED',operation:{...operation,method:'POST',path:pending?'/api/downstream/native-key-recover':'/api/downstream/native-key-control'}})
    writes.push({path,body:options.body,proof})
    if(!pending){pending=true;return response(503,{error:'响应丢失'})}
    return response(200,{data:{command_id:command.command_id,committed:true,verified:true,cache_synced:true}})
  }))
  let proofs=0
  vi.spyOn(window.parent,'postMessage').mockImplementation(message=>{
    if(message.kind==='upstreamops.verify')window.dispatchEvent(new MessageEvent('message',{origin:window.location.origin,source:window.parent,data:{kind:'upstreamops.verify.result',requestId:message.requestId,proof:`relay-proof-${++proofs}`}}))
  })
  const closed=vi.fn()
  render(<NativeRelayKeyControl channel={{id:7,name:'当前渠道'} as never} onClose={closed} onUpdated={vi.fn()}/> )
  if(!refresh){
    fireEvent.click(await screen.findByRole('combobox',{name:'选择替换 Key'}))
    fireEvent.click(await screen.findByRole('option',{name:/候选供应商/}))
    fireEvent.change(screen.getByLabelText('替换原因'),{target:{value:'轮换维护'}})
    fireEvent.click(screen.getByRole('button',{name:'验证并替换 Key'}))
    const confirmation=await screen.findByRole('alertdialog')
    expect(within(confirmation).getByText(/渠道 #7 当前渠道/)).toBeVisible()
    if(kind==='slot') expect(within(confirmation).getByText(/Key 2（已禁用）/)).toBeVisible()
    if(kind==='binding') expect(within(confirmation).getByText(/已有绑定将在渠道写入验证后同步更新/)).toBeVisible()
    fireEvent.click(within(confirmation).getByRole('button',{name:'安全验证并替换'}))
    expect(await screen.findByText('响应丢失')).toBeVisible()
  }
  expect(await screen.findByText(/服务端已登记原命令/)).toBeVisible()
  const recover=await screen.findByRole('button',{name:'验证并恢复结果'})
  await waitFor(()=>expect(recover).not.toBeDisabled())
  expect(screen.getByLabelText('替换原因')).toBeDisabled()
  fireEvent.click(recover)
  await waitFor(()=>expect(closed).toHaveBeenCalledTimes(1))
  expect(writes).toHaveLength(refresh?1:2)
  expect(writes.every(write=>write.body===body)).toBe(true)
  expect(writes.at(-1)?.path).toMatch(/native-key-recover$/)
  expect(writes.at(-1)?.proof).toBe(`relay-proof-${refresh?1:2}`)
  expect(body).not.toContain('material')
  expect(body).not.toContain('"key":')
})

const relayCandidate = {
  account_name: '候选供应商', key_name: '替换记录', group_name: 'default', ratio: 1.5,
  command: { command_id: 'candidate-command', channel_id: 7, candidate_id: 9, reason: '' },
}

async function confirmRelayReplacement() {
  const choice = await screen.findByRole('combobox', { name: '选择替换 Key' })
  await waitFor(() => expect(choice).toBeEnabled())
  fireEvent.click(choice)
  fireEvent.click(await screen.findByRole('option', { name: /候选供应商/ }))
  fireEvent.change(screen.getByLabelText('替换原因'), { target: { value: '轮换维护' } })
  fireEvent.click(screen.getByRole('button', { name: '验证并替换 Key' }))
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: '安全验证并替换' }))
}

it.each(['not-registered', 'verification-cancelled'] as const)('offers no relay recovery when submission never registered: %s', async mode => {
  setNativeAuth(true)
  let reads = 0
  const writes = vi.fn()
  vi.stubGlobal('fetch', vi.fn(async (_input: string | URL | Request, options: RequestInit = {}) => {
    if (!options.method || options.method === 'GET') {
      const pending = ++reads > 1
      return response(200, { data: { choices: pending ? [] : [relayCandidate], pending, reason: pending ? '须由原操作人恢复' : undefined } })
    }
    if (!new Headers(options.headers).has('X-Security-Proof')) {
      return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: 'POST', path: '/api/downstream/native-key-control' } })
    }
    writes()
    return response(409, { code: 'RELAY_KEY_COMMAND_NOT_REGISTERED', error: '候选或配置已变化' })
  }))
  vi.spyOn(window.parent, 'postMessage').mockImplementation(message => {
    if (message.kind === 'upstreamops.verify') window.dispatchEvent(new MessageEvent('message', {
      origin: window.location.origin, source: window.parent,
      data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: mode === 'verification-cancelled' ? null : 'relay-proof' },
    }))
  })

  render(<NativeRelayKeyControl channel={{ id: 7, name: '当前渠道' } as never} onClose={vi.fn()} onUpdated={vi.fn()} />)
  await confirmRelayReplacement()
  expect(await screen.findByText(mode === 'verification-cancelled' ? '安全验证未完成，替换命令未提交。' : '替换命令未登记。请重新读取候选后再提交。')).toBeVisible()
  expect(screen.queryByRole('button', { name: '验证并恢复结果' })).not.toBeInTheDocument()
  expect(screen.queryByText(/服务端已登记原命令/)).not.toBeInTheDocument()
  expect(writes).toHaveBeenCalledTimes(mode === 'verification-cancelled' ? 0 : 1)
  const replace = screen.getByRole('button', { name: '验证并替换 Key' })
  if (mode === 'verification-cancelled') {
    await waitFor(() => expect(replace).toBeEnabled())
  } else {
    expect(replace).toBeDisabled()
    const reload = screen.getByRole('button', { name: '重新读取候选' })
    await waitFor(() => expect(reload).toBeEnabled())
    fireEvent.click(reload)
    expect(await screen.findByText('须由原操作人恢复')).toBeVisible()
    expect(replace).toBeDisabled()
    expect(screen.getByRole('button', { name: '在 NewAPI 编辑凭据' })).toBeDisabled()
    expect(screen.queryByRole('button', { name: '验证并恢复结果' })).not.toBeInTheDocument()
  }
})

it.each(['completed', 'different-command', 'read-denied'] as const)('retains exact relay recovery bytes after a lost response: %s', async mode => {
  setNativeAuth(true)
  let reads = 0
  let proofs = 0
  const writes: { path: string; body: unknown; proof: string }[] = []
  const originalBody = JSON.stringify({ ...relayCandidate.command, reason: '轮换维护' })
  const otherBody = JSON.stringify({ ...relayCandidate.command, command_id: 'different-command', reason: '另一个命令' })
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    if (!options.method || options.method === 'GET') {
      if (++reads === 1 || mode === 'completed') return response(200, { data: { choices: [relayCandidate], pending: false } })
      if (mode === 'read-denied') return response(403, { error: '当前无法读取候选' })
      return response(200, { data: { choices: [], pending: true, pending_body: otherBody } })
    }
    const recovery = path.endsWith('/native-key-recover')
    const proof = new Headers(options.headers).get('X-Security-Proof')
    if (!proof) {
      return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: 'POST', path: `/api/downstream/native-key-${recovery ? 'recover' : 'control'}` } })
    }
    writes.push({ path, body: options.body, proof })
    if (!recovery) throw new TypeError('连接在收到回执前中断')
    return response(200, { data: { command_id: relayCandidate.command.command_id, committed: true, verified: true, cache_synced: true } })
  }))
  vi.spyOn(window.parent, 'postMessage').mockImplementation(message => {
    if (message.kind === 'upstreamops.verify') window.dispatchEvent(new MessageEvent('message', {
      origin: window.location.origin, source: window.parent,
      data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: `relay-proof-${++proofs}` },
    }))
  })

  const closed = vi.fn()
  render(<NativeRelayKeyControl channel={{ id: 7, name: '当前渠道' } as never} onClose={closed} onUpdated={vi.fn()} />)
  await confirmRelayReplacement()
  expect(await screen.findByText(/登记状态尚未确认/)).toBeVisible()
  const reload = screen.getByRole('button', { name: '重新读取候选' })
  await waitFor(() => expect(reload).toBeEnabled())
  expect(reads).toBe(2)
  fireEvent.click(reload)
  const recover = screen.getByRole('button', { name: '验证并恢复结果' })
  await waitFor(() => expect(recover).toBeEnabled())
  expect(reads).toBe(3)
  expect(screen.getByLabelText('替换原因')).toHaveValue('轮换维护')
  expect(screen.queryByRole('button', { name: '验证并替换 Key' })).not.toBeInTheDocument()
  expect(screen.getByRole('button', { name: '在 NewAPI 编辑凭据' })).toBeDisabled()
  fireEvent.click(recover)
  await waitFor(() => expect(closed).toHaveBeenCalledTimes(1))
  expect(writes).toEqual([
    { path: expect.stringMatching(/native-key-control$/), body: originalBody, proof: 'relay-proof-1' },
    { path: expect.stringMatching(/native-key-recover$/), body: originalBody, proof: 'relay-proof-2' },
  ])
})

it('keeps relay recovery retryable when the receipt is missing and confirms before abandoning local recovery', async () => {
  setNativeAuth(true)
  let reads = 0
  const writes: { path: string; body: unknown }[] = []
  const originalBody = JSON.stringify({ ...relayCandidate.command, reason: '原替换命令' })
  const otherBody = JSON.stringify({ ...relayCandidate.command, command_id: 'another-command', reason: '当前待处理命令' })
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    if (!options.method || options.method === 'GET') {
      return response(200, { data: { choices: [], pending: true, pending_body: ++reads === 1 ? originalBody : otherBody } })
    }
    writes.push({ path: String(input), body: options.body })
    return response(409, { code: 'RELAY_KEY_RECEIPT_NOT_FOUND', error: '找不到原命令' })
  }))

  render(<NativeRelayKeyControl channel={{ id: 7, name: '当前渠道' } as never} onClose={vi.fn()} onUpdated={vi.fn()} />)
  const recover = await screen.findByRole('button', { name: '验证并恢复结果' })
  await waitFor(() => expect(recover).toBeEnabled())
  fireEvent.click(recover)
  expect(await screen.findByText(/命令仍可能在处理中/)).toBeVisible()
  await waitFor(() => expect(recover).toBeEnabled())
  fireEvent.click(recover)
  const discard = await screen.findByRole('button', { name: '放弃本地恢复并重新读取' })
  await waitFor(() => expect(discard).toBeEnabled())
  expect(writes).toEqual([
    { path: expect.stringMatching(/native-key-recover$/), body: originalBody },
    { path: expect.stringMatching(/native-key-recover$/), body: originalBody },
  ])

  fireEvent.click(discard)
  const confirmation = await screen.findByRole('alertdialog')
  expect(within(confirmation).getByText(/无法撤销仍在处理的替换命令/)).toBeVisible()
  fireEvent.click(within(confirmation).getByRole('button', { name: '取消' }))
  await waitFor(() => expect(discard).toBeEnabled())
  expect(reads).toBe(1)
  expect(screen.getByLabelText('替换原因')).toHaveValue('原替换命令')

  fireEvent.click(discard)
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: '放弃并重新读取' }))
  await waitFor(() => expect(screen.getByLabelText('替换原因')).toHaveValue('当前待处理命令'))
  expect(reads).toBe(2)
  expect(writes).toHaveLength(2)
  expect(screen.queryByRole('button', { name: '放弃本地恢复并重新读取' })).not.toBeInTheDocument()
})

it.each(['empty','denied','other-actor'])('disables relay key replacement without an actionable preview: %s',async(mode)=>{
  setNativeAuth(true)
  const fetchHTTP=vi.fn(async()=>mode==='denied'?response(403,{error:'读取拒绝'}):response(200,{data:{choices:[],pending:mode==='other-actor',reason:'无可操作候选'}}))
  vi.stubGlobal('fetch',fetchHTTP)
  render(<NativeRelayKeyControl channel={{id:7,name:'当前渠道'} as never} onClose={vi.fn()} onUpdated={vi.fn()}/> )
  expect(await screen.findByText(mode==='denied'?'读取拒绝':'无可操作候选')).toBeVisible()
  expect(screen.getByRole('button',{name:'验证并替换 Key'})).toBeDisabled()
  expect(fetchHTTP).toHaveBeenCalledTimes(1)
})

it.each(['cancelled','changed','cache-pending'])('keeps relay key receipts visible when verification is incomplete: %s',async(mode)=>{
  setNativeAuth(true)
  const body=JSON.stringify({command_id:'synthetic-command',reason:'核对原命令'})
  vi.stubGlobal('fetch',vi.fn(async(_input:unknown,options:RequestInit={})=>!options.method?response(200,{data:{choices:[],pending:true,pending_body:body}}):response(200,{data:{command_id:'synthetic-command',committed:mode!=='cancelled',verified:mode!=='changed',cache_synced:mode!=='cache-pending'}})))
  const closed=vi.fn()
  render(<NativeRelayKeyControl channel={{id:7,name:'当前渠道'} as never} onClose={closed} onUpdated={vi.fn()}/> )
  const recover=await screen.findByRole('button',{name:'验证并恢复结果'})
  await waitFor(()=>expect(recover).not.toBeDisabled())
  fireEvent.click(recover)
  expect(await screen.findByText(mode==='cancelled'?/原命令未执行，已安全取消/:/替换已提交，当前配置或缓存尚未核对/)).toBeVisible()
  if (mode === 'cancelled') {
    expect(screen.queryByRole('button', { name: '验证并恢复结果' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: '验证并替换 Key' })).toBeDisabled()
  }
  expect(closed).not.toHaveBeenCalled()
})

it.each(['cancel', 'delete', 'update', 'denied'] as const)('checks current NewAPI key usage before a supplier mutation: %s', async (mode) => {
  setNativeAuth(true)
  const confirmation = { expected_version: 'c'.repeat(64), expires_at: '2030-01-01T00:00:00Z' }
  const requests: { method: string; body: unknown; proof: string | null }[] = []
  let impactReads = 0
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    if (path.endsWith('/auth/me')) return response(200, { data: nativeMe })
    if (path.includes('/native-impact')) {
      impactReads++
      if (mode === 'denied') return response(403, { error: '不能读取完整影响' })
      return response(200, { data: { native: true, identity_fresh: false, unknown_channels: 1, channels: [{ channel_id: 88, channel_name: '生产渠道', status: 1, key_slots: 2, active_slots: 1, legacy_binding: true }], confirmation } })
    }
    if (!options.method || options.method === 'GET') {return path.includes('/groups')
      ? response(200, { data: [] })
      : response(200, { data: { items: [{ id: 9, name: '受影响 Key', status: 'active', group: 'default', quota: 10 }], pages: 1, total: 1 } })}
    const proof = new Headers(options.headers).get('X-Security-Proof')
    if (!proof) return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: options.method, path: '/api/channels/7/api-keys/9' } })
    requests.push({ method: options.method, body: options.body, proof })
    return mode === 'update' ? response(409, { error: '渠道或密钥记录已变化' }) : response(200, { data: { ok: true } })
  }))
  vi.spyOn(window.parent, 'postMessage').mockImplementation(message => {
    if (message.kind === 'upstreamops.verify') window.dispatchEvent(new MessageEvent('message', { origin: window.location.origin, source: window.parent, data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: 'key-impact-proof' } }))
  })
  render(<AuthProvider><ChannelAPIKeysDialog open onOpenChange={vi.fn()} channel={{ id: 7, name: '供应商', type: 'newapi' } as never} /></AuthProvider>)
  if (mode === 'update') {
    fireEvent.click(await screen.findByTitle('编辑'))
    fireEvent.click(screen.getByRole('button', { name: '保存', exact: true }))
  } else fireEvent.click(await screen.findByTitle('删除'))
  await waitFor(() => expect(impactReads).toBe(1))
  if (mode === 'denied') {
    await waitFor(() => expect(screen.getByTitle('删除')).not.toBeDisabled())
    expect(requests).toEqual([])
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    return
  }
  const dialog = await screen.findByRole('alertdialog')
  expect(within(dialog).getByText(/#88 生产渠道/)).toBeVisible()
  expect(within(dialog).getByText(/缺少有效的当前身份记录/)).toBeVisible()
  expect(within(dialog).getByText(/1 个渠道的凭据无法完整比较/)).toBeVisible()
  let confirmLabel = '确认影响并删除'
  if (mode === 'cancel') confirmLabel = '取消'
  else if (mode === 'update') confirmLabel = '确认影响并更新'
  fireEvent.click(within(dialog).getByRole('button', { name: confirmLabel }))
  if (mode === 'cancel') {
    await waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    expect(requests).toEqual([])
    return
  }
  await waitFor(() => expect(requests).toHaveLength(1))
  expect(JSON.parse(String(requests[0].body)).native_impact).toEqual(confirmation)
  expect(requests[0].proof).toBe('key-impact-proof')
  expect(requests[0].method).toBe(mode === 'update' ? 'PUT' : 'DELETE')
  if (mode === 'update') expect(await screen.findByText('渠道或密钥记录已变化')).toBeVisible()
  expect(impactReads).toBe(1)
})

it('keeps an association confirmation unchanged after a lost reply and retries with a fresh NewAPI proof', async () => {
  setNativeAuth(true)
  const command = { command_id: '00000000-0000-4000-8000-000000000001', association_id: 3, candidate_id: 8, operation: 'confirm', expected_version: 'a'.repeat(64), reason: '' }
  const writes: { body: unknown; proof: string | null }[] = []
  vi.stubGlobal('fetch', vi.fn(async (_input: string | URL | Request, options: RequestInit = {}) => {
    if (!options.method || options.method === 'GET') return response(200, { data: { entries: [{ association: { id: 3, active: true }, choices: [{ upstream_channel_name: '候选上游', key_name: '匹配 Key', group_name: 'default', ratio: 1, command }] }] } })
    const proof = new Headers(options.headers).get('X-Security-Proof')
    if (!proof) return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: 'POST', path: '/api/downstream/channels/7/native-association' } })
    writes.push({ body: options.body, proof })
    return writes.length === 1 ? response(503, { error: '响应丢失' }) : response(200, { data: { replayed: true } })
  }))
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation(message => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(new MessageEvent('message', { origin: window.location.origin, source: window.parent, data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: `association-proof-${++proofs}` } }))
  })
  const updated = vi.fn()
  render(<NativeAssociationControl channel={{ id: 7, name: '当前渠道' } as never} onClose={vi.fn()} onUpdated={updated} />)
  fireEvent.click(await screen.findByRole('combobox', { name: '归属候选' }))
  fireEvent.click(await screen.findByRole('option', { name: /候选上游/ }))
  fireEvent.change(screen.getByLabelText('确认原因'), { target: { value: '人工核验账号归属' } })
  fireEvent.click(screen.getByRole('button', { name: '验证并确认归属' }))
  fireEvent.click(await screen.findByRole('button', { name: '安全验证并确认' }))
  expect(await screen.findByText('响应丢失')).toBeVisible()
  expect(screen.getByLabelText('确认原因')).toBeDisabled()
  fireEvent.click(screen.getByRole('button', { name: '重新验证并确认结果' }))
  await waitFor(() => expect(updated).toHaveBeenCalledTimes(1))
  const body = JSON.stringify({ ...command, reason: '人工核验账号归属' })
  expect(writes).toEqual([{ body, proof: 'association-proof-1' }, { body, proof: 'association-proof-2' }])
})

it('does not offer association writes when cached candidates cannot be read', async () => {
  setNativeAuth(true)
  const fetchHTTP = vi.fn(async () => response(403, { error: '权限不足' }))
  vi.stubGlobal('fetch', fetchHTTP)
  render(<NativeAssociationControl channel={{ id: 7, name: '当前渠道' } as never} onClose={vi.fn()} onUpdated={vi.fn()} />)
  expect(await screen.findByText('权限不足')).toBeVisible()
  expect(screen.getByRole('button', { name: '验证并确认归属' })).toBeDisabled()
  expect(fetchHTTP).toHaveBeenCalledTimes(1)
})

it.each([false, true])('binds the manual override reason and recovers the original envelope with a fresh proof (pricing=%s)', async (pricing) => {
  setNativeAuth(true)
  const command = { command_id: 'strategy-00000000-0000-4000-8000-000000000001', channels: [{ id: 7, expected_version: 'a'.repeat(64), weight: 0 }], ...(pricing ? { group_ratios: { expected_version: 'b'.repeat(64), values: { default: 1.25 } } } : {}) }
  const reason = '已人工核验本次健康证据'
  const body = JSON.stringify({ command, reason })
  const prefix = pricing ? 'native-pricing-override' : 'native-override'
  const writes: { path: string; body: unknown; proof: string | null }[] = []
  let pending = false
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    if (path.includes('/native-command') || path.includes('/native-override-command')) {
      return response(200, { data: { body: pending ? body : JSON.stringify(command), override: true, pricing, recovery: pending, action_id: 3 } })
    }
    const proof = new Headers(options.headers).get('X-Security-Proof')
    if (!proof) return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: 'POST', path: `/api/strategy/plans/2/${prefix}-${pending ? 'recover' : 'execute'}` } })
    writes.push({ path, body: options.body, proof })
    if (!pending) { pending = true; return response(503, { error: '响应丢失' }) }
    return response(200, { data: { id: 9, status: 'applied' } })
  }))
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(new MessageEvent('message', { origin: window.location.origin, source: window.parent, data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: `override-proof-${++proofs}` } }))
  })
  await expect(executeNativeRouting(2, 3, reason)).rejects.toThrow('响应丢失')
  expect(writes).toHaveLength(1)
  await expect(executeNativeRouting(2)).resolves.toMatchObject({ id: 9, status: 'applied' })
  expect(writes).toEqual([
    { path: `/api/strategy/plans/2/${prefix}-execute?action_id=3`, body, proof: 'override-proof-1' },
    { path: `/api/strategy/plans/2/${prefix}-recover?action_id=3`, body, proof: 'override-proof-2' },
  ])
})

it('recovers a strategy with its original bytes and a fresh proof after a lost response', async () => {
  setNativeAuth(true)
  const body = JSON.stringify({
    command_id: 'strategy-00000000-0000-4000-8000-000000000001',
    channels: [{ id: 7, expected_version: 'a'.repeat(64), weight: 0 }],
  })
  const writes: { path: string; body: unknown; proof: string | null }[] = []
  let pending = false
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input)
      if (path.includes('/native-command')) {
        return response(200, {
          data: {
            body,
            recovery: pending,
            action_id: 3,
            run_id: pending ? 9 : undefined,
          },
        })
      }
      const proof = new Headers(options.headers).get('X-Security-Proof')
      if (!proof) {
        return response(403, {
          code: 'SECURITY_PROOF_REQUIRED',
          operation: {
            ...operation,
            method: 'POST',
            path: pending
              ? '/api/strategy/plans/2/native-recover'
              : '/api/strategy/plans/2/native-execute',
          },
        })
      }
      writes.push({ path, body: options.body, proof })
      if (!pending) {
        pending = true
        return response(503, { error: '响应丢失' })
      }
      return response(200, { data: { id: 9, status: 'applied' } })
    })
  )
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: message.requestId,
          proof: `strategy-proof-${++proofs}`,
        },
      })
    )
  })
  await expect(executeNativeRouting(2, 3)).rejects.toThrow('响应丢失')
  expect(writes).toHaveLength(1)
  await expect(executeNativeRouting(2)).resolves.toMatchObject({
    id: 9,
    status: 'applied',
  })
  expect(writes).toEqual([
    {
      path: '/api/strategy/plans/2/native-execute?action_id=3',
      body,
      proof: 'strategy-proof-1',
    },
    {
      path: '/api/strategy/plans/2/native-recover?action_id=3',
      body,
      proof: 'strategy-proof-2',
    },
  ])
})

it('recovers a price-linked strategy through its dedicated route with unchanged bytes and a fresh proof', async () => {
  setNativeAuth(true)
  const body = JSON.stringify({
    command_id: 'strategy-00000000-0000-4000-8000-000000000001',
    channels: [{ id: 7, expected_version: 'a'.repeat(64), weight: 0 }],
    group_ratios: { expected_version: 'b'.repeat(64), values: { default: 1.25 } },
  })
  const writes: { path: string; body: unknown; proof: string | null }[] = []
  let pending = false
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input)
      if (path.includes('/native-command')) {
        return response(200, {
          data: {
            body,
            recovery: pending,
            pricing: true,
            action_id: 3,
            run_id: pending ? 9 : undefined,
          },
        })
      }
      const proof = new Headers(options.headers).get('X-Security-Proof')
      if (!proof) {
        return response(403, {
          code: 'SECURITY_PROOF_REQUIRED',
          operation: {
            ...operation,
            method: 'POST',
            path: pending
              ? '/api/strategy/plans/2/native-pricing-recover'
              : '/api/strategy/plans/2/native-pricing-execute',
          },
        })
      }
      writes.push({ path, body: options.body, proof })
      if (!pending) {
        pending = true
        return response(503, { error: '响应丢失' })
      }
      return response(200, { data: { id: 9, status: 'applied' } })
    })
  )
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: message.requestId,
          proof: `strategy-proof-${++proofs}`,
        },
      })
    )
  })
  await expect(executeNativeRouting(2, 3)).rejects.toThrow('响应丢失')
  expect(writes).toHaveLength(1)
  await expect(executeNativeRouting(2)).resolves.toMatchObject({
    id: 9,
    status: 'applied',
  })
  expect(writes).toEqual([
    {
      path: '/api/strategy/plans/2/native-pricing-execute?action_id=3',
      body,
      proof: 'strategy-proof-1',
    },
    {
      path: '/api/strategy/plans/2/native-pricing-recover?action_id=3',
      body,
      proof: 'strategy-proof-2',
    },
  ])
})

it('reports a cancelled or conflicting strategy receipt instead of showing success', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string | URL | Request) => {
      if (String(input).includes('/native-command')) {
        return response(200, {
          data: { body: '{}', recovery: true, action_id: 0 },
        })
      }
      return response(200, {
        data: {
          id: 4,
          status: 'cancelled',
          error_message: '原命令未提交，请重新评估',
        },
      })
    })
  )
  await expect(executeNativeRouting(2)).rejects.toThrow(
    '原命令未提交，请重新评估'
  )
})

it('offers recovery after reopening a pending native strategy and submits through host verification', async () => {
  setNativeAuth(true)
  const body = JSON.stringify({
    command_id: 'strategy-00000000-0000-4000-8000-000000000003',
    channels: [{ id: 7, expected_version: 'a'.repeat(64), weight: 0 }],
  })
  const plan = {
    id: 2,
    status: 'executing',
    trigger: 'manual',
    confidence: 'high',
    created_at: new Date().toISOString(),
    observation_at: new Date().toISOString(),
    summary: { groups: [], action_count: 1 },
    actions: [
      {
        id: 3,
        action_type: 'set_weight',
        status: 'executing',
        scope_type: 'downstream_channel',
        scope_id: '7',
        risk_level: 1,
        before: { weight: 20 },
        after: { weight: 0 },
        impact: {},
      },
    ],
    scenarios: [],
  }
  const posts: { path: string; body: unknown; proof: string | null }[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input)
      if (path.endsWith("/downstream/channels")) return response(200, { data: [] })
      if (path.endsWith('/strategy/overview')) {
        return response(200, {
          data: {
            policy: { mode: 'execute', version: 1 },
            latest_plan: plan,
            native_routing_ready: true,
          },
        })
      }
      if (path.includes('/strategy/plans?')) {
        return response(200, { data: [plan] })
      }
      if (path.includes('/strategy/executions?')) {
        return response(200, { data: [] })
      }
      if (path.endsWith('/strategy/plans/2')) {
        return response(200, { data: plan })
      }
      if (path.endsWith('/native-command')) {
        return response(200, {
          data: { body, recovery: true, action_id: 3, run_id: 9 },
        })
      }
      const proof = new Headers(options.headers).get('X-Security-Proof')
      if (!proof) {
        return response(403, {
          code: 'SECURITY_PROOF_REQUIRED',
          operation: {
            ...operation,
            method: 'POST',
            path: '/api/strategy/plans/2/native-recover',
          },
        })
      }
      posts.push({ path, body: options.body, proof })
      return response(200, { data: { id: 9, status: 'applied' } })
    })
  )
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: message.requestId,
          proof: 'native-strategy-page-proof',
        },
      })
    )
  })
  renderNativePage(<StrategyPage />)
  expect(await screen.findByText('人工执行（集成）')).toBeInTheDocument()
  fireEvent.click(await screen.findByText('#2'))
  fireEvent.click(await screen.findByRole('button', { name: '恢复执行记录' }))
  fireEvent.click(await screen.findByRole('button', { name: '确认执行结果' }))
  await waitFor(() =>
    expect(posts).toEqual([
      {
        path: '/api/strategy/plans/2/native-recover?action_id=3',
        body,
        proof: 'native-strategy-page-proof',
      },
    ])
  )
})
beforeEach(() => {
	// Production query responses have an 800ms cache. Each fixture represents
	// a fresh session; advance this clock boundary without sleep or mocking hooks.
	const offset = ++queryCacheEpoch * 60_000
	vi.spyOn(Date, 'now').mockImplementation(() => realNow() + offset)
  routeFixture.tab = 'settings'
  window.history.replaceState({}, '', '/?auth_provider=newapi')
  document.cookie = 'new_api_upstreamops_csrf=initial-csrf; path=/'
  localStorage.clear()
})

it('offers native manual overrides only for overridable groups and respects root pricing permission', async () => {
  setNativeAuth(true)
  const plan = {
    id: 78, status: 'ready', confidence: 'high', created_at: new Date().toISOString(), observation_at: new Date().toISOString(),
    summary: { groups: [], action_count: 4 }, scenarios: [],
    actions: [
      { id: 1, action_type: 'set_weight', status: 'pending', scope_type: 'downstream_channel', scope_id: '7', risk_level: 1, execution_group: 'route', before: { weight: 10 }, after: { weight: 20 }, impact: {}, blocked_reason: '健康证据不足', manual_override_allowed: true },
      { id: 2, action_type: 'set_group_ratio', status: 'pending', scope_type: 'group', scope_id: 'default', risk_level: 2, execution_group: 'price', before: { ratio: 1 }, after: { ratio: 1.25 }, impact: {}, blocked_reason: '模型证据不足', manual_override_allowed: true },
      { id: 3, action_type: 'set_weight', status: 'pending', scope_type: 'downstream_channel', scope_id: '8', risk_level: 1, execution_group: 'price', before: { weight: 10 }, after: { weight: 20 }, impact: {}, blocked_reason: '关联动作被阻断', manual_override_allowed: true },
      { id: 4, action_type: 'set_weight', status: 'pending', scope_type: 'downstream_channel', scope_id: '9', risk_level: 3, execution_group: 'hard', before: { weight: 10 }, after: { weight: 20 }, impact: {}, blocked_reason: '利润硬底线', manual_override_allowed: false },
    ],
  }
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request) => {
    const path = String(input)
    if (path.endsWith('/strategy/overview')) return response(200, { data: { policy: { mode: 'execute', version: 1 }, latest_plan: plan, native_routing_ready: true, native_pricing_ready: true, native_pricing_allowed: false } })
    if (path.includes('/strategy/plans?')) return response(200, { data: [plan] })
    if (path.includes('/strategy/executions?')) return response(200, { data: [] })
    if (path.endsWith('/strategy/plans/78')) return response(200, { data: plan })
    throw new Error('unexpected write')
  }))
  renderNativePage(<StrategyPage />)
  fireEvent.click(await screen.findByText('#78'))
  await waitFor(() => {
    const buttons = screen.getAllByRole('button', { name: '人工确认并执行' })
    expect(buttons).toHaveLength(3)
    expect(buttons[0]).toBeEnabled()
    expect(buttons[1]).toBeDisabled()
    expect(buttons[2]).toBeDisabled()
  })
  fireEvent.click(screen.getAllByRole('button', { name: '人工确认并执行' })[0])
  expect(await screen.findByLabelText('确认理由')).toBeEnabled()
})

it('disables a price-linked strategy group without root pricing permission while allowing independent routing', async () => {
  setNativeAuth(true)
  const plan = {
    id: 77, status: 'ready', expected_margin: 0.2, worst_margin: 0.1,
    confidence: 'high', created_at: new Date().toISOString(), observation_at: new Date().toISOString(),
    summary: { groups: [], action_count: 3 }, scenarios: [],
    actions: [
      { id: 1, action_type: 'set_weight', status: 'pending', scope_type: 'downstream_channel', scope_id: '7', risk_level: 1, execution_group: 'linked', before: { weight: 10 }, after: { weight: 20 }, impact: { execution_group_size: 2 } },
      { id: 2, action_type: 'set_group_ratio', status: 'pending', scope_type: 'group', scope_id: 'default', risk_level: 2, execution_group: 'linked', before: { ratio: 1 }, after: { ratio: 1.25 }, impact: { execution_group_size: 2 } },
      { id: 3, action_type: 'set_weight', status: 'pending', scope_type: 'downstream_channel', scope_id: '8', risk_level: 1, execution_group: 'independent', before: { weight: 10 }, after: { weight: 20 }, impact: {} },
    ],
  }
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request) => {
    const path = String(input)
    if (path.endsWith('/strategy/overview')) return response(200, { data: { policy: { mode: 'execute', version: 1 }, latest_plan: plan, native_routing_ready: true, native_pricing_ready: true, native_pricing_allowed: false } })
    if (path.includes('/strategy/plans?')) return response(200, { data: [plan] })
    if (path.includes('/strategy/executions?')) return response(200, { data: [] })
    if (path.endsWith('/strategy/plans/77')) return response(200, { data: plan })
    throw new Error('unexpected write')
  }))
  renderNativePage(<StrategyPage />)
  fireEvent.click(await screen.findByText('#77'))
  await waitFor(() => {
    expect(screen.getAllByRole('button', { name: '执行策略组' })).toHaveLength(2)
    for (const button of screen.getAllByRole('button', { name: '执行策略组' })) expect(button).toBeDisabled()
    expect(screen.getByRole('button', { name: '执行', exact: true })).toBeEnabled()
    expect(screen.getByRole('button', { name: '执行全部安全策略组' })).toBeDisabled()
  })
})
afterEach(() => {
  setNativeAuth(false)
  vi.useRealTimers()
  vi.unstubAllGlobals()
  window.history.replaceState({}, '', '/')
  document.cookie = 'new_api_upstreamops_csrf=; max-age=0; path=/'
})
function Actions() {
  const auth = useAuth()
  return (
    <>
      <div>Worker console</div>
      <button type='button' onClick={() => void auth.logout()}>
        Logout
      </button>
    </>
  )
}

function AuthorizationView() {
  const auth = useAuth()
  return (
    <div>
      {auth.isSuperAdmin ? 'root' : 'restricted'} /{' '}
      {auth.can('channels:read') ? 'channels' : 'no channels'} /{' '}
      {auth.can('settings:manage') ? 'settings' : 'no settings'} /{' '}
      {auth.nativePartialScope ? 'partial' : 'all'}
    </div>
  )
}

it('uses explicit NewAPI grants and partial scope without elevating an administrator to root', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async () =>
      response(200, {
        data: {
          ...nativeMe,
          is_super_admin: false,
          permissions: ['channels:read'],
          native_partial_scope: true,
        },
      })
    )
  )
  render(
    <AuthProvider>
      <AuthGate>
        <AuthorizationView />
      </AuthGate>
    </AuthProvider>
  )
  expect(
    await screen.findByText('restricted / channels / no settings / partial')
  ).toBeVisible()
})
// These tests exercise auth/native commands. Keep the independent app-entry
// status read out of their ordered command-response fixtures.
function mockAutomationStatus() {
  const originalFetch = globalThis.fetch
  vi.stubGlobal('fetch', (input: string | URL | Request, options?: RequestInit) => {
    if (String(input).endsWith('/strategy/automation-status')) {
      return Promise.resolve(response(200, { data: { routing_enabled: true, pricing_enabled: true } }))
    }
    return originalFetch(input, options)
  })
}

function mount() {
  mockAutomationStatus()
  return render(
    <AuthProvider>
      <AuthGate>
        <Actions />
      </AuthGate>
    </AuthProvider>
  )
}

function mountEvents() {
  mockAutomationStatus()
  return render(
    <AuthProvider>
      <AuthGate>
        <EventsPage />
      </AuthGate>
    </AuthProvider>
  )
}

function eventsHTTP(stream: () => Promise<Response>, native = true) {
  const fetchHTTP = vi
    .fn<(url: string, options: RequestInit) => Promise<Response>>()
    .mockImplementation(async (url) => {
      if (url.endsWith('/api/auth/me')) {
        return response(200, {
          data: native
            ? nativeMe
            : { username: 'independent', permissions: [] },
        })
      }
      if (url.endsWith('/api/events/stream')) return stream()
      return response(200, {
        data: { items: [], total: 0, page: 1, pages: 1, page_size: 50 },
      })
    })
  vi.stubGlobal('fetch', fetchHTTP)
  return fetchHTTP
}

it('sends the current CSRF cookie when the actual EventsPage opens its event stream', async () => {
  const fetchHTTP = eventsHTTP(
    async () =>
      new Response(
        `data: ${JSON.stringify({
          id: 'live-event',
          type: 'system.started',
          source: 'system',
          severity: 'info',
          summary: '实时事件已接收',
          occurred_at: new Date().toISOString(),
        })}\n\n`,
        { status: 200 }
      )
  )
  mountEvents()
  await screen.findByText('暂无匹配事件')
  document.cookie = 'new_api_upstreamops_csrf=events-csrf; path=/'
  fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
  await screen.findByText('实时事件已接收')
  const requests = fetchHTTP.mock.calls.filter(([url]) =>
    url.endsWith('/api/events/stream')
  )
  expect(requests).toHaveLength(1)
  expect(new Headers(requests[0][1].headers).get('X-UpstreamOps-CSRF')).toBe(
    'events-csrf'
  )
  expect(new Headers(requests[0][1].headers).get('Accept')).toBe(
    'text/event-stream'
  )
  expect(requests[0][1].credentials).toBe('same-origin')
})

it('notifies the parent and offers native recovery when the actual EventsPage stream is 401', async () => {
  const fetchHTTP = eventsHTTP(async () => response(401, { error: 'expired' }))
  const post = vi.spyOn(window.parent, 'postMessage')
  mountEvents()
  await screen.findByText('暂无匹配事件')
  fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
  await screen.findByText('NewAPI 会话已失效，请在父页面重新登录。')
  expect(screen.queryByRole('button', { name: '登录' })).toBeNull()
  expect(post).toHaveBeenCalledExactlyOnceWith(
    { kind: 'upstreamops.session.expired' },
    window.location.origin
  )
  fireEvent.click(screen.getByRole('button', { name: '重新连接 NewAPI' }))
  expect(post).toHaveBeenCalledTimes(2)
  expect(
    fetchHTTP.mock.calls.filter(([url]) => url.endsWith('/api/events/stream'))
  ).toHaveLength(1)
})

it('preserves the native identity without retrying a 503 EventsPage stream', async () => {
  const fetchHTTP = eventsHTTP(async () =>
    response(503, { code: 'native_auth_unavailable' })
  )
  const post = vi.spyOn(window.parent, 'postMessage')
  mountEvents()
  await screen.findByText('暂无匹配事件')
  fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
  await screen.findByRole('button', { name: '实时预览' })
  expect(screen.getByText('事件中心')).toBeInTheDocument()
  expect(post).not.toHaveBeenCalled()
  expect(
    fetchHTTP.mock.calls.filter(([url]) => url.endsWith('/api/events/stream'))
  ).toHaveLength(1)
})

it('keeps standalone login behavior after an EventsPage stream is 401', async () => {
  window.history.replaceState({}, '', '/')
  eventsHTTP(async () => response(401, { error: 'expired' }), false)
  const post = vi.spyOn(window.parent, 'postMessage')
  mountEvents()
  await screen.findByText('暂无匹配事件')
  fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
  expect(
    await screen.findByRole('button', { name: '登录' })
  ).toBeInTheDocument()
  expect(post).not.toHaveBeenCalled()
})

it.each(['network', '401', '503', 'proof-failure'])(
  'never automatically replays an authorized EventsPage stream after %s',
  async (failure) => {
    const eventOperation = {
      ...operation,
      method: 'GET',
      path: '/api/events/stream',
    }
    let attempts = 0
    const fetchHTTP = eventsHTTP(async () => {
      attempts += 1
      if (attempts === 1) {
        return response(403, {
          code: 'SECURITY_PROOF_REQUIRED',
          operation: eventOperation,
        })
      }
      if (failure === 'network') throw new TypeError('network failed')
      return response(failure === 'proof-failure' ? 403 : Number(failure), {
        code: 'SECURITY_PROOF_REQUIRED',
        operation: eventOperation,
      })
    })
    const post = vi
      .spyOn(window.parent, 'postMessage')
      .mockImplementation((message) => {
        if (message.kind !== 'upstreamops.verify') return
        document.cookie = 'new_api_upstreamops_csrf=events-proof-csrf; path=/'
        window.dispatchEvent(
          new MessageEvent('message', {
            origin: window.location.origin,
            source: window.parent,
            data: {
              kind: 'upstreamops.verify.result',
              requestId: message.requestId,
              proof: 'events-proof',
            },
          })
        )
      })
    mountEvents()
    await screen.findByText('暂无匹配事件')
    fireEvent.click(screen.getByRole('button', { name: '实时预览' }))
    if (failure === '401') {
      await screen.findByText('NewAPI 会话已失效，请在父页面重新登录。')
    } else await screen.findByRole('button', { name: '实时预览' })
    const requests = fetchHTTP.mock.calls.filter(([url]) =>
      url.endsWith('/api/events/stream')
    )
    expect(requests).toHaveLength(2)
    expect(
      post.mock.calls.filter(
        ([message]) => message.kind === 'upstreamops.verify'
      )
    ).toHaveLength(1)
    expect(new Headers(requests[1][1].headers).get('X-Security-Proof')).toBe(
      'events-proof'
    )
    expect(new Headers(requests[1][1].headers).get('X-UpstreamOps-CSRF')).toBe(
      'events-proof-csrf'
    )
  }
)

it('never flashes the legacy login form when initial native whoami is 401', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValue(response(401, { error: 'session expired' }))
  vi.stubGlobal('fetch', fetchHTTP)
  mount()
  expect(screen.queryByLabelText('账号')).toBeNull()
  await screen.findByText('NewAPI 会话已失效，请在父页面重新登录。')
  expect(screen.queryByLabelText('账号')).toBeNull()
  expect(screen.queryByRole('button', { name: '登录' })).toBeNull()
})

it('keeps the standalone Ops login available after legacy whoami is 401', async () => {
  window.history.replaceState({}, '', '/')
  vi.stubGlobal(
    'fetch',
    vi.fn().mockResolvedValue(response(401, { error: 'expired' }))
  )
  mount()
  expect(
    await screen.findByRole('button', { name: '登录' })
  ).toBeInTheDocument()
})

it('delegates native logout to the parent without calling the Ops logout endpoint', async () => {
  const fetchHTTP = vi.fn().mockResolvedValue(response(200, { data: nativeMe }))
  vi.stubGlobal('fetch', fetchHTTP)
  const post = vi.spyOn(window.parent, 'postMessage')
  mount()
  await screen.findByText('Worker console')
  fireEvent.click(screen.getByRole('button', { name: 'Logout' }))
  await waitFor(() =>
    expect(post).toHaveBeenCalledWith(
      { kind: 'upstreamops.logout' },
      window.location.origin
    )
  )
  expect(fetchHTTP).toHaveBeenCalledTimes(1)
})

it.each(['network', '401', '500', 'proof-failure'])(
  'never retries or requests a second proof after the authorized request fails: %s',
  async (failure) => {
    const fetchHTTP = vi
      .fn()
      .mockResolvedValueOnce(response(200, { data: nativeMe }))
      .mockResolvedValueOnce(
        response(403, { code: 'SECURITY_PROOF_REQUIRED', operation })
      )
    if (failure === 'network') {
      fetchHTTP.mockRejectedValueOnce(new TypeError('network failed'))
    } else {
      fetchHTTP.mockResolvedValueOnce(
        response(failure === 'proof-failure' ? 403 : Number(failure), {
          code: 'SECURITY_PROOF_REQUIRED',
          operation,
        })
      )
    }
    vi.stubGlobal('fetch', fetchHTTP)
    mount()
    await screen.findByText('Worker console')
    const post = vi
      .spyOn(window.parent, 'postMessage')
      .mockImplementation((message) => {
        if (message.kind !== 'upstreamops.verify') return
        document.cookie = 'new_api_upstreamops_csrf=rotated-csrf; path=/'
        window.dispatchEvent(
          new MessageEvent('message', {
            origin: window.location.origin,
            source: window.parent,
            data: {
              kind: 'upstreamops.verify.result',
              requestId: message.requestId,
              proof: 'single-use-proof',
            },
          })
        )
      })
    const body = JSON.stringify({ name: 'updated' })
    await act(async () => {
      await expect(
        apiFetch('/channels/7', { method: 'PUT', body })
      ).rejects.toBeInstanceOf(Error)
    })
    expect(fetchHTTP).toHaveBeenCalledTimes(3)
    const requests = post.mock.calls.filter(
      ([message]) => message.kind === 'upstreamops.verify'
    )
    expect(requests).toHaveLength(1)
    expect(requests[0][0].requestId).toMatch(/^[a-f0-9-]{36}$/)
    const initial = fetchHTTP.mock.calls[1][1]
    const retry = fetchHTTP.mock.calls[2][1]
    expect(initial.body).toBe(body)
    expect(retry.body).toBe(body)
    expect(new Headers(initial.headers).get('X-UpstreamOps-CSRF')).toBe(
      'initial-csrf'
    )
    expect(new Headers(retry.headers).get('X-UpstreamOps-CSRF')).toBe(
      'rotated-csrf'
    )
    expect(new Headers(retry.headers).get('X-Security-Proof')).toBe(
      'single-use-proof'
    )
    expect(window.location.href).not.toContain('single-use-proof')
    expect(JSON.stringify(localStorage)).not.toContain('single-use-proof')
  }
)

it('sends current CSRF on GET and streaming POST and never logs out for worker 503', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValueOnce(response(200, { data: nativeMe }))
    .mockResolvedValueOnce(response(503, { code: 'native_auth_unavailable' }))
    .mockResolvedValueOnce(response(503, { code: 'native_auth_unavailable' }))
  vi.stubGlobal('fetch', fetchHTTP)
  const post = vi.spyOn(window.parent, 'postMessage')
  mount()
  await screen.findByText('Worker console')
  await act(async () => {
    await expect(apiFetch('/channels')).rejects.toBeInstanceOf(Error)
    await expect(
      syncChannelStream(7, { onEvent: () => undefined })
    ).rejects.toBeInstanceOf(Error)
  })
  expect(screen.getByText('Worker console')).toBeInTheDocument()
  expect(post).not.toHaveBeenCalled()
  for (const call of fetchHTTP.mock.calls) {
    expect(new Headers(call[1].headers).get('X-UpstreamOps-CSRF')).toBe(
      'initial-csrf'
    )
  }
})

it('shows a native availability error without logging out when initial whoami is 503', async () => {
  vi.stubGlobal(
    'fetch',
    vi
      .fn()
      .mockResolvedValue(response(503, { code: 'native_auth_unavailable' }))
  )
  const post = vi.spyOn(window.parent, 'postMessage')
  mount()
  expect(
    await screen.findByText('NewAPI 连接暂时不可用，请稍后重试。')
  ).toBeInTheDocument()
  expect(screen.queryByRole('button', { name: '登录' })).toBeNull()
  expect(post).not.toHaveBeenCalled()
})

it('treats the URL hint as presentation only and takes the provider from successful whoami', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValue(
      response(200, { data: { username: 'independent', permissions: [] } })
    )
  vi.stubGlobal('fetch', fetchHTTP)
  const post = vi.spyOn(window.parent, 'postMessage')
  mount()
  await screen.findByText('Worker console')
  fireEvent.click(screen.getByRole('button', { name: 'Logout' }))
  await screen.findByRole('button', { name: '登录' })
  expect(
    fetchHTTP.mock.calls.filter(([url]) => url.endsWith('/api/auth/me'))
  ).toHaveLength(1)
  expect(
    fetchHTTP.mock.calls.filter(([url]) => url.endsWith('/api/auth/logout'))
  ).toHaveLength(1)
  expect(post).not.toHaveBeenCalled()
})

it('cancels a pending native operation after 120 seconds and ignores forged or late responses', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValueOnce(response(200, { data: nativeMe }))
    .mockResolvedValueOnce(
      response(403, { code: 'SECURITY_PROOF_REQUIRED', operation })
    )
  vi.stubGlobal('fetch', fetchHTTP)
  mount()
  await screen.findByText('Worker console')
  const post = vi.spyOn(window.parent, 'postMessage')
  vi.useFakeTimers()
  const request = apiFetch('/channels/7', { method: 'PUT' })
  const result = expect(request).rejects.toBeInstanceOf(Error)
  await act(async () => {
    await vi.advanceTimersByTimeAsync(1)
  })
  const sent = post.mock.calls.find(
    ([data]) => data.kind === 'upstreamops.verify'
  )?.[0]
  expect(sent).toBeDefined()
  await act(async () =>
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: 'https://untrusted.test',
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: sent.requestId,
          proof: 'forged',
        },
      })
    )
  )
  await act(async () => {
    await vi.advanceTimersByTimeAsync(120_000)
  })
  await result
  await act(async () =>
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: sent.requestId,
          proof: 'late-proof',
        },
      })
    )
  )
  expect(fetchHTTP).toHaveBeenCalledTimes(2)
})

it('authorizes a guarded streaming request only once and rereads its CSRF', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValueOnce(response(200, { data: nativeMe }))
    .mockResolvedValueOnce(
      response(403, {
        code: 'SECURITY_PROOF_REQUIRED',
        operation: {
          ...operation,
          method: 'POST',
          path: '/api/channels/7/sync',
        },
      })
    )
    .mockResolvedValueOnce(
      new Response('data: {"stage":"done","message":"synced"}\n\n', {
        status: 200,
      })
    )
  vi.stubGlobal('fetch', fetchHTTP)
  mount()
  await screen.findByText('Worker console')
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    document.cookie = 'new_api_upstreamops_csrf=stream-csrf; path=/'
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: message.requestId,
          proof: 'stream-proof',
        },
      })
    )
  })
  const onEvent = vi.fn()
  await syncChannelStream(7, { onEvent })
  expect(onEvent).toHaveBeenCalledWith({ stage: 'done', message: 'synced' })
  expect(fetchHTTP).toHaveBeenCalledTimes(3)
  expect(
    new Headers(fetchHTTP.mock.calls[2][1].headers).get('X-UpstreamOps-CSRF')
  ).toBe('stream-csrf')
})

it('rejects a non-string operation method without requesting a proof', async () => {
  const fetchHTTP = vi
    .fn()
    .mockResolvedValueOnce(response(200, { data: nativeMe }))
    .mockResolvedValueOnce(
      response(403, {
        code: 'SECURITY_PROOF_REQUIRED',
        operation: { ...operation, method: ['PUT'] },
      })
    )
  vi.stubGlobal('fetch', fetchHTTP)
  mount()
  await screen.findByText('Worker console')
  const post = vi
    .spyOn(window.parent, 'postMessage')
    .mockImplementation((message) => {
      window.dispatchEvent(
        new MessageEvent('message', {
          origin: window.location.origin,
          source: window.parent,
          data: {
            kind: 'upstreamops.verify.result',
            requestId: message.requestId,
            proof: null,
          },
        })
      )
    })
  await expect(
    apiFetch('/channels/7', { method: 'PUT' })
  ).rejects.toBeInstanceOf(Error)
  expect(post).not.toHaveBeenCalled()
})

it('shows automatic local downstream without requesting connection credentials', async () => {
  const fetchLocal = vi.fn(async (input: string | URL | Request) => {
    const path = String(input)
    if (path.endsWith('/downstream/channels?include_orphans=true')) {
      return response(200, { data: { items: [], orphan_bindings: [] } })
    }
    if (path.endsWith('/downstream/key-options')) {
      return response(200, { data: { items: [], errors: {} } })
    }
    if (!path.endsWith('/downstream')) {
      return response(200, { data: [] })
    }
    return response(200, {
      data: {
        id: 1,
        name: '当前 NewAPI',
        type: 'newapi-native',
        site_url: 'https://api.example.com',
        user_id: 'native',
        enabled: true,
        excluded_user_ids: [],
        exclude_period_consumed: false,
        exclude_total_balance: false,
        exclude_total_consumed: false,
        exclude_margin: false,
        has_access_token: false,
        native_data_enabled: true,
        local_writes_ready: false,
      },
    })
  })
  vi.stubGlobal('fetch', fetchLocal)
  renderNativePage(<DownstreamPage />)
  await screen.findByText(/已自动接入当前 NewAPI/)
  expect(screen.queryByLabelText('系统访问令牌')).toBeNull()
  expect(screen.queryByLabelText('Root User ID')).toBeNull()
  expect(screen.getByLabelText('站点地址')).toBeDisabled()
  expect(screen.queryByRole('button', { name: '删除' })).toBeNull()
  await waitFor(() =>
    expect(
      fetchLocal.mock.calls.some(([path]) =>
        String(path).endsWith('/downstream/channels?include_orphans=true')
      )
    ).toBe(true)
  )
  expect(
    fetchLocal.mock.calls.some(([path]) =>
      String(path).endsWith('/downstream/key-options')
    )
  ).toBe(false)
})

it('shows current native key ownership and pending reasons without fetching supplier keys', async () => {
  routeFixture.tab = 'bindings'
  const fetchLocal = vi.fn(async (input: string | URL | Request) => {
    const path = String(input)
    if (path.endsWith('/downstream')) {
      return response(200, {
        data: {
          id: 1,
          name: '当前 NewAPI',
          type: 'newapi-native',
          site_url: 'https://api.example.com',
          user_id: 'native',
          enabled: true,
          excluded_user_ids: [],
          native_data_enabled: true,
          local_writes_ready: false,
        },
      })
    }
    if (path.endsWith('/downstream/channels?include_orphans=true')) {
      return response(200, {
        data: {
          items: [
          {
            id: 10,
            name: '自动关联渠道',
            type: 1,
            status: 1,
            models: 'claude',
            priority: 0,
            weight: 1,
            group: 'default',
            balance: 0,
            native_association_status: 'matched',
            native_associations: [
              {
                id: 1,
                upstream_channel_name: '已知上游',
                upstream_key_name: '已知密钥',
                group_name: 'default',
                ratio: 2,
                active: true,
                reason: 'matched',
              },
            ],
          },
          {
            id: 11,
            name: '待确认渠道',
            type: 1,
            status: 1,
            models: '',
            priority: 0,
            weight: 1,
            group: 'default',
            balance: 0,
            native_association_status: 'pending',
            native_associations: [
              { id: 2, active: true, reason: 'candidate_conflict' },
            ],
          },
          ],
          orphan_bindings: [],
        },
      })
    }
    return response(200, { data: [] })
  })
  vi.stubGlobal('fetch', fetchLocal)
  renderNativePage(<DownstreamPage />)
  await screen.findByText('已自动关联')
  expect(await screen.findByText(/已知上游 · 已知密钥/)).toBeVisible()
  expect(screen.getByText('上游归属候选冲突')).toBeVisible()
  expect(
    fetchLocal.mock.calls.some(([path]) =>
      String(path).endsWith('/downstream/key-options')
    )
  ).toBe(false)
})

function mountNativeControl(
  apply: (body: string) => Response,
  controlsReady = true
) {
  routeFixture.tab = 'bindings'
  const fetchHTTP = vi.fn(
    async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input)
      if (path.endsWith('/auth/me')) return response(200, { data: nativeMe })
      if (path.endsWith('/downstream')) {
        return response(200, {
          data: {
            id: 1,
            name: '当前 NewAPI',
            type: 'newapi-native',
            enabled: true,
            excluded_user_ids: [],
            native_data_enabled: true,
            local_writes_ready: false,
            channel_controls_ready: controlsReady,
          },
        })
      }
      if (path.endsWith('/downstream/channels?include_orphans=true')) {
        return response(200, {
          data: {
            items: [
            {
              id: 10,
              name: '可调度渠道',
              status: 1,
              priority: 10,
              weight: 20,
              group: 'default',
            },
            {
              id: 11,
              name: '人工停用渠道',
              status: 2,
              priority: 10,
              weight: 20,
              group: 'default',
            },
            ],
            orphan_bindings: [],
          },
        })
      }
      if (path.endsWith('/downstream/control')) {
        if (options.method !== 'PATCH') {
          return response(200, {
            data: [
              {
                id: 10,
                status: 1,
                priority: 10,
                weight: 20,
                version: 'original-native-version',
              },
            ],
          })
        }
        if (!new Headers(options.headers).has('X-Security-Proof')) {
          return response(403, {
            code: 'SECURITY_PROOF_REQUIRED',
            operation: {
              ...operation,
              method: 'PATCH',
              path: '/api/downstream/control',
            },
          })
        }
        return apply(String(options.body))
      }
      return response(200, { data: [] })
    }
  )
  vi.stubGlobal('fetch', fetchHTTP)
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(
      new MessageEvent('message', {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: 'upstreamops.verify.result',
          requestId: message.requestId,
          proof: `proof-${++proofs}`,
        },
      })
    )
  })
  render(
    <AuthProvider>
      <AuthGate>
        <DownstreamPage />
      </AuthGate>
    </AuthProvider>
  )
  return fetchHTTP
}

it('preserves zero values and the exact command after an interrupted write while obtaining a fresh proof', async () => {
  const commands: string[] = []
  const fetchHTTP = mountNativeControl((body) => {
    commands.push(body)
    if (commands.length === 1) {
      return response(503, { error: '响应中断，结果尚未确认' })
    }
    const command = JSON.parse(body)
    return response(200, {
      data: {
        command_id: command.command_id,
        cache_synced: true,
        verified: true,
        current: [],
        result: { revision: 1, replayed: true },
      } satisfies NativeControlResult,
    })
  })
  const buttons = await screen.findAllByRole('button', { name: '调度设置' })
  expect(buttons[1]).toBeDisabled()
  fireEvent.click(buttons[0])
  const panel = await screen.findByRole('dialog', { name: '渠道调度设置' })
  const priority = within(panel).getByLabelText('优先级')
  const weight = within(panel).getByLabelText('权重')
  await waitFor(() => expect(priority).toHaveValue('10'))
  // Blank input cannot silently become zero.
  fireEvent.change(priority, { target: { value: '' } })
  fireEvent.click(within(panel).getByRole('button', { name: '验证并保存' }))
  await within(panel).findByText('请输入整数')
  expect(commands).toHaveLength(0)
  fireEvent.change(priority, { target: { value: '0' } })
  fireEvent.change(weight, { target: { value: '0' } })
  fireEvent.click(within(panel).getByRole('button', { name: '验证并保存' }))
  await within(panel).findByText('响应中断，结果尚未确认')
  expect(priority).toBeDisabled()
  const original = JSON.parse(commands[0])
  expect(original.channels).toEqual([
    {
      id: 10,
      expected_version: 'original-native-version',
      priority: 0,
      weight: 0,
    },
  ])
  expect(original.command_id).toMatch(/^[0-9a-f-]{36}$/)
  fireEvent.click(
    within(panel).getByRole('button', { name: '重新验证并确认结果' })
  )
  await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull())
  expect(commands).toEqual([commands[0], commands[0]])
  const authorized = fetchHTTP.mock.calls.filter(
    ([, options]) =>
      options.method === 'PATCH' &&
      new Headers(options.headers).has('X-Security-Proof')
  )
  expect(authorized).toHaveLength(2)
  expect(new Headers(authorized[0][1].headers).get('X-Security-Proof')).toBe(
    'proof-1'
  )
  expect(new Headers(authorized[1][1].headers).get('X-Security-Proof')).toBe(
    'proof-2'
  )
  expect(
    fetchHTTP.mock.calls.some(([path]) => String(path).includes('/key-options'))
  ).toBe(false)
})

it('keeps an unverified committed result open without automatically repeating the write', async () => {
  const mounted = mountNativeControl((body) =>
    response(200, {
      data: {
        command_id: JSON.parse(body).command_id,
        cache_synced: true,
        verified: false,
        current: [
          {
            id: 10,
            status: 2,
            priority: 0,
            weight: 0,
            version: 'manual-change',
          },
        ],
        result: { revision: 1, replayed: true },
      } satisfies NativeControlResult,
    })
  )
  fireEvent.click(
    (await screen.findAllByRole('button', { name: '调度设置' }))[0]
  )
  const panel = await screen.findByRole('dialog', { name: '渠道调度设置' })
  await waitFor(() =>
    expect(within(panel).getByLabelText('优先级')).toHaveValue('10')
  )
  fireEvent.click(within(panel).getByRole('button', { name: '验证并保存' }))
  await within(panel).findByText(
    '命令已提交，但渠道当前状态与本次设置不同。请重新读取并确认。'
  )
  expect(screen.getByRole('dialog')).toBeVisible()
  expect(
    mounted.mock.calls.filter(([, options]) => options.method === 'PATCH')
  ).toHaveLength(2)
})

it('hides channel controls when the host capability is disabled', async () => {
  const fetchHTTP = mountNativeControl(() => {
    throw new Error('unexpected write')
  }, false)
  await screen.findByText('可调度渠道')
  expect(screen.queryByRole('button', { name: '调度设置' })).toBeNull()
  expect(
    fetchHTTP.mock.calls.some(([path]) =>
      String(path).endsWith('/downstream/control')
    )
  ).toBe(false)
})

it.each([false, true])("requires exact host verification to enable and revoke automatic routing (never expires: %s)", async (neverExpires) => {
  setNativeAuth(true);
  const enableBody = JSON.stringify({
    enabled: true,
    policy_id: 1,
    policy_version: 3,
    policy_hash: "a".repeat(64),
  });
  const disableBody = JSON.stringify({
    enabled: false,
    policy_id: 1,
    policy_version: 3,
    policy_hash: "a".repeat(64),
  });
  const permanentBody = JSON.stringify({ ...JSON.parse(enableBody), never_expires: true });
  const selectedBody = neverExpires ? permanentBody : enableBody;
  const state = {
    available: true,
    can_authorize: true,
    current_policy_version: 3,
    can_enable: true,
    enabled: false,
    configured: false,
    expires_at: 1800000000,
    enable_body: enableBody,
    permanent_enable_body: permanentBody,
    never_expires: false,
    disable_body: disableBody,
  };
  const writes: { body: unknown; proof: string | null }[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input);
      if (path.endsWith("/downstream/channels")) return response(200, { data: [] })
      if (path.endsWith("/strategy/overview"))
        {return response(200, {
          data: {
            policy: { mode: "execute", version: 3 },
            native_routing_ready: true,
            native_automation: { ...state },
          },
        });}
      if (path.includes("/strategy/plans?") || path.includes("/strategy/executions?"))
        {return response(200, { data: [] });}
      if (path.endsWith("/strategy/native-automation") && options.method !== "POST")
        {return response(200, { data: { ...state } });}
      const proof = new Headers(options.headers).get("X-Security-Proof");
      if (!proof)
        {return response(403, {
          code: "SECURITY_PROOF_REQUIRED",
          operation: { ...operation, method: "POST", path: "/api/strategy/native-automation" },
        });}
      writes.push({ body: options.body, proof });
      state.enabled = options.body === selectedBody;
      state.never_expires = state.enabled && neverExpires;
      state.expires_at = state.never_expires ? 0 : 1800000000;
      state.configured = state.enabled;
      return response(200, { data: { ...state } });
    }),
  );
  vi.spyOn(window.parent, "postMessage").mockImplementation((message) => {
    if (message.kind !== "upstreamops.verify") return;
    window.dispatchEvent(
      new MessageEvent("message", {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: "upstreamops.verify.result",
          requestId: message.requestId,
          proof: "automation-proof",
        },
      }),
    );
  });
  renderNativePage(<StrategyPage />);
  expect(await screen.findByText("自动路由未启用")).toBeInTheDocument();
  const permanent = screen.getByRole("checkbox", { name: rechargeI18n.t("Automatic routing authorization never expires") });
  expect(permanent).not.toBeChecked();
  if (neverExpires) fireEvent.click(permanent);
  fireEvent.click(await screen.findByRole("button", { name: "授权自动路由" }));
  const confirmation = await screen.findByRole("alertdialog");
  expect(confirmation).toHaveTextContent(rechargeI18n.t("Validity: {{validity}}", { validity: rechargeI18n.t(neverExpires ? "Valid indefinitely" : "30 days") }));
  if (neverExpires) {
    fireEvent.click(within(confirmation).getByRole("button", { name: "取消" }));
    expect(writes).toEqual([]);
    await waitFor(() => expect(screen.getByRole("button", { name: "授权自动路由" })).not.toBeDisabled());
    fireEvent.click(await screen.findByRole("button", { name: "授权自动路由" }));
  }
  fireEvent.click(await screen.findByRole("button", { name: "确认授权" }));
  expect(await screen.findByText("自动路由已授权")).toBeInTheDocument();
  expect(writes).toEqual([{ body: selectedBody, proof: "automation-proof" }]);
  if (neverExpires) expect(await screen.findByText(rechargeI18n.t("Authorization validity: {{validity}}; policy changes require authorization again.", { validity: rechargeI18n.t("Valid indefinitely") }))).toBeVisible();
  fireEvent.click(await screen.findByRole("button", { name: "停用自动路由" }));
  fireEvent.click(await screen.findByRole("button", { name: "确认停用" }));
  expect(await screen.findByText("自动路由未启用")).toBeInTheDocument();
  expect(writes).toEqual([
    { body: selectedBody, proof: "automation-proof" },
    { body: disableBody, proof: "automation-proof" },
  ]);
});

it("keeps automatic routing disabled until an executable policy is saved", async () => {
  setNativeAuth(true);
  const fetchHTTP = vi.fn(async (input: string | URL | Request) => {
    if (String(input).endsWith("/strategy/overview"))
      {return response(200, {
        data: {
          policy: { mode: "recommend", version: 3 },
          native_routing_ready: true,
          native_automation: {
            available: true,
            can_enable: false,
            enabled: false,
            configured: false,
          },
        },
      });}
    return response(200, { data: [] });
  });
  vi.stubGlobal("fetch", fetchHTTP);
  renderNativePage(<StrategyPage />);
  await waitFor(() => expect(screen.getByRole("button", { name: "授权自动路由" })).toBeDisabled());
  expect(
    fetchHTTP.mock.calls.some(([path]) => String(path).endsWith("/strategy/native-automation")),
  ).toBe(false);
});


it('recovers the exact pricing command with a fresh proof after an uncertain result', async () => {
  setNativeAuth(true)
  const writes: { path: string; body: string; proof: string }[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    if (!options.method) return response(200, { data: { group_ratios: { default: 1, vip: 2 }, version: 'a'.repeat(64) } })
    const proof = new Headers(options.headers).get('X-Security-Proof')
    if (!proof) return response(403, { code: 'SECURITY_PROOF_REQUIRED', operation: { ...operation, method: 'PATCH', path: path.endsWith('group-ratio-recover') ? '/api/downstream/group-ratio-recover' : '/api/downstream/group-ratio-control' } })
    writes.push({ path, body: String(options.body), proof })
    if (writes.length === 1) return response(503, { error: '倍率结果尚未确认' })
    return response(200, { data: { committed: true, verified: false, cache_synced: true } })
  }))
  let proofs = 0
  vi.spyOn(window.parent, 'postMessage').mockImplementation((message) => {
    if (message.kind !== 'upstreamops.verify') return
    window.dispatchEvent(new MessageEvent('message', { origin: window.location.origin, source: window.parent, data: { kind: 'upstreamops.verify.result', requestId: message.requestId, proof: `pricing-proof-${++proofs}` } }))
  })
  const onClose = vi.fn()
  render(<NativeGroupRatioControl group='default' onClose={onClose} onUpdated={vi.fn()} />)
  await waitFor(() => expect(screen.getByLabelText('收费倍率')).toHaveValue('1'))
  fireEvent.change(screen.getByLabelText('收费倍率'), { target: { value: '1.25' } })
  fireEvent.click(screen.getByRole('button', { name: '验证并保存倍率' }))
  await screen.findByText('确认调整分组收费倍率')
  expect(writes).toHaveLength(0)
  fireEvent.click(screen.getByRole('button', { name: '确认', exact: true }))
  await screen.findByText('倍率结果尚未确认')
  expect(screen.getByLabelText('收费倍率')).toBeDisabled()
  expect(JSON.parse(writes[0].body).group_ratios).toEqual({ expected_version: 'a'.repeat(64), values: { default: 1.25 } })
  fireEvent.click(screen.getByRole('button', { name: '验证并恢复命令' }))
  await screen.findByText('原命令已提交，但倍率后来发生变化。请重新读取，当前设置不会被覆盖。')
  expect(writes).toHaveLength(2)
  expect(writes[1].path).toMatch(/group-ratio-recover$/)
  expect(writes[1].body).toBe(writes[0].body)
  expect(writes[1].proof).not.toBe(writes[0].proof)
  expect(onClose).not.toHaveBeenCalled()
})

it('rejects nonpositive pricing and cancels confirmation without sending a write', async () => {
  const fetchPricing = vi.fn().mockResolvedValue(response(200, { data: { group_ratios: { default: 1 }, version: 'a'.repeat(64) } }))
  vi.stubGlobal('fetch', fetchPricing)
  render(<NativeGroupRatioControl group='default' onClose={vi.fn()} onUpdated={vi.fn()} />)
  await waitFor(() => expect(screen.getByLabelText('收费倍率')).toHaveValue('1'))
  fireEvent.change(screen.getByLabelText('收费倍率'), { target: { value: '0' } })
  fireEvent.click(screen.getByRole('button', { name: '验证并保存倍率' }))
  await screen.findByText('倍率必须大于 0 且不超过 1000000')
  fireEvent.change(screen.getByLabelText('收费倍率'), { target: { value: '1.5' } })
  fireEvent.click(screen.getByRole('button', { name: '验证并保存倍率' }))
  await screen.findByText('确认调整分组收费倍率')
  fireEvent.click(screen.getByRole('button', { name: '取消', exact: true }))
  await waitFor(() => expect(screen.getByLabelText('收费倍率')).toBeEnabled())
  expect(fetchPricing).toHaveBeenCalledTimes(1)
})

it('does not create an implicit pricing group when the host has no explicit ratio', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(200, { data: { group_ratios: { vip: 2 }, version: 'a'.repeat(64) } })))
  render(<NativeGroupRatioControl group='default' onClose={vi.fn()} onUpdated={vi.fn()} />)
  await screen.findByText('该分组没有显式倍率，请在 NewAPI 分组设置中配置')
  expect(screen.getByRole('button', { name: '验证并保存倍率' })).toBeDisabled()
})


it('confirms the migrated restoration baseline and recovers the exact temporary command', async () => {
 setNativeAuth(true)
 const writes: {path:string;body:string;proof:string}[] = []
 vi.stubGlobal('fetch',vi.fn(async(input:string|URL|Request,options:RequestInit={})=>{
  const path=String(input)
  if(!options.method) return response(200,{data:path.endsWith('temporary-group-ratios')?[]:{group_ratios:{default:2},version:'b'.repeat(64)}})
  const proof=new Headers(options.headers).get('X-Security-Proof')
  if(!proof) return response(403,{code:'SECURITY_PROOF_REQUIRED',operation:{...operation,method:'POST',path:path.endsWith('recover')?'/api/downstream/native-temporary-ratio-recover':'/api/downstream/native-temporary-ratio'}})
  writes.push({path,body:String(options.body),proof})
  if(writes.length===1) return response(503,{error:'临时倍率结果尚未确认'})
  return response(200,{data:{committed:true,verified:true,cache_synced:true}})
 }))
 let count=0
 vi.spyOn(window.parent,'postMessage').mockImplementation(message=>{
  if(message.kind!=='upstreamops.verify')return
  window.dispatchEvent(new MessageEvent('message',{origin:window.location.origin,source:window.parent,data:{kind:'upstreamops.verify.result',requestId:message.requestId,proof:`temporary-proof-${++count}`}}))
 })
 const close=vi.fn()
 const legacy={group:'default',original_ratio:1,temporary_ratio:2,status:'active'} as TemporaryGroupRatio
 render(<NativeGroupRatioControl temporary group='default' legacy={legacy} onClose={close} onUpdated={vi.fn()}/>)
 await waitFor(()=>expect(screen.getByLabelText('收费倍率')).toHaveValue('2'))
 fireEvent.change(screen.getByLabelText('利润率低于（%，留空不启用）'),{target:{value:'5'}})
 fireEvent.click(screen.getByRole('button',{name:'验证并保存倍率'}))
 await screen.findByText('确认临时收费倍率')
 expect(writes).toHaveLength(0)
 fireEvent.click(screen.getByRole('button',{name:'确认',exact:true}))
 await screen.findByText('临时倍率结果尚未确认')
 expect(JSON.parse(writes[0].body)).toMatchObject({operation:'apply',group:'default',ratio:2,original_ratio:1,margin_threshold:0.05,expected_version:'b'.repeat(64)})
 expect(screen.getByLabelText('收费倍率')).toBeDisabled()
 fireEvent.click(screen.getByRole('button',{name:'验证并恢复命令'}))
 await waitFor(()=>expect(close).toHaveBeenCalledTimes(1))
 expect(writes[1].body).toBe(writes[0].body)
 expect(writes[1].proof).not.toBe(writes[0].proof)
 expect(writes[1].path).toMatch(/native-temporary-ratio-recover$/)
})

it('cancels a native temporary lease with its exact identity and current pricing version', async()=>{
 const lease={group:'default',original_ratio:1,temporary_ratio:2,status:'active',native_lease_id:'approved-lease-123',margin_threshold:0,expires_at:'2099-01-01T01:00:00Z'}
 const bodies:string[]=[]
 vi.stubGlobal('fetch',vi.fn(async(input:string|URL|Request,options:RequestInit={})=>{
  if(!options.method)return response(200,{data:String(input).endsWith('temporary-group-ratios')?[lease]:{group_ratios:{default:2},version:'c'.repeat(64)}})
  bodies.push(String(options.body));return response(200,{data:{committed:true,verified:true,cache_synced:true}})
 }))
 render(<NativeGroupRatioControl temporary group='default' onClose={vi.fn()} onUpdated={vi.fn()}/>)
 const button=await screen.findByRole('button',{name:'验证并恢复原倍率'})
 fireEvent.click(button)
 await screen.findByText('确认恢复原收费倍率')
 fireEvent.click(screen.getByRole('button',{name:'确认',exact:true}))
 await waitFor(()=>expect(bodies).toHaveLength(1))
 expect(JSON.parse(bodies[0])).toMatchObject({operation:'cancel',group:'default',lease_id:'approved-lease-123',expected_version:'c'.repeat(64)})
 expect(JSON.parse(bodies[0])).not.toHaveProperty('ratio')
 expect(JSON.parse(bodies[0])).not.toHaveProperty('expires_at')
})

it.each([false, true])("requires exact host verification to enable and revoke automatic pricing (never expires: %s)", async (neverExpires) => {
  setNativeAuth(true);
  const enableBody = JSON.stringify({
    enabled: true,
    policy_id: 1,
    policy_version: 3,
    policy_hash: "a".repeat(64),
 limits: { default: { max_raise_pct: 0.05, max_lower_pct: 0.02 } },
  });
  const disableBody = JSON.stringify({
    enabled: false,
    policy_id: 1,
    policy_version: 3,
    policy_hash: "a".repeat(64),
 limits: { default: { max_raise_pct: 0.05, max_lower_pct: 0.02 } },
  });
  const permanentBody = JSON.stringify({ ...JSON.parse(enableBody), never_expires: true });
  const selectedBody = neverExpires ? permanentBody : enableBody;
  const state = {
    available: true,
    can_authorize: true,
    current_policy_version: 3,
    can_enable: true,
    enabled: false,
    configured: false,
    expires_at: 1800000000,
    enable_body: enableBody,
    permanent_enable_body: permanentBody,
    never_expires: false,
    disable_body: disableBody,
  };
  const writes: { body: unknown; proof: string | null }[] = [];
  vi.stubGlobal(
    "fetch",
    vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
      const path = String(input);
      if (path.endsWith("/downstream/channels")) return response(200, { data: [] })
      if (path.endsWith("/strategy/overview"))
        {return response(200, {
          data: {
            policy: { mode: "execute", version: 3 },
            native_routing_ready: true, native_pricing_ready: true, native_pricing_allowed: true,
            native_pricing_automation: { ...state },
          },
        });}
      if (path.includes("/strategy/plans?") || path.includes("/strategy/executions?"))
        {return response(200, { data: [] });}
      if (path.endsWith("/strategy/native-pricing-automation") && options.method !== "POST")
        {return response(200, { data: { ...state } });}
      const proof = new Headers(options.headers).get("X-Security-Proof");
      if (!proof)
        {return response(403, {
          code: "SECURITY_PROOF_REQUIRED",
          operation: { ...operation, method: "POST", path: "/api/strategy/native-pricing-automation" },
        });}
      writes.push({ body: options.body, proof });
      state.enabled = options.body === selectedBody;
      state.never_expires = state.enabled && neverExpires;
      state.expires_at = state.never_expires ? 0 : 1800000000;
      state.configured = state.enabled;
      return response(200, { data: { ...state } });
    }),
  );
  vi.spyOn(window.parent, "postMessage").mockImplementation((message) => {
    if (message.kind !== "upstreamops.verify") return;
    window.dispatchEvent(
      new MessageEvent("message", {
        origin: window.location.origin,
        source: window.parent,
        data: {
          kind: "upstreamops.verify.result",
          requestId: message.requestId,
          proof: "pricing-automation-proof",
        },
      }),
    );
  });
  renderNativePage(<StrategyPage />);
  expect(await screen.findByText("自动调价未启用")).toBeInTheDocument();
  const permanent = screen.getByRole("checkbox", { name: rechargeI18n.t("Automatic pricing authorization never expires") });
  expect(permanent).not.toBeChecked();
  if (neverExpires) fireEvent.click(permanent);
  fireEvent.click(await screen.findByRole("button", { name: "授权自动调价" }));
  expect(await screen.findByText(/default：单次涨幅 5/)).toBeVisible();
  const confirmation = screen.getByRole("alertdialog");
  expect(confirmation).toHaveTextContent(rechargeI18n.t("Validity: {{validity}}", { validity: rechargeI18n.t(neverExpires ? "Valid indefinitely" : "30 days") }));
  if (neverExpires) {
    fireEvent.click(within(confirmation).getByRole("button", { name: "取消" }));
    expect(writes).toEqual([]);
    await waitFor(() => expect(screen.getByRole("button", { name: "授权自动调价" })).not.toBeDisabled());
    fireEvent.click(await screen.findByRole("button", { name: "授权自动调价" }));
  }
 fireEvent.click(await screen.findByRole("button", { name: "确认授权" }));
  expect(await screen.findByText("自动调价已授权")).toBeInTheDocument();
  expect(writes).toEqual([{ body: selectedBody, proof: "pricing-automation-proof" }]);
  if (neverExpires) expect(await screen.findByText(rechargeI18n.t("Authorization validity: {{validity}}; policy or group scope changes require authorization again.", { validity: rechargeI18n.t("Valid indefinitely") }))).toBeVisible();
  fireEvent.click(await screen.findByRole("button", { name: "停用自动调价" }));
  fireEvent.click(await screen.findByRole("button", { name: "确认停用" }));
  expect(await screen.findByText("自动调价未启用")).toBeInTheDocument();
  expect(writes).toEqual([
    { body: selectedBody, proof: "pricing-automation-proof" },
    { body: disableBody, proof: "pricing-automation-proof" },
  ]);
});


it.each([
  { can_authorize: false, can_enable: true },
  { can_authorize: true, can_enable: false },
])('keeps automatic pricing approval disabled when host permissions or policy are unavailable: %j', async (gate) => {
  setNativeAuth(true)
  const fetchHTTP = vi.fn(async (input: string | URL | Request) => {
    if (String(input).endsWith('/strategy/overview')) {return response(200, { data: {
      policy: { mode: 'execute', version: 3 }, native_routing_ready: true, native_pricing_ready: true, native_pricing_allowed: true,
      native_pricing_automation: { available: true, configured: true, enabled: false, ...gate },
    } })}
    return response(200, { data: [] })
  })
  vi.stubGlobal('fetch', fetchHTTP)
  renderNativePage(<StrategyPage />)
  expect(await screen.findByRole('button', { name: '授权自动调价' })).toBeDisabled()
  if (!gate.can_authorize) expect(screen.queryByRole('button', { name: '停用自动调价' })).toBeNull()
  expect(fetchHTTP.mock.calls.some(([path]) => String(path).endsWith('/strategy/native-pricing-automation'))).toBe(false)
})

it('shows scoped margin reads without fetching shared downstream configuration or exposing refresh operations', async () => {
  setNativeAuth(true)
  const reads: string[] = []
  vi.stubGlobal('fetch', vi.fn(async (input: string | URL | Request, options: RequestInit = {}) => {
    const path = String(input)
    reads.push(path)
    expect(options.method ?? 'GET').toBe('GET')
    if (path.includes('/margins/summary')) return response(200, { data: { revenue: 5, cost: 2 } })
    return response(200, { data: [] })
  }))
  renderNativePage(<DownstreamPage />, { ...nativeMe, is_super_admin: false, permissions: ['margins:read'], native_partial_scope: true })
  expect(await screen.findByText('渠道经营分析')).toBeVisible()
  await waitFor(() => expect(reads.some(path => path.includes('/margins/summary'))).toBe(true))
  expect(screen.getByRole('button', { name: '刷新当前小时' })).toBeDisabled()
  expect(screen.getByRole('button', { name: '清算今日' })).toBeDisabled()
  expect(screen.queryByText('实例设置')).not.toBeInTheDocument()
  expect(reads.some(path => path.endsWith('/downstream'))).toBe(false)
})
