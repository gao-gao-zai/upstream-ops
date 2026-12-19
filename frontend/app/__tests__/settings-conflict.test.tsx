import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import SettingsPage from '../settings-page'
import { setNativeAuth } from '@/lib/native-auth'

vi.mock('@/lib/auth-context', () => ({
  useAuth: () => ({ can: () => false, authProvider: 'newapi' }),
}))

afterEach(() => {
  setNativeAuth(false)
  vi.unstubAllGlobals()
})

function file(title: string) {
  return Response.json({ data: { config_path: 'config.yaml', config: {
    app: { title, notificationPrefix: 'fixture' },
    display: { rateChangesScope: 'all', channelRateScope: 'all' },
    auth: { enabled: true, username: 'admin', password: '', passwordConfigured: true, tokenSecret: '', sessionTTLHours: 24 },
    scheduler: { concurrency: 2, retention: {} },
    notifications: { delegatedEvents: [] },
    proxy: { enabled: false, protocol: 'http', host: '', username: '', password: '' },
    upstream: { timeoutSeconds: 30, userAgent: '' },
  } } })
}

it('requires an explicit fresh read and review after settings conflicts without losing a draft on failure or cancel', async () => {
  setNativeAuth(true)
  const writes: string[] = []
  let reads = 0
  vi.stubGlobal('fetch', async (url: string, init: RequestInit) => {
    if (init.method === 'PUT' || init.method === 'POST') {
      writes.push(init.method)
      const code = ['settings_changed', 'settings_busy', 'settings_saved_not_applied'][writes.length - 1]
      return Response.json({ code, error: 'conflict' }, { status: 409 })
    }
    if (url.endsWith('/settings/config')) return file('original')
    if (!url.endsWith('/settings/config?stable=true')) return Response.json({ data: [] })
    if (init.cache !== 'no-store') return file('cached')
    if (++reads === 1) return Response.json({ code: 'settings_busy', error: 'busy' }, { status: 409 })
    return file('server-' + reads)
  })
  render(<SettingsPage />)
  const buttons = (label: string) => screen.getAllByText(label, { selector: 'button' })
  const blocked = () => {
    for (const button of [...buttons('保存'), ...buttons('应用')]) expect(button).toBeDisabled()
  }
  const reload = async (choice: string) => {
    fireEvent.click(screen.getByRole('button', { name: '重新读取配置' }))
    const dialog = await screen.findByRole('alertdialog')
    fireEvent.click(within(dialog).getByRole('button', { name: choice }))
    await waitFor(() => expect(dialog).not.toBeInTheDocument())
  }
  fireEvent.change(await screen.findByDisplayValue('original'), { target: { value: 'draft' } })
  const password = screen.getByPlaceholderText('保持现有密码')
  fireEvent.change(password, { target: { value: 'unsaved' } })
  fireEvent.click(buttons('保存')[1])
  fireEvent.click(await screen.findByRole('button', { name: '重新读取配置' }))
  await waitFor(() => expect(screen.getByRole('button', { name: '重新读取配置' })).toBeEnabled())
  blocked()
  expect(screen.getByDisplayValue('draft')).toBeVisible()
  await reload('取消')
  expect(password).toHaveValue('unsaved')
  expect(screen.getByDisplayValue('draft')).toBeVisible()
  blocked()
  await reload('替换表单')
  expect(await screen.findByDisplayValue('server-3')).toBeVisible()
  expect(password).toHaveValue('')
  blocked()
  expect(writes).toEqual(['PUT'])
  for (const version of [4, 5]) {
    fireEvent.click(screen.getByRole('button', { name: '已核对' }))
    fireEvent.click(buttons('应用')[0])
    await screen.findByRole('button', { name: '重新读取配置' })
    blocked()
    await reload('替换表单')
    expect(await screen.findByDisplayValue('server-' + version)).toBeVisible()
    blocked()
  }
  expect(writes).toEqual(['PUT', 'POST', 'POST'])
})
