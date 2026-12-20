import assert from 'node:assert/strict'
import { readFile, mkdir, writeFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import path from 'node:path'
// Run after building for / or /upstreamops-app/. All API calls use synthetic fixtures.
// Set PLAYWRIGHT_MODULE when using the build server's shared Playwright installation.
import { fileURLToPath } from 'node:url'

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE || 'playwright')
const frontend = fileURLToPath(new URL('../../', import.meta.url))
const base = path.join(frontend, 'dist')
const html = await readFile(path.join(base, 'index.html'), 'utf8')
const prefix = process.env.VITE_BASE || '/upstreamops-app/'
assert.ok(['/', '/upstreamops-app/'].includes(prefix))
assert.ok(html.includes(`src="${prefix}assets/`), 'bundle must match the requested mount')
const managed = prefix !== '/'
const out =
  process.env.HEALTH_UI_ARTIFACTS ||
  path.join(frontend, 'test-results/health-settings')
await mkdir(out, { recursive: true })
const threshold = {
  evaluation_window_seconds: 300,
  observation_filter: {
    ignored_status_codes: [400, 401, 403, 404, 422, 429],
    ignore_client_cancelled: true,
  },
  unknown: { stale_after_seconds: 600, minimum_samples: 3 },
  open: {
    availability_enter: 0.6,
    minimum_samples: 10,
    consecutive_failures: 5,
    consecutive_auth_failures: 3,
    consecutive_quota_failures: 3,
    enter_for_seconds: 30,
  },
  degraded: {
    availability_enter: 0.9,
    minimum_samples: 5,
    minimum_failures: 3,
    ttft_enter_ms: 3000,
    enter_for_seconds: 30,
  },
  half_open: {
    open_cooldown_seconds: 60,
    consecutive_probe_successes: 2,
    observation_seconds: 60,
    maximum_failures: 1,
  },
  healthy: {
    availability_recover: 0.98,
    ttft_recover_ms: 2000,
    consecutive_successes: 3,
    recover_for_seconds: 30,
  },
}
const defaults = {
  id: 1,
  backfill_delay_seconds: 120,
  backfill_interval_healthy_seconds: 300,
  backfill_interval_degraded_seconds: 60,
  backfill_interval_open_seconds: 30,
  backfill_interval_half_open_seconds: 30,
  backfill_interval_unknown_seconds: 60,
  stale_after_seconds: 600,
  availability_degraded: 0.9,
  availability_open: 0.6,
  ttft_degraded_ms: 3000,
  poll_interval_seconds: 30,
  probe_concurrency: 3,
  probe_timeout_seconds: 30,
  collect_timeout_seconds: 180,
  thresholds: threshold,
  policy_version: 1,
}
const targets = Array.from({ length: 28 }, (_, i) => ({
  id: i + 1,
  downstream_id: 1,
  downstream_channel_id: i + 101,
  name: `渠道 ${String(i + 1).padStart(2, '0')}`,
  remote_status: 1,
  enabled: true,
  backfill_delay_seconds: 120,
  stale_after_seconds: 600,
  availability_degraded: 0.9,
  availability_open: 0.6,
  ttft_degraded_ms: 3000,
  poll_interval_seconds: 30,
  effective_thresholds: threshold,
  strategy_healthy_states: [],
  probe_plan_id: null,
  auto_backfill_enabled: false,
  backfill_model: '',
  backfill_api_format: '',
  backfill_probe_group: '',
  downstream_groups: ['GPT'],
  upstream_channel_id: 1,
  upstream_channel_name: '上游甲',
  upstream_key_id: 11,
  upstream_key_name: '业务 Key',
  upstream_group: '标准组',
  last_seen_at: new Date().toISOString(),
}))
const plans = [
  {
    id: 1,
    name: '甲线路探测',
    enabled: true,
    probe_only: true,
    upstream_channel_id: 1,
    upstream_channel_name: '上游甲',
    upstream_key_id: 11,
    model: 'gpt-4.1-mini',
    api_format: 'openai_chat',
  },
  {
    id: 2,
    name: '乙线路探测',
    enabled: false,
    probe_only: true,
    upstream_channel_id: 2,
    upstream_channel_name: '上游乙',
    upstream_key_id: 22,
    model: 'gpt-4.1-mini',
    api_format: 'openai_chat',
  },
]
const sources = [
  {
    channel_id: 1,
    channel_name: '上游甲',
    channel_type: 'newapi',
    error: 'HTTP 429',
    groups: [{ id: 1, name: '标准组', ratio: 1 }],
    keys: [
      {
        id: 11,
        name: '业务 Key',
        status: 'active',
        group_id: 1,
        group_name: '标准组',
      },
    ],
  },
  {
    channel_id: 2,
    channel_name: '上游乙',
    channel_type: 'newapi',
    groups: [],
    keys: [],
    error: '模拟上游乙来源加载失败',
  },
]
const overview = {
  start: new Date().toISOString(),
  end: new Date().toISOString(),
  channels: [],
  groups: [],
  invalid_groups: [],
  trend: [],
  total_availability_trend: [],
  summary: {
    healthy: 0,
    degraded: 0,
    open: 0,
    half_open: 0,
    unknown: 0,
    request_count: 0,
    ignored_count: 0,
  },
}
const server = createServer(async (req, res) => {
  try {
    const pathname = new URL(req.url, 'http://localhost').pathname.replace(
      /^\/upstreamops-app\//,
      '/'
    )
    const file = pathname.startsWith('/assets/')
      ? path.join(base, pathname)
      : path.join(base, 'index.html')
    const mime = {
      '.js': 'text/javascript',
      '.css': 'text/css',
      '.woff2': 'font/woff2',
    }
    res.setHeader('Content-Type', mime[path.extname(file)] || 'text/html')
    res.end(await readFile(file))
  } catch {
    res.statusCode = 404
    res.end()
  }
})
await new Promise((r) => server.listen(0, '127.0.0.1', r))
const origin = `http://127.0.0.1:${server.address().port}`
const browser = await chromium.launch({
  headless: true,
  executablePath: process.env.CHROME_BIN || undefined,
  args: ['--no-sandbox'],
})
const findings = []
const translations = JSON.parse(
  await readFile(
    path.resolve(frontend, 'lib/locales/zh.json'),
    'utf8'
  )
).translation
const t = (key) => translations[key] ?? key
try {
  for (const [name, viewport, locale = 'zh-CN'] of [
    ['desktop', { width: 1440, height: 1000 }],
    ['mobile', { width: 390, height: 844 }],
    ['tablet', { width: 768, height: 1024 }],
    ['reader', { width: 768, height: 1024 }],
    ['english', { width: 390, height: 844 }, 'en-US'],
    ...(managed ? [['partial', { width: 390, height: 844 }]] : []),
  ]) {
    const partial = name === 'partial'
    const ctx = await browser.newContext({ viewport, locale })
    const requests = []
    const stored = structuredClone({ defaults, targets, probe_plans: plans })
    const errors = []
    await ctx.route('**/*', async (route) => {
      const req = route.request(),
        u = new URL(req.url())
      if (u.origin !== origin) return route.abort()
      const p = u.pathname.replace(/^\/upstreamops-app/, '')
      if (!p.startsWith('/api/')) return route.continue()
      if (!u.pathname.startsWith(`${prefix}api/`)) {
        errors.push(`Wrong API mount: ${u.pathname}`)
        return route.abort()
      }
      requests.push({
        method: req.method(),
        path: p,
        query: u.search,
        body: req.postData() ? req.postDataJSON() : null,
      })
      let data = []
      if (p === '/api/auth/me') {
        data = {
          username: 'fixture',
          permissions: name === 'reader'
            ? ['health:read']
            : ['health:read', 'health:manage', 'health:operate'],
          ...(managed && {
            auth_provider: 'newapi',
            native_user_id: 17,
            native_partial_scope: partial,
          }),
        }
      } else if (p === '/api/health/settings') {
        if (req.method() === 'PUT') {
          const updates = req.postDataJSON()
          stored.targets = stored.targets.map((target) => ({
            ...target,
            probe_plan_id: updates.channels.find(
              (item) => item.id === target.id
            ).probe_plan_id,
          }))
        }
        data = req.method() === 'PUT' ? {} : stored
      } else if (p === '/api/health/probe-sources') {
        data = sources.filter(
          (source) =>
            !u.searchParams.has('channel_id') ||
            String(source.channel_id) === u.searchParams.get('channel_id')
        )
        if (u.searchParams.get('groups_only') === 'true') {
          data = data.map((source) => ({
            ...source,
            keys: [],
            error: undefined,
          }))
        }
      } else if (p.startsWith('/api/health/overview')) data = overview
      else if (p === '/api/health/settings/preview') {
        data = {
          changed: 0,
          pending: 0,
          open: 0,
          degraded: 0,
          healthy: 28,
          unknown: 0,
          items: [],
        }
      } else if (p === '/api/health/probe-plans/dedicated') {
        const input = req.postDataJSON()
        const plan = {
          ...plans[0],
          ...input,
          id: 42,
          upstream_key_id: 42,
          upstream_key_name: '渠道 01 专用 Key',
        }
        stored.probe_plans.push(plan)
        data = {
          plan,
          key: {
            id: 42,
            name: plan.upstream_key_name,
            group_id: 1,
            group_name: '标准组',
          },
        }
      } else if (req.method() === 'PUT' && p.startsWith('/api/health/probe-plans/')) {
        // Saving reloads settings to refresh managed keys. The following GET
        // must reflect the saved plan, just as it would on a real server.
        const id = Number(p.split('/').at(-1))
        const existing = stored.probe_plans.find((item) => item.id === id)
        assert(existing, 'updated plan must exist')
        Object.assign(existing, req.postDataJSON())
        data = existing
      } else if (p === '/api/health/probe-keys') {
        data = {
          id: 99,
          name: '新专用 Key',
          status: 'active',
          group_id: 1,
          group_name: '标准组',
        }
      }
      await route.fulfill({
        status: 200,
        contentType: 'application/json',
        body: JSON.stringify({ data }),
      })
    })
    const page = await ctx.newPage()
    page.on('pageerror', (e) => errors.push(e.message))
    await page.goto(`${origin}${prefix}health`)
    if (name === 'reader') {
      const collect = page.getByRole('button', { name: '立即采集', exact: true })
      await collect.waitFor()
      assert(await collect.isDisabled())
      await page.getByRole('button', { name: '健康配置', exact: true }).click()
      const settings = page.getByRole('dialog')
      await settings.getByText('渠道 01', { exact: true }).waitFor()
      const save = settings.getByRole('button', { name: t('Save settings'), exact: true })
      assert(await save.isDisabled())
      await save.evaluate((button) => button.form.requestSubmit())
      assert(!requests.some((r) => r.method !== 'GET'))
      assert.deepEqual(errors, [])
      findings.push({ viewport: name, prefix, read_without_collection: true })
      await ctx.close()
      continue
    }
    if (partial) {
      for (const label of ['健康配置', '打开设置', '立即采集']) {
        const button = page.getByRole('button', { name: label, exact: true })
        await button.waitFor()
        assert(await button.isDisabled(), label)
      }
      assert(!requests.some((r) => r.path === '/api/health/settings' || r.method !== 'GET'))
      assert.deepEqual(errors, [])
      findings.push({ viewport: name, prefix, partial_scope_protected: true })
      await ctx.close()
      continue
    }
    await page.getByRole('button', { name: '健康配置', exact: true }).click()
    const sheet = page.getByRole('dialog', { name: '健康监控配置' })
    await sheet.getByText('渠道 01', { exact: true }).waitFor()
    await page.waitForFunction(() => {
      const bounds = document
        .querySelector('[data-slot="sheet-content"]')
        ?.getBoundingClientRect()
      return bounds && bounds.x >= -1 && bounds.right <= window.innerWidth + 1
    })
    await page.screenshot({
      animations: 'disabled',
      path: `${out}/${name}-channels.png`,
    })
    assert(
      !requests.some((r) => r.path === '/api/health/probe-sources'),
      'opening must not contact upstream sources'
    )
    if (name === 'english') {
      const save = sheet.getByRole('button', { name: 'Save settings', exact: true })
      await save.waitFor()
      assert(await sheet.evaluate((el) => el.scrollWidth <= el.clientWidth + 1))
      assert.deepEqual(errors, [])
      findings.push({ viewport: name, prefix, english_save_visible: true })
      await ctx.close()
      continue
    }
    const footer = await sheet
      .getByRole('button', { name: t('Save settings'), exact: true })
      .boundingBox()
    assert(
      footer.y >= 0 && footer.y + footer.height <= viewport.height,
      'save must stay visible'
    )
    assert(
      await sheet.evaluate((el) => el.scrollWidth <= el.clientWidth + 1),
      'sheet must not overflow horizontally'
    )
    const policyButton = sheet.getByRole('button', {
      name: t('Edit policy for {{name}}').replace('{{name}}', '渠道 01'),
      exact: true,
    })
    await policyButton.click()
    const policy = page.getByRole('dialog', { name: '渠道 01 的渠道策略' })
    await policy.waitFor()
    await page.screenshot({
      animations: 'disabled',
      path: `${out}/${name}-policy.png`,
    })
    const bounds = await policy.boundingBox()
    assert(bounds.x >= 0 && bounds.x + bounds.width <= viewport.width + 1)
    await policy
      .getByRole('switch', {
        name: t('Override collection interval'),
        exact: true,
      })
      .click()
    await policy.getByLabel('采集间隔（秒）', { exact: true }).fill('60')
    await policy
      .getByRole('switch', {
        name: t('Override health thresholds'),
        exact: true,
      })
      .click()
    await policy
      .getByRole('button', {
        name: t('Reset health thresholds only'),
        exact: true,
      })
      .click()
    assert.equal(
      await policy.getByLabel('采集间隔（秒）', { exact: true }).inputValue(),
      '60'
    )
    await policy
      .getByRole('button', { name: t('Back to channels'), exact: true })
      .click()
    await policy.waitFor({ state: 'hidden' })
    await page.waitForFunction(
      (label) => document.activeElement?.getAttribute('aria-label') === label,
      t('Edit policy for {{name}}').replace('{{name}}', '渠道 01')
    )
    const monitor = sheet.getByRole('switch', { name: '渠道 01 监控开关' })
    await monitor.click()
    await page.keyboard.press('Escape')
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Keep editing'), exact: true })
      .click()
    assert.equal(await monitor.getAttribute('data-state'), 'unchecked')
    await sheet.getByRole('tab', { name: '探测计划', exact: true }).click()
    await sheet
      .getByRole('button', { name: '编辑 甲线路探测', exact: true })
      .click()
    const plan = page.getByRole('dialog', { name: '编辑探测计划' })
    await plan.getByLabel(t('Plan name'), { exact: true }).fill('保存后的计划')
    await page.keyboard.press('Escape')
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Keep editing'), exact: true })
      .click()
    const beforePlan = requests.length
    await plan
      .getByRole('button', { name: t('Save plan now'), exact: true })
      .click()
    await plan.waitFor({ state: 'hidden' })
    const planWrites = requests
      .slice(beforePlan)
      .filter((r) => r.method !== 'GET')
    assert(planWrites.some((r) => r.path === '/api/health/probe-plans/1'))
    assert(!planWrites.some((r) => r.path === '/api/health/settings'))
    await sheet
      .getByRole('button', { name: '编辑 保存后的计划', exact: true })
      .click()
    await plan
      .getByRole('button', {
        name: t('Load upstream groups and keys'),
        exact: true,
      })
      .click()
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Load sources'), exact: true })
      .click()
    await plan
      .getByText(t('Some upstream sources are unavailable'), { exact: true })
      .waitFor()
    assert(
      requests
        .filter((r) => r.path === '/api/health/probe-sources')
        .every((r) => r.query === '?channel_id=1')
    )
    await plan.getByText(/HTTP 429/).waitFor()
    await plan.getByLabel(t('Provider key budget'), { exact: true }).fill('1')
    await plan
      .getByRole('button', { name: '生成专用 Key', exact: true })
      .click()
    assert(!requests.some((r) => r.path === '/api/health/probe-keys'))
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Create key now'), exact: true })
      .click()
    await plan.getByText(t('Keys already created'), { exact: true }).waitFor()
    await plan
      .getByRole('button', { name: t('Close editor'), exact: true })
      .click()
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Discard changes'), exact: true })
      .click()
    await plan.waitFor({ state: 'hidden' })
    assert(
      !requests.some((r) => r.method === 'DELETE'),
      'cancel must not silently delete created keys'
    )
    await sheet.getByRole('tab', { name: '渠道', exact: true }).click()
    await sheet
      .getByRole('combobox', {
        name: t('Probe plan for {{name}}').replace('{{name}}', '渠道 01'),
        exact: true,
      })
      .click()
    await page
      .getByRole('option', { name: '创建当前分组专用 Key', exact: true })
      .click()
    const dedicated = page.getByRole('dialog', {
      name: '创建专用探测 Key',
      exact: true,
    })
    await dedicated
      .getByRole('button', { name: t('Reload upstream groups'), exact: true })
      .click()
    await page
      .getByRole('alertdialog')
      .getByRole('button', { name: t('Load sources'), exact: true })
      .click()
    await dedicated
      .getByRole('button', { name: '创建并选中', exact: true })
      .waitFor({ state: 'visible' })
    await dedicated.getByLabel(t('Provider key budget'), { exact: true }).fill('1')
    await page.waitForFunction(() =>
      [...document.querySelectorAll('button')].some(
        (button) =>
          button.textContent?.trim() === '创建并选中' && !button.disabled
      )
    )
    assert(
      requests.findLast((r) => r.path === '/api/health/probe-sources').query ===
        '?channel_id=1&groups_only=true'
    )
    await page.screenshot({
      animations: 'disabled',
      path: `${out}/${name}-dedicated-key.png`,
    })
    await dedicated
      .getByLabel('计划名称', { exact: true })
      .fill('渠道 01 专用探测')
    await dedicated
      .getByRole('button', { name: '创建并选中', exact: true })
      .click()
    await dedicated.waitFor({ state: 'hidden' })
    const assignedChannel = sheet.getByRole('group', {
      name: '渠道 01',
      exact: true,
    })
    const assignedPlan = assignedChannel.getByRole('combobox', {
      name: t('Probe plan for {{name}}').replace('{{name}}', '渠道 01'),
      exact: true,
    })
    assert.equal((await assignedPlan.textContent()).trim(), '渠道 01 专用探测')
    await assignedChannel
      .getByText(t('Probe assignment pending save'), { exact: true })
      .waitFor()
    await assignedChannel
      .getByText(
        t('Probe key: {{name}}').replace('{{name}}', '渠道 01 专用 Key'),
        { exact: true }
      )
      .waitFor()
    await assignedChannel.getByText('业务 Key', { exact: true }).waitFor()
    await assignedChannel.scrollIntoViewIfNeeded()
    await page.screenshot({
      animations: 'disabled',
      path: `${out}/${name}-probe-assignment-pending.png`,
    })
    await sheet
      .getByRole('checkbox', { name: '选择 渠道 01', exact: true })
      .click()
    await sheet
      .getByRole('textbox', { name: t('Search channels'), exact: true })
      .fill('102')
    assert(
      await sheet
        .getByRole('button', { name: t('Disable monitoring'), exact: true })
        .isDisabled(),
      'hidden selection must be cleared'
    )
    await sheet
      .getByRole('checkbox', { name: '选择 渠道 02', exact: true })
      .click()
    await sheet
      .getByRole('button', { name: t('Disable monitoring'), exact: true })
      .click()
    assert.equal(
      await sheet
        .getByRole('switch', { name: '渠道 02 监控开关' })
        .getAttribute('data-state'),
      'unchecked'
    )
    await sheet.getByRole('tab', { name: '高级策略', exact: true }).click()
    const number = sheet.getByLabel('无请求多久后开始探测（秒）', {
      exact: true,
    })
    await number.fill('')
    assert.equal(await number.inputValue(), '')
    const beforeInvalid = requests.length
    await sheet
      .getByRole('button', { name: t('Save settings'), exact: true })
      .click()
    assert(
      !requests
        .slice(beforeInvalid)
        .some((r) => r.path === '/api/health/settings' && r.method === 'PUT')
    )
    await number.fill('180')
    await sheet
      .getByRole('button', { name: t('Health state thresholds'), exact: true })
      .click()
    await sheet.getByLabel('保守可用率 ≤ (%)', { exact: true }).fill('65.5')
    await page.screenshot({
      animations: 'disabled',
      path: `${out}/${name}-advanced.png`,
    })
    await sheet
      .getByRole('button', { name: t('Save settings'), exact: true })
      .click()
    await sheet.waitFor({ state: 'hidden' })
    const saved = requests.findLast(
      (r) => r.path === '/api/health/settings' && r.method === 'PUT'
    ).body
    assert.equal(saved.defaults.thresholds.open.availability_enter, 0.655)
    assert.equal(saved.channels[0].overrides.poll_interval_seconds, 60)
    assert.equal(saved.channels[0].threshold_overrides, null)
    assert.equal(saved.channels[1].enabled, false)
    assert.equal(saved.channels[0].probe_plan_id, 42)
    await page.getByRole('button', { name: '健康配置', exact: true }).click()
    await sheet.waitFor({ state: 'visible' })
    await sheet
      .getByRole('group', { name: '渠道 01', exact: true })
      .getByText(t('Probe assignment saved'), { exact: true })
      .waitFor()
    assert.equal(
      (
        await sheet
          .getByRole('combobox', {
            name: t('Probe plan for {{name}}').replace('{{name}}', '渠道 01'),
            exact: true,
          })
          .textContent()
      ).trim(),
      '渠道 01 专用探测'
    )
    assert.deepEqual(errors, [])
    findings.push({
      prefix,
      viewport: name,
      no_automatic_provider_requests: true,
      footer_visible: true,
      no_horizontal_overflow: true,
      policy_modal_and_focus: true,
      draft_protection: true,
      separate_plan_save: true,
      explicit_key_creation: true,
      dedicated_plan_visible_before_reopening_selector: true,
      assignment_saved_and_reopened: true,
      source_failure_feedback: true,
      filtered_bulk_selection: true,
      independent_overrides: true,
      numeric_and_percentage_validation: true,
      browser_errors: errors,
    })
    process.stdout.write(`${name} passed\n`)
    await ctx.close()
  }
  await writeFile(
    `${out}/browser-results.json`,
    JSON.stringify(findings, null, 2)
  )
  process.stdout.write(`${JSON.stringify(findings, null, 2)}\n`)
} finally {
  await browser.close()
  await new Promise((r) => server.close(r))
}
