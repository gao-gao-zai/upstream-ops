import fs from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

import type { Plugin } from 'vite'

// Keep the worker self-contained. Check local dictionaries against the UI
// at build time and bundle only keys used by this release.
export function rechargeLocales(): Plugin {
  const frontend = fileURLToPath(new URL('../', import.meta.url))
  const prefix = '\0upstreamops-locales:'
  const localePaths = new Map<string, string>()
  return {
    name: 'upstreamops-recharge-locales',
    enforce: 'pre',
    async resolveId(source, importer) {
      if (!source.endsWith('.json?upstreamops-recharge')) return null
      const resolved = await this.resolve(source.split('?')[0], importer, {
        skipSelf: true,
      })
      if (!resolved) return null
      const id = `${prefix}${path.basename(resolved.id, '.json')}`
      localePaths.set(id, resolved.id)
      return id
    },
    async load(id) {
      if (!id.startsWith(prefix)) return null
      const localePath = localePaths.get(id)
      if (!localePath) return null
      this.addWatchFile(localePath)
      const keys = new Set<string>()
      for (const name of [
        'components/monitor/catfk-recharge.tsx',
        'components/monitor/channel-form-dialog.tsx',
        'components/monitor/channel-recharge-dialog.tsx',
        'app/health-page.tsx',
        'components/health/health-settings-sheet.tsx',
        'components/health/health-threshold-editor.tsx',
        'app/downstream-page.tsx',
        'components/auth/native-automation-warning.tsx',
        'app/strategy-page.tsx',
      ]) {
        const file = path.join(frontend, name)
        this.addWatchFile(file)
        const source = await fs.readFile(file, 'utf8')
        for (const match of source.matchAll(/\bt\(\s*['"]([^'"]+)['"]/g)) {
          keys.add(match[1])
        }
      }
      const resource = JSON.parse(await fs.readFile(localePath, 'utf8')) as {
        translation: Record<string, string>
      }
      const translation: Record<string, string> = {}
      for (const key of keys) {
        if (!(key in resource.translation)) {
          throw new Error(`Missing recharge translation: ${key} (${id})`)
        }
        translation[key] = resource.translation[key]
      }
      return `export default ${JSON.stringify({ translation })}`
    },
  }
}
