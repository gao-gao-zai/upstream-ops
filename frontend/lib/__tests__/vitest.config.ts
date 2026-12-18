import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { rechargeLocales } from '../../scripts/recharge-locales'

// Resolve tests and Radix against this repository's own React installation.
const repository = fileURLToPath(new URL('../../', import.meta.url))
const hostModules = path.join(repository, 'node_modules')
export default {
  root: repository,
  plugins: [rechargeLocales()],
  resolve: {
    alias: {
      '@': repository,
      vitest: path.join(hostModules, 'vitest/dist/index.js'),
      '@testing-library/react': path.join(
        hostModules,
        '@testing-library/react/dist/index.js'
      ),
      react: path.join(hostModules, 'react'),
      'react-dom': path.join(hostModules, 'react-dom'),
      // CommonJS requires bypass Vite aliases; pin the same renderer instance.
      'react-remove-scroll': path.join(hostModules, 'react-remove-scroll'),
      'use-sync-external-store': path.join(hostModules, 'use-sync-external-store'),
    },
    dedupe: ['react', 'react-dom'],
  },
  server: { fs: { allow: [repository] } },
  test: {
    environment: 'jsdom',
    server: {
      deps: {
        inline: [
          /@radix-ui/,
          /@floating-ui/,
          /lucide-react/,
          /react-router/,
          /sonner/,
          /@hookform/,
          /react-hook-form/,
          /react-i18next/,
        ],
      },
    },
    setupFiles: [
      path.join(repository, 'lib/__tests__/setup.ts'),
      path.join(repository, 'lib/__tests__/setup-i18n.ts'),
    ],
    include: ['{lib,components,app}/**/__tests__/*.test.{ts,tsx}'],
    restoreMocks: true,
    clearMocks: true,
    testTimeout: 20000,
  },
}
