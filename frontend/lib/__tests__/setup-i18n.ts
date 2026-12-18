import { vi } from 'vitest'

// Component tests need a deterministic translator without background module
// loads outliving a test environment. Built dictionaries are exercised by the
// browser regression against the actual production bundle.
vi.mock('@/lib/i18n', async () => {
  const { default: i18next } = await import('i18next')
  const instance = i18next.createInstance()
  await instance.init({
    lng: 'en',
    resources: {},
    react: { useSuspense: false },
  })
  return { rechargeI18n: instance }
})
