import i18next from 'i18next'
import { initReactI18next } from 'react-i18next'
import { convertDetectedLanguage, normalizeInterfaceLanguage } from './languages'

// Local snapshots contain the worker's NewAPI translations. Load only the
// selected language and fallback, without requiring a sibling host checkout.
const loaders = {
  en: () => import('./locales/en.json?upstreamops-recharge'),
  zhCN: () => import('./locales/zh.json?upstreamops-recharge'),
  zhTW: () => import('./locales/zh-TW.json?upstreamops-recharge'),
  fr: () => import('./locales/fr.json?upstreamops-recharge'),
  ja: () => import('./locales/ja.json?upstreamops-recharge'),
  ru: () => import('./locales/ru.json?upstreamops-recharge'),
  vi: () => import('./locales/vi.json?upstreamops-recharge'),
}

export const rechargeI18n = i18next.createInstance()
let detected = navigator.language
try { detected = localStorage.getItem('i18nextLng') || detected } catch { /* Browser storage may be unavailable. */ }
const language = normalizeInterfaceLanguage(convertDetectedLanguage(detected).split('-')[0])
void rechargeI18n.use(initReactI18next).init({
  lng: language,
  fallbackLng: 'en',
  supportedLngs: Object.keys(loaders),
  resources: {},
  interpolation: { escapeValue: false },
  react: { useSuspense: false, bindI18nStore: 'added' },
}).then(async () => {
  await Promise.all([...new Set([language, 'en'])].map(async (code) => {
    const load = loaders[code as keyof typeof loaders]
    const { default: resource } = await load()
    rechargeI18n.addResourceBundle(code, 'translation', resource.translation)
  }))
})
