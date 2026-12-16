/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest'

import { convertDetectedLanguage } from './languages'

describe('convertDetectedLanguage', () => {
  test('maps browser BCP-47 Chinese tags onto interface codes', () => {
    expect(convertDetectedLanguage('zh-TW')).toBe('zhTW')
    expect(convertDetectedLanguage('zh-HK')).toBe('zhTW')
    expect(convertDetectedLanguage('zh-MO')).toBe('zhTW')
    expect(convertDetectedLanguage('zh-Hant-TW')).toBe('zhTW')
    expect(convertDetectedLanguage('zh')).toBe('zhCN')
    expect(convertDetectedLanguage('zh-CN')).toBe('zhCN')
    expect(convertDetectedLanguage('zh-Hans')).toBe('zhCN')
  })

  test('keeps already-normalized interface codes stable (localStorage round-trip)', () => {
    // i18next caches `zhTW`/`zhCN` (the supportedLngs codes) to localStorage,
    // and the detector runs this converter on the cached value at every page
    // load — if `zhTW` does not survive the round-trip, a user who picked
    // Traditional Chinese is flipped to Simplified on the next load and the
    // cache is overwritten, making the flip permanent.
    expect(convertDetectedLanguage('zhTW')).toBe('zhTW')
    expect(convertDetectedLanguage('zhCN')).toBe('zhCN')
  })

  test('passes non-Chinese values through unchanged', () => {
    expect(convertDetectedLanguage('en')).toBe('en')
    expect(convertDetectedLanguage('fr-FR')).toBe('fr-FR')
    expect(convertDetectedLanguage('ja')).toBe('ja')
  })
})

async function loadFreshInterface() {
  vi.resetModules()
  vi.doMock('i18next', async (importOriginal) => {
    const actual = await importOriginal<typeof import('i18next')>()
    return { ...actual, default: actual.createInstance() }
  })
  return import('./config')
}

describe('interface language loading', () => {
  beforeEach(() => {
    vi.stubEnv('DEV', false)
    localStorage.clear()
    vi.spyOn(navigator, 'languages', 'get').mockReturnValue(['en-US'])
  })

  afterEach(() => {
    vi.unstubAllEnvs()
    vi.doUnmock('i18next')
    vi.doUnmock('./locales/fr.json')
    vi.doUnmock('../routeTree.gen')
    vi.doUnmock('@/lib/status-query')
    vi.doUnmock('react-dom/client')
    localStorage.clear()
    document.body.innerHTML = ''
  })

  test.each([
    ['en', 'Save'],
    ['zhCN', '保存'],
    ['zhTW', '儲存'],
    ['fr', 'Enregistrer'],
    ['ru', 'Сохранить'],
    ['ja', '保存'],
    ['vi', 'Lưu'],
  ])(
    'loads saved %s and the English fallback without loading other languages',
    async (language, save) => {
      localStorage.setItem('i18nextLng', language)
      const { default: i18n, i18nReady } = await loadFreshInterface()
      await i18nReady

      expect(i18n.resolvedLanguage).toBe(language)
      expect(i18n.t('Save')).toBe(save)
      expect(i18n.hasResourceBundle('en', 'translation')).toBe(true)
      expect(Object.keys(i18n.store.data).sort()).toEqual(
        [...new Set(['en', language])].sort()
      )
    }
  )

  test.each([
    ['zh-Hant-TW', 'zhTW', '儲存'],
    ['zh-Hans', 'zhCN', '保存'],
    ['fr-FR', 'fr', 'Enregistrer'],
    ['unsupported', 'en', 'Save'],
  ])(
    'resolves browser language %s through the existing detector',
    async (browserLanguage, language, save) => {
      vi.spyOn(navigator, 'languages', 'get').mockReturnValue([browserLanguage])
      const { default: i18n, i18nReady } = await loadFreshInterface()
      await i18nReady

      expect(i18n.resolvedLanguage).toBe(language)
      expect(i18n.t('Save')).toBe(save)
      expect(localStorage.getItem('i18nextLng')).toBe(language)
    }
  )

  test('keeps the previous language visible until changeLanguage finishes loading', async () => {
    let finishLoading!: (value: {
      default: { translation: { Save: string } }
    }) => void
    const languageChunk = new Promise<{
      default: { translation: { Save: string } }
    }>((resolve) => {
      finishLoading = resolve
    })
    vi.doMock('./locales/fr.json', () => languageChunk)
    const { default: i18n, i18nReady } = await loadFreshInterface()
    await i18nReady

    const changing = i18n.changeLanguage('fr')
    expect(i18n.t('Save')).toBe('Save')
    expect(i18n.resolvedLanguage).toBe('en')
    finishLoading({ default: { translation: { Save: 'Enregistrer' } } })
    await changing

    expect(i18n.resolvedLanguage).toBe('fr')
    expect(i18n.t('Save')).toBe('Enregistrer')
    expect(localStorage.getItem('i18nextLng')).toBe('fr')
  })

  test('falls back to bundled English after a chunk failure and retries on the next selection', async () => {
    localStorage.setItem('i18nextLng', 'fr')
    vi.doMock('./locales/fr.json', () => {
      throw new Error('Language chunk unavailable')
    })
    const { default: i18n, i18nReady } = await loadFreshInterface()
    await i18nReady

    expect(i18n.resolvedLanguage).toBe('en')
    expect(i18n.t('Save')).toBe('Save')
    vi.doUnmock('./locales/fr.json')
    await i18n.changeLanguage('fr')

    expect(i18n.resolvedLanguage).toBe('fr')
    expect(i18n.t('Save')).toBe('Enregistrer')
  })

  test('preserves a changed language through cache migration and a new app instance', async () => {
    const first = await loadFreshInterface()
    await first.i18nReady
    await first.default.changeLanguage('zhTW')
    const { initializeFrontendCache } = await import('@/lib/frontend-cache')
    localStorage.setItem('newapi:default:cache-version', 'previous-version')
    localStorage.setItem('stale-ui-value', 'stale')
    initializeFrontendCache()

    expect(localStorage.getItem('stale-ui-value')).toBeNull()
    expect(localStorage.getItem('i18nextLng')).toBe('zhTW')
    const next = await loadFreshInterface()
    await next.i18nReady
    expect(next.default.resolvedLanguage).toBe('zhTW')
    expect(next.default.t('Save')).toBe('儲存')
  })

  test('waits for the saved language before the actual main entry first renders', async () => {
    let finishLoading!: (value: {
      default: { translation: { Save: string } }
    }) => void
    const languageChunk = new Promise<{
      default: { translation: { Save: string } }
    }>((resolve) => {
      finishLoading = resolve
    })
    vi.doMock('./locales/fr.json', () => languageChunk)
    vi.doMock('../routeTree.gen', async () => {
      const { createRootRoute } = await import('@tanstack/react-router')
      return { routeTree: createRootRoute({ component: () => null }) }
    })
    vi.doMock('@/lib/status-query', () => ({
      readCachedStatus: () => null,
      statusQueryOptions: { queryKey: ['status'], queryFn: async () => null },
    }))
    const render = vi.fn()
    vi.doMock('react-dom/client', () => ({
      default: { createRoot: () => ({ render }) },
    }))
    localStorage.setItem('i18nextLng', 'fr')
    document.body.innerHTML = '<div id="root"></div>'
    const { default: i18n, i18nReady } = await loadFreshInterface()
    render.mockImplementation(() => {
      expect(i18n.t('Save')).toBe('Enregistrer')
    })
    await import('../main')

    expect(render).not.toHaveBeenCalled()
    finishLoading({ default: { translation: { Save: 'Enregistrer' } } })
    await i18nReady
    expect(render).toHaveBeenCalledOnce()
    expect(localStorage.getItem('i18nextLng')).toBe('fr')
  })
})
