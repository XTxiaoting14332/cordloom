import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Page } from './api'
import type { OverviewResponse, Run, Thread, UpdateStatus } from './types'
import App from './App'

vi.mock('./api', () => ({
  api: {
    health: vi.fn(),
    login: vi.fn(),
    logout: vi.fn(),
    overview: vi.fn(),
    runtimes: vi.fn(),
    runtimeModels: vi.fn(),
    probeRuntimeModels: vi.fn(),
    agents: vi.fn(),
    createAgent: vi.fn(),
    uploadAvatar: vi.fn(),
    updateAgent: vi.fn(),
    deleteAgent: vi.fn(),
    channels: vi.fn(),
    createChannel: vi.fn(),
    updateChannel: vi.fn(),
    deleteChannel: vi.fn(),
    resetWebhook: vi.fn(),
    channelMemory: vi.fn(),
    saveChannelMemory: vi.fn(),
    inspectWorkspacePath: vi.fn(),
    threads: vi.fn(),
    threadMessages: vi.fn(),
    sendThreadMessage: vi.fn(),
    threadDiff: vi.fn(),
    stopThread: vi.fn(),
    resetThread: vi.fn(),
    deleteThread: vi.fn(),
    updateThreadNode: vi.fn(),
    retryUnknownThread: vi.fn(),
    resolveUnknownThread: vi.fn(),
    nodes: vi.fn(),
    cleanups: vi.fn(),
    retryCleanup: vi.fn(),
    deleteCleanup: vi.fn(),
    runs: vi.fn(),
    runLog: vi.fn(),
    approvals: vi.fn(),
    decideApproval: vi.fn(),
    settings: vi.fn(),
    saveSettings: vi.fn(),
    updateStatus: vi.fn(),
    updateCheck: vi.fn(),
    updateCancel: vi.fn(),
  },
  setOnUnauthorized: vi.fn(),
}))
import { api } from './api'

const mockApi = vi.mocked(api, true)

const emptyPage = <T,>(): Page<T> => ({ items: [], hasMore: false, nextCursor: '' })

function deferred<T>() {
  let resolve!: (v: T) => void
  let reject!: (e?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

const OVERVIEW: OverviewResponse = { queue: { active_slots: 0, max_concurrent: 2, threads: [] }, auth_health: {} }

const UPDATE_STATUS: UpdateStatus = {
  current_version: 'v0.3.0',
  commit: '561f8b0',
  build_date: '2026-01-01T00:00:00Z',
  platform: 'linux/amd64',
  run_mode: 'process',
  is_dev: false,
  enabled: true,
  interval_min: 30,
  last_check_at: 0,
  next_check_at: 0,
  checking: false,
  downloading: false,
  last_error: '',
  fail_count: 0,
  last_result: '',
}

function makeThread(id: string, title: string): Thread {
  return {
    id,
    channel_id: 'ch-1',
    discord_thread_id: 'dc-' + id,
    title,
    workspace_path: '/tmp/ws-' + id,
    workspace_type: 'worktree',
    branch_name: 'br-' + id,
    base_ref: 'main',
    node_id: 'local',
    status: 'open',
    turn_budget: 10,
    turns_used: 0,
    reset_seq: 0,
    created_at: 1700000000,
    updated_at: 1700000000,
  }
}

// gate lets a test hold every list endpoint pending for one refresh round:
// api calls capture `gate` at invocation time, so swapping it between rounds
// gives each refresh its own controllable promise.
let gate: Promise<void> = Promise.resolve()
const gated = <T,>(v: T): Promise<T> => gate.then(() => v)

async function flush() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0)
  })
}

function refreshButtons() {
  return screen.getAllByTitle('刷新数据')
}

function isSpinning(btn: HTMLElement) {
  const svg = btn.querySelector('svg')
  return svg?.getAttribute('class')?.includes('animate-spin') ?? false
}

beforeEach(() => {
  window.location.hash = ''
  vi.clearAllMocks()
  vi.useFakeTimers()
  gate = Promise.resolve()
  mockApi.health.mockResolvedValue({ ok: true, token_enabled: false, authenticated: true })
  mockApi.overview.mockImplementation(() => gated(OVERVIEW))
  mockApi.runtimes.mockImplementation(() => gated([]))
  mockApi.agents.mockImplementation(() => gated([]))
  mockApi.channels.mockImplementation(() => gated([]))
  mockApi.threads.mockImplementation(() => gated(emptyPage<Thread>()))
  mockApi.approvals.mockImplementation(() => gated(emptyPage()))
  mockApi.threadMessages.mockResolvedValue(emptyPage())
  mockApi.runs.mockResolvedValue(emptyPage())
  mockApi.runLog.mockResolvedValue({ log: '' })
  mockApi.nodes.mockResolvedValue([])
  mockApi.cleanups.mockResolvedValue([])
  mockApi.updateStatus.mockResolvedValue(UPDATE_STATUS)
})

afterEach(() => {
  window.location.hash = ''
  cleanup()
  vi.useRealTimers()
})

describe('App global refresh ordering', () => {
  it('a background poll releases the spinner when it supersedes a manual refresh', async () => {
    render(<App />)
    for (let i = 0; i < 5; i++) await flush()

    const btn = refreshButtons()[0]
    expect(isSpinning(btn)).toBe(false)
    const overviewCallsBefore = mockApi.overview.mock.calls.length

    // Manual refresh starts and stalls on the injected gate.
    const manual = deferred<void>()
    gate = manual.promise
    await act(async () => {
      fireEvent.click(btn)
    })
    expect(isSpinning(btn)).toBe(true)

    // A background poll begins before the manual refresh finishes, becoming
    // the newest request; its completion must release the spinner even though
    // the manual request's finally can no longer run its cleanup.
    const poll = deferred<void>()
    gate = poll.promise
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    expect(mockApi.overview.mock.calls.length).toBe(overviewCallsBefore + 2)

    await act(async () => {
      poll.resolve()
      await Promise.resolve()
    })
    expect(isSpinning(btn)).toBe(false)

    // The stale manual refresh resolves last and must not resurrect the
    // spinner or overwrite the poll's data.
    await act(async () => {
      manual.resolve()
      await Promise.resolve()
    })
    expect(isSpinning(btn)).toBe(false)
  })

  // Threads pagination uses cursor-bearing calls; first-page refreshes do
  // not. Routing mocks by cursor lets each path be gated independently.
  function mockThreadPages(page1: Page<Thread>, page2: Page<Thread>, more: Promise<void>) {
    mockApi.threads.mockImplementation((opts?: { cursor?: string }) =>
      opts?.cursor ? more.then(() => page2) : gate.then(() => page1),
    )
  }

  it('load-more result survives a poll that returns first', async () => {
    const tNew = makeThread('th-new', 'THREAD-NEW')
    const tOld = makeThread('th-old', 'THREAD-OLD')
    const page1: Page<Thread> = { items: [tNew], hasMore: true, nextCursor: 'cur-1' }
    const page2: Page<Thread> = { items: [tOld], hasMore: false, nextCursor: '' }
    let moreGate = Promise.resolve()
    mockThreadPages(page1, page2, moreGate)

    render(<App />)
    for (let i = 0; i < 5; i++) await flush()
    expect(screen.getAllByText('THREAD-NEW').length).toBeGreaterThan(0)

    // Start load-more, then let the 10s poll complete while it is pending.
    const more = deferred<void>()
    moreGate = more.promise
    mockThreadPages(page1, page2, moreGate)
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '加载更早的 Thread' }))
    })
    expect(screen.getByRole('button', { name: '加载中…' })).toBeTruthy()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    // The refresh must not clear the in-flight pagination spinner.
    expect(screen.getByRole('button', { name: '加载中…' })).toBeTruthy()

    await act(async () => {
      more.resolve()
      await Promise.resolve()
    })
    // One click is enough: the older page lands despite the intervening poll.
    expect(screen.getAllByText('THREAD-OLD').length).toBeGreaterThan(0)
    expect(screen.getAllByText('THREAD-NEW').length).toBeGreaterThan(0)
    expect(screen.queryByRole('button', { name: /加载更早的 Thread|加载中/ })).toBeNull()
  })

  it('refresh retains already-loaded older pages and their terminal cursor', async () => {
    const tNew = makeThread('th-new', 'THREAD-NEW')
    const tOld = makeThread('th-old', 'THREAD-OLD')
    const page1: Page<Thread> = { items: [tNew], hasMore: true, nextCursor: 'cur-1' }
    const page2: Page<Thread> = { items: [tOld], hasMore: false, nextCursor: '' }
    let moreGate = Promise.resolve()
    mockThreadPages(page1, page2, moreGate)

    render(<App />)
    for (let i = 0; i < 5; i++) await flush()

    // Load-more returns first this time.
    const more = deferred<void>()
    moreGate = more.promise
    mockThreadPages(page1, page2, moreGate)
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '加载更早的 Thread' }))
    })
    await act(async () => {
      more.resolve()
      await Promise.resolve()
    })
    expect(screen.getAllByText('THREAD-OLD').length).toBeGreaterThan(0)

    // A refresh arriving afterwards must keep the loaded history and must not
    // resurrect the consumed cursor (hasMore stays false, no button returns).
    const poll = deferred<void>()
    gate = poll.promise
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    await act(async () => {
      poll.resolve()
      await Promise.resolve()
    })
    expect(screen.getAllByText('THREAD-OLD').length).toBeGreaterThan(0)
    expect(screen.getAllByText('THREAD-NEW').length).toBeGreaterThan(0)
    expect(screen.queryByRole('button', { name: /加载更早的 Thread|加载中/ })).toBeNull()
  })

  it('logout clears pagination state and re-login starts a clean slate', async () => {
    mockApi.health.mockResolvedValue({ ok: true, token_enabled: true, authenticated: true })
    mockApi.login.mockResolvedValue({ ok: true })
    mockApi.logout.mockResolvedValue({ ok: true })

    // Two "sessions" of thread lists: the pre-logout page and the page the
    // server returns after re-login must not mix.
    const v1 = makeThread('th-v1', 'THREAD-V1')
    const v1Old = makeThread('th-v1o', 'THREAD-V1-OLD')
    const v2 = makeThread('th-v2', 'THREAD-V2')
    const v2Old = makeThread('th-v2o', 'THREAD-V2-OLD')
    const p1v1: Page<Thread> = { items: [v1], hasMore: true, nextCursor: 'cur-1' }
    const p2v1: Page<Thread> = { items: [v1Old], hasMore: false, nextCursor: '' }
    const p1v2: Page<Thread> = { items: [v2], hasMore: true, nextCursor: 'cur-2' }
    const p2v2: Page<Thread> = { items: [v2Old], hasMore: false, nextCursor: '' }

    const oldMore = deferred<void>()
    const newMore = deferred<void>()
    let currentFirst = p1v1
    mockApi.threads.mockImplementation((opts?: { cursor?: string }) => {
      if (opts?.cursor === 'cur-1') return oldMore.promise.then(() => p2v1)
      if (opts?.cursor === 'cur-2') return newMore.promise.then(() => p2v2)
      return gate.then(() => currentFirst)
    })

    render(<App />)
    for (let i = 0; i < 5; i++) await flush()
    expect(screen.getAllByText('THREAD-V1').length).toBeGreaterThan(0)

    // Start a load-more, then log out while it is still in flight.
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '加载更早的 Thread' }))
    })
    await act(async () => {
      fireEvent.click(screen.getAllByTitle('退出登录')[0])
    })
    expect(screen.getByPlaceholderText('输入 webui_token')).toBeTruthy()

    // Re-login without a browser refresh; the server now returns a different
    // first page. Gate the whole refresh so we control when it lands.
    currentFirst = p1v2
    const relogin = deferred<void>()
    gate = relogin.promise
    await act(async () => {
      fireEvent.change(screen.getByPlaceholderText('输入 webui_token'), { target: { value: 'tok' } })
    })
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '进入控制台' }))
    })

    // The stale pre-logout page resolves late — it must not write back.
    await act(async () => {
      oldMore.resolve()
      await Promise.resolve()
    })

    await act(async () => {
      relogin.resolve()
      await Promise.resolve()
    })
    for (let i = 0; i < 3; i++) await flush()

    // Clean slate: only the new session's first page is shown, the load-more
    // button is enabled again (loadingMore was reset, not stranded).
    expect(screen.getAllByText('THREAD-V2').length).toBeGreaterThan(0)
    expect(screen.queryAllByText('THREAD-V1')).toHaveLength(0)
    expect(screen.queryAllByText('THREAD-V1-OLD')).toHaveLength(0)
    const moreBtn = screen.getByRole('button', { name: '加载更早的 Thread' })
    expect((moreBtn as HTMLButtonElement).disabled).toBe(false)

    // Pagination works against the new cursor and shows the new older page.
    await act(async () => {
      fireEvent.click(moreBtn)
    })
    await act(async () => {
      newMore.resolve()
      await Promise.resolve()
    })
    expect(screen.getAllByText('THREAD-V2-OLD').length).toBeGreaterThan(0)
    expect(screen.queryAllByText('THREAD-V1-OLD')).toHaveLength(0)
  })
})

describe('App hash routing', () => {
  it('opens the focused run log for #runs deep links', async () => {
    const thread = makeThread('th-deep', 'THREAD-DEEP')
    const run: Run = {
      id: 'run-deep',
      thread_id: 'th-deep',
      agent_id: 'executor',
      trigger_msg_id: 0,
      is_repair: false,
      status: 'succeeded',
      action: '',
      error_msg: '',
      started_at: 200,
      ended_at: 201,
      duration_ms: 1000,
      token_usage: '',
      log_path: '',
    }
    mockApi.threads.mockResolvedValue({ items: [thread], hasMore: false, nextCursor: '' })
    mockApi.runs.mockResolvedValue({ items: [run], hasMore: false, nextCursor: '' })
    mockApi.runLog.mockResolvedValue({ log: 'LOG-DEEP' })
    window.location.hash = '#runs/th-deep/run-deep'

    render(<App />)
    for (let i = 0; i < 8; i++) await flush()

    expect(screen.getByText('LOG-DEEP')).toBeTruthy()
    expect(mockApi.runLog).toHaveBeenCalledWith('run-deep', 300, expect.anything())
    expect(screen.getByRole('button', { name: '收起日志' })).toBeTruthy()
  })
})

describe('App mobile scroll shell & safe-area layout', () => {
  it('uses dynamic viewport minimum height on the loading screen without h-screen lock', () => {
    mockApi.health.mockReturnValue(new Promise(() => {}))
    render(<App />)

    const loading = screen.getByText('正在连接控制台...')
    expect(loading.className).not.toContain('h-screen')
    expect(loading.className).toContain('min-h-dvh')
    expect(loading.className).toContain('app-viewport-min')
    expect(loading.className).toContain('pt-[env(safe-area-inset-top)]')
    expect(loading.className).toContain('pb-[env(safe-area-inset-bottom)]')
  })

  it('unlocks root and main height below md while preserving md+ height constraints and safe areas', async () => {
    render(<App />)
    for (let i = 0; i < 6; i++) await flush()

    const shell = screen.getByTestId('app-shell')
    expect(shell.className).not.toContain('h-screen')
    expect(shell.className).toContain('app-shell-viewport')
    expect(shell.className).toContain('min-h-dvh')
    expect(shell.className).toContain('md:h-dvh')

    const header = shell.querySelector('header')
    expect(header?.className).toContain('pt-[env(safe-area-inset-top)]')
    expect(header?.className).toContain('pl-[env(safe-area-inset-left)]')
    expect(header?.className).toContain('pr-[env(safe-area-inset-right)]')

    const main = shell.querySelector('main')
    expect(main?.className).toContain('block')
    expect(main?.className).toContain('md:flex')
    expect(main?.className).toContain('md:flex-col')
    expect(main?.className).toContain('md:min-h-0')
    expect(main?.className).not.toMatch(/(^|\s)min-h-0(\s|$)/)

    const viewContainer = screen.getByTestId('app-view-container')
    expect(viewContainer.className).toContain('block')
    expect(viewContainer.className).toContain('md:flex-1')
    expect(viewContainer.className).toContain('md:min-h-0')
    expect(viewContainer.className).toContain('md:flex')
    expect(viewContainer.className).toContain('md:flex-col')
    // Workbench owns its own bottom safe-area inset so sticky composer stays flush with viewport bottom.
    expect(viewContainer.className).not.toContain('pb-[env(safe-area-inset-bottom)]')

    // Switching to another management view keeps it inside the unlocked block container below md
    // and applies bottom safe-area padding on the view wrapper.
    await act(async () => {
      fireEvent.click(screen.getAllByRole('button', { name: /频道绑定/ })[0])
    })
    for (let i = 0; i < 4; i++) await flush()
    expect(screen.getByRole('heading', { name: '频道绑定' })).toBeTruthy()
    expect(screen.getByTestId('app-view-container').contains(screen.getByRole('heading', { name: '频道绑定' }))).toBe(true)
    expect(screen.getByTestId('app-view-container').className).toContain('pb-[env(safe-area-inset-bottom)]')
    expect(screen.getByTestId('app-view-container').className).toContain('md:pb-0')
  })

  it('keeps the global mobile header sticky outside main while UpdateBanner stays in scrolling content', async () => {
    mockApi.updateStatus.mockResolvedValue({
      ...UPDATE_STATUS,
      downloading: true,
      pending: { version: 'v0.4.0', path: '', size: 1, notes: '', reason: '' },
    })

    render(<App />)
    for (let i = 0; i < 6; i++) await flush()

    const header = screen.getByTestId('app-mobile-header')
    expect(header.className).toContain('app-mobile-header')
    expect(header.className).toContain('lg:hidden')
    expect(header.className).toContain('pt-[env(safe-area-inset-top)]')
    expect(header.className).toContain('pl-[env(safe-area-inset-left)]')
    expect(header.className).toContain('pr-[env(safe-area-inset-right)]')

    const main = screen.getByTestId('app-shell').querySelector('main')
    const banner = screen.getByRole('status')
    expect(main?.contains(banner)).toBe(true)
    expect(header.contains(banner)).toBe(false)
    expect(banner.className).not.toContain('sticky')
    expect(banner.className).not.toContain('app-sticky-bar')
  })

  it('syncs --app-mobile-header-height from rendered header height across ResizeObserver, orientationchange, desktop hide, and unmount', async () => {
    let currentHeight = 92.4
    const getRectSpy = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      if (this.dataset?.testid === 'app-mobile-header') {
        return {
          x: 0,
          y: 0,
          top: 0,
          left: 0,
          right: 390,
          bottom: currentHeight,
          width: 390,
          height: currentHeight,
          toJSON: () => ({}),
        }
      }
      return { x: 0, y: 0, top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0, toJSON: () => ({}) }
    })

    let roCallback: ResizeObserverCallback | null = null
    const disconnectSpy = vi.fn()
    const observeSpy = vi.fn()
    const OriginalRO = globalThis.ResizeObserver
    class MockResizeObserver {
      constructor(cb: ResizeObserverCallback) {
        roCallback = cb
      }
      observe = observeSpy
      unobserve = vi.fn()
      disconnect = disconnectSpy
    }
    vi.stubGlobal('ResizeObserver', MockResizeObserver)

    try {
      const { unmount } = render(<App />)
      for (let i = 0; i < 6; i++) await flush()

      expect(observeSpy).toHaveBeenCalledWith(screen.getByTestId('app-mobile-header'))
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('93px')

      // Nav wrap / badge / safe-area growth triggers ResizeObserver.
      currentHeight = 118
      act(() => {
        roCallback?.([], {} as ResizeObserver)
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('118px')

      // Rotating to landscape shrinks safe-area-inset-top.
      currentHeight = 89
      act(() => {
        window.dispatchEvent(new Event('orientationchange'))
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('89px')

      // Desktop hides <header> (height 0): clear inline override so CSS fallback stays valid.
      currentHeight = 0
      act(() => {
        window.dispatchEvent(new Event('resize'))
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('')

      // Returning to mobile viewport restores live measurement.
      currentHeight = 104
      act(() => {
        window.dispatchEvent(new Event('resize'))
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('104px')

      unmount()
      expect(disconnectSpy).toHaveBeenCalled()
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('')
    } finally {
      getRectSpy.mockRestore()
      vi.stubGlobal('ResizeObserver', OriginalRO)
    }
  })

  it('falls back to window resize/orientationchange when ResizeObserver is unavailable', async () => {
    let currentHeight = 96
    const getRectSpy = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      if (this.dataset?.testid === 'app-mobile-header') {
        return {
          x: 0,
          y: 0,
          top: 0,
          left: 0,
          right: 390,
          bottom: currentHeight,
          width: 390,
          height: currentHeight,
          toJSON: () => ({}),
        }
      }
      return { x: 0, y: 0, top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0, toJSON: () => ({}) }
    })
    const OriginalRO = globalThis.ResizeObserver
    vi.stubGlobal('ResizeObserver', undefined)

    try {
      render(<App />)
      for (let i = 0; i < 6; i++) await flush()
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('96px')

      currentHeight = 128
      act(() => {
        window.dispatchEvent(new Event('resize'))
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('128px')
    } finally {
      getRectSpy.mockRestore()
      vi.stubGlobal('ResizeObserver', OriginalRO)
      document.documentElement.style.removeProperty('--app-mobile-header-height')
    }
  })

  it('clears --app-mobile-header-height on logout', async () => {
    mockApi.health.mockResolvedValue({ ok: true, token_enabled: true, authenticated: true })
    mockApi.logout.mockResolvedValue({ ok: true })
    const getRectSpy = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockImplementation(function (this: HTMLElement) {
      if (this.dataset?.testid === 'app-mobile-header') {
        return {
          x: 0,
          y: 0,
          top: 0,
          left: 0,
          right: 390,
          bottom: 100,
          width: 390,
          height: 100,
          toJSON: () => ({}),
        }
      }
      return { x: 0, y: 0, top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0, toJSON: () => ({}) }
    })

    try {
      render(<App />)
      for (let i = 0; i < 6; i++) await flush()
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('100px')

      await act(async () => {
        fireEvent.click(screen.getAllByTitle('退出登录')[0])
      })
      expect(document.documentElement.style.getPropertyValue('--app-mobile-header-height')).toBe('')
    } finally {
      getRectSpy.mockRestore()
      document.documentElement.style.removeProperty('--app-mobile-header-height')
    }
  })

  it('publishes mobile sticky offset variables, layered utility classes, and short-landscape wb-list-pane offsets in index.css', async () => {
    const fsModule = 'node:fs'
    const pathModule = 'node:path'
    const urlModule = 'node:url'
    const { readFileSync } = (await import(/* @vite-ignore */ fsModule)) as {
      readFileSync: (path: string, encoding: string) => string
    }
    const { dirname, resolve } = (await import(/* @vite-ignore */ pathModule)) as {
      dirname: (p: string) => string
      resolve: (...parts: string[]) => string
    }
    const { fileURLToPath } = (await import(/* @vite-ignore */ urlModule)) as {
      fileURLToPath: (url: string) => string
    }
    const css = readFileSync(resolve(dirname(fileURLToPath(import.meta.url)), 'index.css'), 'utf8')

    expect(css).toContain('--app-mobile-header-height: calc(5.5625rem + env(safe-area-inset-top, 0px));')
    expect(css).toContain('--app-sticky-top: var(--app-mobile-header-height);')
    expect(css).toContain('--app-z-in-page-sticky: 10;')
    expect(css).toContain('--app-z-sticky-bar: 20;')
    expect(css).toContain('--app-z-mobile-header: 30;')
    expect(css).toContain('scroll-padding-top: var(--app-sticky-top, 0px);')

    expect(css).toContain('@layer components')
    expect(css).toContain('.app-mobile-header')
    expect(css).toContain('.app-sticky-bar')
    expect(css).toContain('.app-sticky-offset')
    expect(css).toContain('.app-sticky-surface')

    // Ensure md+ resets --app-sticky-top to 0px and short-landscape re-enables it AFTER md+.
    const mdIdx = css.indexOf('@media (min-width: 768px) {')
    const shortIdx = css.indexOf('@media (min-width: 768px) and (max-width: 1023px) and (max-height: 500px) {')
    expect(mdIdx).toBeGreaterThan(-1)
    expect(shortIdx).toBeGreaterThan(mdIdx)
    const mdBlock = css.slice(mdIdx, shortIdx)
    const shortBlock = css.slice(shortIdx)
    expect(mdBlock).toContain('--app-sticky-top: 0px;')
    expect(shortBlock).toContain('--app-sticky-top: var(--app-mobile-header-height);')
    expect(shortBlock).toContain('top: var(--app-sticky-top, 0px);')
    expect(shortBlock).toContain('max-height: calc(100dvh - var(--app-sticky-top, 0px));')
    expect(shortBlock).toContain('z-index: var(--app-z-in-page-sticky);')
    expect(shortBlock).toContain('min-height: calc(100dvh - var(--app-sticky-top, 0px));')
    expect(shortBlock).toContain('.wb-msg-scroll')
    expect(shortBlock).toContain('.wb-tab-scroll')
    expect(shortBlock).toContain('overflow-y: visible;')
    expect(shortBlock).toContain('.wb-composer')
    expect(shortBlock).toContain('.wb-list-header')
    expect(shortBlock).toContain('.wb-cleanups')
  })
})
