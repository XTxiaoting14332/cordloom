import { act, cleanup, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Page } from './api'
import type { NodeInfo, OverviewResponse, Thread, UpdateStatus } from './types'
import { pageReloader } from './updateView'
import App from './App'

vi.mock('./api', () => ({
  api: {
    health: vi.fn(),
    login: vi.fn(),
    logout: vi.fn(),
    overview: vi.fn(),
    runtimes: vi.fn(),
    agents: vi.fn(),
    channels: vi.fn(),
    threads: vi.fn(),
    approvals: vi.fn(),
    updateStatus: vi.fn(),
    nodes: vi.fn(),
    threadMessages: vi.fn(),
    runs: vi.fn(),
    runLog: vi.fn(),
    settings: vi.fn(),
    saveSettings: vi.fn(),
    updateCheck: vi.fn(),
    updateCancel: vi.fn(),
    cleanups: vi.fn(),
  },
  ApiError: class ApiError extends Error {
    status: number
    constructor(message: string, status: number) {
      super(message)
      this.status = status
    }
  },
  setOnUnauthorized: vi.fn(),
}))
import { api, ApiError } from './api'

const mockApi = vi.mocked(api, true)

const emptyPage = <T,>(): Page<T> => ({ items: [], hasMore: false, nextCursor: '' })

const OVERVIEW: OverviewResponse = { queue: { active_slots: 0, max_concurrent: 2, threads: [] }, auth_health: {} }

function upd(version: string, commit: string, partial: Partial<UpdateStatus> = {}): UpdateStatus {
  return {
    current_version: version,
    commit,
    build_date: '',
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
    ...partial,
  }
}

const WORKER: NodeInfo = {
  id: 'w1',
  name: 'nightwind',
  hostname: '',
  os: 'linux',
  arch: 'amd64',
  online: true,
  is_local: false,
  version: 'v0.4.0',
  update: { capable: true, enabled: true, state: 'switching', target: 'v0.4.1' },
}

async function flush() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0)
  })
}

async function settle(times = 6) {
  for (let i = 0; i < times; i++) await flush()
}

let reloadSpy: ReturnType<typeof vi.fn>

beforeEach(() => {
  window.location.hash = ''
  sessionStorage.clear()
  vi.clearAllMocks()
  vi.useFakeTimers()
  reloadSpy = vi.fn()
  pageReloader.reload = reloadSpy
  // Index fetch fails by default → asset comparison stays inert unless a
  // test explicitly stubs it.
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new TypeError('no fetch in test')))

  mockApi.health.mockResolvedValue({ ok: true, token_enabled: false, authenticated: true })
  mockApi.overview.mockResolvedValue(OVERVIEW)
  mockApi.runtimes.mockResolvedValue([])
  mockApi.agents.mockResolvedValue([])
  mockApi.channels.mockResolvedValue([])
  mockApi.threads.mockResolvedValue(emptyPage<Thread>())
  mockApi.approvals.mockResolvedValue(emptyPage())
  mockApi.threadMessages.mockResolvedValue(emptyPage())
  mockApi.runs.mockResolvedValue(emptyPage())
  mockApi.runLog.mockResolvedValue({ log: '' })
  mockApi.nodes.mockResolvedValue([])
  mockApi.updateStatus.mockResolvedValue(upd('v0.4.0', 'aaa1111'))
  mockApi.settings.mockResolvedValue({})
  mockApi.saveSettings.mockResolvedValue({})
  mockApi.cleanups.mockResolvedValue([])
})

afterEach(() => {
  window.location.hash = ''
  cleanup()
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

// Drive one 10s poll tick.
async function poll() {
  await act(async () => {
    await vi.advanceTimersByTimeAsync(10000)
  })
  await settle(4)
}

describe('App upgrade disconnect & recovery', () => {
  it('shows a reconnect banner on network failure and clears it on recovery without reload', async () => {
    render(<App />)
    await settle()

    // Backend drops (upgrade restart): every poll rejects at fetch level.
    mockApi.overview.mockRejectedValue(new TypeError('fetch failed'))
    await poll()
    expect(screen.getByText(/断开连接|正在更新/)).toBeTruthy()

    // Backend returns with the SAME build → banner clears, no reload.
    mockApi.overview.mockResolvedValue(OVERVIEW)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000) // fast recovery probe
    })
    await settle(4)
    expect(screen.queryByText(/断开连接，正在自动重连/)).toBeNull()
    expect(reloadSpy).not.toHaveBeenCalled()
  })

  it('reloads exactly once when the recovered backend reports a new version', async () => {
    render(<App />)
    await settle()

    mockApi.overview.mockRejectedValue(new TypeError('fetch failed'))
    await poll()
    expect(screen.getByText(/断开连接|正在更新/)).toBeTruthy()

    // New version after restart.
    mockApi.overview.mockResolvedValue(OVERVIEW)
    mockApi.updateStatus.mockResolvedValue(upd('v0.4.1', 'bbb2222'))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000)
    })
    await settle(4)
    expect(reloadSpy).toHaveBeenCalledTimes(1)
  })

  it('reloads once for a changed frontend asset and the guard blocks a second reload', async () => {
    // The served index.html now references a different bundle while the
    // backend version string stayed the same (frontend-only rebuild).
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(new Response('<html><script type="module" src="/assets/index-NEW.js"></script></html>', { status: 200 })),
    )
    render(<App />)
    await settle()

    mockApi.overview.mockRejectedValue(new TypeError('fetch failed'))
    await poll()
    mockApi.overview.mockResolvedValue(OVERVIEW)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000)
    })
    await settle(4)
    expect(reloadSpy).toHaveBeenCalledTimes(1)

    // Second down/up cycle: same version, same new asset → the recorded
    // guard key suppresses a refresh loop.
    mockApi.overview.mockRejectedValue(new TypeError('fetch failed'))
    await poll()
    mockApi.overview.mockResolvedValue(OVERVIEW)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000)
    })
    await settle(4)
    expect(reloadSpy).toHaveBeenCalledTimes(1)
  })

  it('does not reload when the version is unchanged but shows worker upgrade progress', async () => {
    mockApi.nodes.mockResolvedValue([WORKER])
    mockApi.updateStatus.mockResolvedValue(
      upd('v0.4.0', 'aaa1111', { draining: true, pending: { version: 'v0.4.1', path: '', size: 1, notes: '', reason: '' } }),
    )
    render(<App />)
    await settle()

    // Progress banner is up while the roll drains.
    expect(screen.getByText(/正在更新/)).toBeTruthy()
    expect(screen.getAllByText(/nightwind/).length).toBeGreaterThan(0)

    // Hub itself restarts → disconnect.
    mockApi.overview.mockRejectedValue(new TypeError('fetch failed'))
    await poll()
    expect(screen.getByText(/正在更新，服务重启后自动恢复/)).toBeTruthy()

    // Recovery: hub came back on the NEW version → reload once.
    mockApi.overview.mockResolvedValue(OVERVIEW)
    mockApi.updateStatus.mockResolvedValue(upd('v0.4.1', 'bbb2222'))
    mockApi.nodes.mockResolvedValue([
      { ...WORKER, version: 'v0.4.1', update: { capable: true, enabled: true, state: '', target: 'v0.4.1' } },
    ])
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2000)
    })
    await settle(4)
    expect(reloadSpy).toHaveBeenCalledTimes(1)
  })

  it('treats HTTP errors as reachable — no reconnect banner for API failures', async () => {
    render(<App />)
    await settle()

    // A 500 means the server answered: connection is fine, data just stale.
    mockApi.overview.mockRejectedValue(new ApiError('boom', 500))
    await poll()
    expect(screen.queryByText(/断开连接，正在自动重连/)).toBeNull()
    expect(reloadSpy).not.toHaveBeenCalled()
  })

  it('reloads once when a fast restart changes the version between normal polls', async () => {
    render(<App />)
    await settle()

    // The backend restarted and upgraded entirely between two polls —
    // every request succeeded, so connState never went down. The version
    // key comparison must still catch it.
    mockApi.updateStatus.mockResolvedValue(upd('v0.4.1', 'bbb2222'))
    await poll()
    expect(reloadSpy).toHaveBeenCalledTimes(1)

    // Polls on the new build do not reload again.
    await poll()
    expect(reloadSpy).toHaveBeenCalledTimes(1)
  })

  it('retries the initial load through a network failure instead of showing login', async () => {
    mockApi.health.mockRejectedValueOnce(new TypeError('fetch failed'))
    render(<App />)
    await settle()

    // First attempt failed at fetch level — still connecting, not login.
    expect(screen.getByText(/正在连接/)).toBeTruthy()
    expect(screen.queryByPlaceholderText(/webui_token/)).toBeNull()
    expect(mockApi.health).toHaveBeenCalledTimes(1)

    // The retry delay elapses; the backend is back and the app loads.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(3100)
    })
    await settle(8)
    expect(mockApi.health.mock.calls.length).toBeGreaterThanOrEqual(2)
    expect(screen.queryByText(/正在连接/)).toBeNull()
    expect(screen.getAllByText('工作台').length).toBeGreaterThan(0)
  })

  it('still resolves to login when the initial health check gets an HTTP error', async () => {
    mockApi.health.mockRejectedValue(new ApiError('unauthorized', 401))
    render(<App />)
    await settle(8)
    expect(screen.getByPlaceholderText(/webui_token/)).toBeTruthy()
  })
})

describe('App view-state restore', () => {
  it('restores tab/thread/sub-tab/filter from sessionStorage', async () => {
    const thread: Thread = {
      id: 'th-restore',
      channel_id: 'ch-1',
      discord_thread_id: 'dc-1',
      title: 'RESTORED-THREAD',
      workspace_path: '/tmp/ws',
      workspace_type: 'worktree',
      branch_name: 'br',
      base_ref: 'main',
      node_id: 'local',
      status: 'open',
      turn_budget: 10,
      turns_used: 0,
      reset_seq: 0,
      created_at: 1700000000,
      updated_at: 1700000000,
    }
    mockApi.threads.mockResolvedValue({ items: [thread], hasMore: false, nextCursor: '' })
    sessionStorage.setItem(
      'cordloom:view:v1',
      JSON.stringify({ tab: 'workbench', threadId: 'th-restore', subTab: 'runs', filter: 'all' }),
    )

    render(<App />)
    await settle()
    // Restored thread title is visible in the workbench list.
    expect(screen.getAllByText('RESTORED-THREAD').length).toBeGreaterThan(0)
  })

  it('persists view changes back to sessionStorage', async () => {
    render(<App />)
    await settle()
    // Default state is already persisted by the effect.
    const raw = sessionStorage.getItem('cordloom:view:v1')
    expect(raw).toBeTruthy()
    const parsed = JSON.parse(raw || '{}')
    expect(parsed.tab).toBe('workbench')
    expect(parsed.subTab).toBe('messages')
  })
})
