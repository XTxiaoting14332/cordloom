import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { NodeInfo, OverviewResponse, RuntimeInfo, UpdateStatus } from '../types'
import { SettingsView } from './SettingsView'

vi.mock('../api', () => ({
  api: {
    settings: vi.fn(),
    saveSettings: vi.fn(),
    nodes: vi.fn(),
    nodesLoad: vi.fn(),
    runtimes: vi.fn(),
    runtimeModels: vi.fn(),
    probeRuntimeModels: vi.fn(),
    updateStatus: vi.fn(),
    updateCheck: vi.fn(),
    updateCancel: vi.fn(),
    updateRollNodes: vi.fn(),
  },
}))
import { api } from '../api'

const mockApi = vi.mocked(api, true)

const OVERVIEW: OverviewResponse = { queue: { active_slots: 0, max_concurrent: 2, threads: [] }, auth_health: {} }
const RUNTIMES: RuntimeInfo[] = []

function upd(partial: Partial<UpdateStatus> = {}): UpdateStatus {
  return {
    current_version: 'v0.4.0',
    commit: 'abc1234',
    build_date: '',
    platform: 'linux/amd64',
    run_mode: 'process',
    is_dev: false,
    enabled: true,
    interval_min: 30,
    last_check_at: 1700000000,
    next_check_at: 1700001800,
    checking: false,
    downloading: false,
    last_error: '',
    fail_count: 0,
    last_result: '',
    ...partial,
  }
}

const HUB_NODE: NodeInfo = {
  id: 'local',
  name: '本机 (Hub)',
  hostname: '',
  os: 'linux',
  arch: 'amd64',
  online: true,
  is_local: true,
  version: 'v0.4.0',
  update: { capable: true, enabled: true, state: 'pending', target: 'v0.4.1' },
}

const WORKER_NODE: NodeInfo = {
  id: 'w1',
  name: 'nightwind',
  hostname: '',
  os: 'linux',
  arch: 'amd64',
  online: true,
  is_local: false,
  version: 'v0.4.0',
  update: { capable: true, enabled: true, state: 'switching', target: 'v0.4.1', detail: 'installing' },
}

const OLD_WORKER: NodeInfo = {
  id: 'w2',
  name: 'legacy-box',
  hostname: '',
  os: 'linux',
  arch: 'amd64',
  online: true,
  is_local: false,
  version: 'v0.3.0',
  update: { capable: false, enabled: false },
}

function renderView(props: Partial<Parameters<typeof SettingsView>[0]> = {}) {
  return render(
    <SettingsView
      runtimes={RUNTIMES}
      overview={OVERVIEW}
      onRefresh={async () => {}}
      toast={() => {}}
      {...props}
    />,
  )
}

beforeEach(() => {
  vi.clearAllMocks()
  mockApi.settings.mockResolvedValue({})
  mockApi.saveSettings.mockResolvedValue({})
  mockApi.nodes.mockResolvedValue([])
  mockApi.nodesLoad.mockResolvedValue([])
  mockApi.runtimes.mockResolvedValue([])
  mockApi.runtimeModels.mockResolvedValue({ runtime: '', models: [], cached: false })
  mockApi.probeRuntimeModels.mockResolvedValue({ runtime: '', models: [], cached: false })
  mockApi.updateStatus.mockResolvedValue(upd())
  mockApi.updateCheck.mockResolvedValue(upd())
  mockApi.updateCancel.mockResolvedValue(upd())
  mockApi.updateRollNodes.mockResolvedValue({ started: true, targets: 1, message: '已触发 1 个落后节点的同步升级' })
})

afterEach(cleanup)

describe('SettingsView update section', () => {
  it('uses the prop-driven status and does not start a second status poll', async () => {
    renderView({ updateStatus: upd({ pending: { version: 'v0.4.1', path: '', size: 2048, notes: '', reason: 'idle' } }) })
    expect(await screen.findByText('版本与更新')).toBeTruthy()
    expect(screen.getByText(/v0\.4\.1/)).toBeTruthy()
    // Prop present → internal fallback poll must not fire.
    expect(mockApi.updateStatus).not.toHaveBeenCalled()
    // nodes prop absent → internal nodes fetch still runs once.
    expect(mockApi.nodes).toHaveBeenCalled()
  })

  it('falls back to its own status fetch when no prop is given', async () => {
    renderView()
    expect(await screen.findByText('版本与更新')).toBeTruthy()
    expect(mockApi.updateStatus).toHaveBeenCalled()
  })

  it('shows the idle countdown while a payload waits for the idle window', async () => {
    renderView({
      updateStatus: upd({
        pending: { version: 'v0.4.1', path: '', size: 2048, notes: '', reason: 'idle' },
        idle_for_sec: 42,
        idle_window_sec: 60,
      }),
    })
    expect(await screen.findByText(/连续空闲 42s \/ 需 60s/)).toBeTruthy()
  })

  it('lists Hub and Worker update state in the node section', async () => {
    renderView({
      updateStatus: upd({ draining: true, pending: { version: 'v0.4.1', path: '', size: 1, notes: '', reason: '' } }),
      nodes: [HUB_NODE, WORKER_NODE, OLD_WORKER],
    })
    expect(await screen.findByText('节点更新状态')).toBeTruthy()
    // Worker mid-switch shows its phase and capability.
    expect(screen.getByText('切换版本中')).toBeTruthy()
    expect(screen.getAllByText('支持协调更新').length).toBeGreaterThan(0)
    // Old worker reports no coordination capability.
    expect(screen.getByText('旧版本')).toBeTruthy()
    // Hub row carries the local updater label and pending target.
    expect(screen.getByText('本机更新器')).toBeTruthy()
    expect(screen.getAllByText(/v0\.4\.1/).length).toBeGreaterThan(0)
  })

  it('hides the node section when no node reports update info', async () => {
    renderView({
      updateStatus: upd(),
      nodes: [{ id: 'w9', name: 'plain', hostname: '', os: '', arch: '', online: true, is_local: false }],
    })
    await screen.findByText('版本与更新')
    expect(screen.queryByText('节点更新状态')).toBeNull()
  })

  it('renders deferred badge in amber instead of emerald', async () => {
    renderView({
      updateStatus: upd({ current_version: 'v0.5.1' }),
      nodes: [
        { ...HUB_NODE, version: 'v0.5.1', update: { capable: true, enabled: true } },
        {
          ...WORKER_NODE,
          version: 'v0.5.0',
          update: { capable: true, enabled: true, state: 'deferred', target: '0.5.1', detail: 'download failed' },
        },
      ],
    })
    const badge = (await screen.findByText('已推迟')).parentElement
    expect(badge?.className).toContain('amber')
    expect(badge?.className).not.toContain('emerald')
  })

  it('shows sync button only when a capable online worker lags Hub version and triggers roll API', async () => {
    const { rerender } = renderView({
      updateStatus: upd({ current_version: 'v0.5.1' }),
      nodes: [
        { ...HUB_NODE, version: 'v0.5.1', update: { capable: true, enabled: true } },
        { ...WORKER_NODE, version: 'v0.5.1', update: { capable: true, enabled: true } },
      ],
    })
    await screen.findByText('节点更新状态')
    expect(screen.queryByRole('button', { name: '同步节点版本' })).toBeNull()

    rerender(
      <SettingsView
        runtimes={RUNTIMES}
        overview={OVERVIEW}
        onRefresh={async () => {}}
        toast={() => {}}
        updateStatus={upd({ current_version: 'v0.5.1' })}
        nodes={[
          { ...HUB_NODE, version: 'v0.5.1', update: { capable: true, enabled: true } },
          {
            ...WORKER_NODE,
            version: 'v0.5.0',
            update: { capable: true, enabled: true, state: 'deferred', target: '0.5.1', detail: 'stale' },
          },
        ]}
      />,
    )
    const btn = await screen.findByRole('button', { name: '同步节点版本' })
    fireEvent.click(btn)
    await waitFor(() => expect(mockApi.updateRollNodes).toHaveBeenCalledTimes(1))
  })
})

describe('SettingsView git co-author setting', () => {
  const CO_AUTHOR_TRAILER = 'Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>'

  it('defaults to disabled when git_co_author_enabled is missing and shows required guidance', async () => {
    mockApi.settings.mockResolvedValue({})
    renderView({ updateStatus: upd() })

    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect(screen.getByText(CO_AUTHOR_TRAILER)).toBeTruthy()
    expect(screen.getByText(/仅影响新提交/)).toBeTruthy()
    expect(screen.getByText(/保留原作者/)).toBeTruthy()
    expect(screen.getByText(/无需用户填写邮箱或 Token/)).toBeTruthy()
    expect(screen.getByText(/不承诺 Contributors 统计/)).toBeTruthy()
  })

  it('enables, disables, and echoes persisted state after remount', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValueOnce({ git_co_author_enabled: '0' })
    mockApi.saveSettings
      .mockResolvedValueOnce({ git_co_author_enabled: '1' })
      .mockResolvedValueOnce({ git_co_author_enabled: '0' })

    const { unmount } = renderView({ updateStatus: upd(), toast })
    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('false')

    // Enable -> sends "1"
    fireEvent.click(sw)
    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledWith({ git_co_author_enabled: '1' }))
    await waitFor(() => expect(sw.getAttribute('aria-checked')).toBe('true'))
    expect(toast).toHaveBeenCalledWith('已开启共同作者署名', 'ok')

    // Remount simulates refresh reading persisted "1"
    unmount()
    mockApi.settings.mockResolvedValueOnce({ git_co_author_enabled: '1' })
    renderView({ updateStatus: upd(), toast })
    const refreshedSw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(refreshedSw.getAttribute('aria-checked')).toBe('true')

    // Disable -> sends "0"
    fireEvent.click(refreshedSw)
    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledWith({ git_co_author_enabled: '0' }))
    await waitFor(() => expect(refreshedSw.getAttribute('aria-checked')).toBe('false'))
    expect(toast).toHaveBeenCalledWith('已关闭共同作者署名', 'ok')
  })

  it('keeps switch state and shows error feedback when saving fails', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValueOnce({ git_co_author_enabled: '0' })
    mockApi.saveSettings.mockRejectedValueOnce(new Error('unknown setting keys: git_co_author_enabled'))

    renderView({ updateStatus: upd(), toast })
    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('false')

    fireEvent.click(sw)
    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledWith({ git_co_author_enabled: '1' }))
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect(await screen.findByRole('alert')).toBeTruthy()
    expect(screen.getByText('unknown setting keys: git_co_author_enabled')).toBeTruthy()
    expect(toast).toHaveBeenCalledWith('unknown setting keys: git_co_author_enabled', 'err')
  })

  it('keeps enabled state when disabling fails and clears error on retry success', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValueOnce({ git_co_author_enabled: '1' })
    mockApi.saveSettings
      .mockRejectedValueOnce(new Error('save failed'))
      .mockResolvedValueOnce({ git_co_author_enabled: '0' })

    renderView({ updateStatus: upd(), toast })
    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('true')

    fireEvent.click(sw)
    await waitFor(() => expect(screen.getByText('save failed')).toBeTruthy())
    expect(sw.getAttribute('aria-checked')).toBe('true')

    fireEvent.click(sw)
    await waitFor(() => expect(sw.getAttribute('aria-checked')).toBe('false'))
    expect(screen.queryByRole('alert')).toBeNull()
  })

  it('shows load error feedback when initial settings fetch fails', async () => {
    const toast = vi.fn()
    mockApi.settings.mockRejectedValueOnce(new Error('network error'))

    renderView({ updateStatus: upd(), toast })
    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect(await screen.findByText('network error')).toBeTruthy()
    expect(toast).toHaveBeenCalledWith('network error', 'err')
  })
})
