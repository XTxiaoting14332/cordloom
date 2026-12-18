import { cleanup, render, screen } from '@testing-library/react'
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
})
