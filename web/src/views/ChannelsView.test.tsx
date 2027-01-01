import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Agent, Channel, NodeInfo } from '../types'
import { ChannelsView } from './ChannelsView'

vi.mock('../api', () => ({
  api: {
    nodes: vi.fn(),
    inspectWorkspacePath: vi.fn(),
    createChannel: vi.fn(),
    updateChannel: vi.fn(),
    deleteChannel: vi.fn(),
    resetWebhook: vi.fn(),
    channelMemory: vi.fn(),
    saveChannelMemory: vi.fn(),
  },
}))
import { api } from '../api'

const mockApi = vi.mocked(api, true)

const AGENTS: Agent[] = [
  {
    id: 'executor',
    name: '执行者',
    avatar_url: '',
    role_prompt: 'exec',
    runtime: 'mock',
    model: '',
    effort: '',
    mode: 'accept-edits',
    api_base_url: '',
    api_key: '',
    enabled: true,
  },
]

const NODES: NodeInfo[] = [
  {
    id: 'local',
    name: '本机 (Hub)',
    hostname: 'localhost',
    os: 'linux',
    arch: 'amd64',
    online: true,
    is_local: true,
  },
]

function makeChannel(overrides: Partial<Channel> = {}): Channel {
  return {
    id: 'ch-1',
    discord_channel_id: '123456789012345678',
    name: '核心仓库',
    default_agent_id: 'executor',
    node_id: 'local',
    webhook_url: '',
    repo_url: '',
    repo_path: '/repos/core',
    copy_files: '',
    setup_cmd: '',
    auto_push_branch: true,
    channel_prompt: '',
    turn_budget: 0,
    workspace_mode: 'local',
    ...overrides,
  }
}

beforeEach(() => {
  vi.clearAllMocks()
  mockApi.nodes.mockResolvedValue(NODES)
  mockApi.inspectWorkspacePath.mockResolvedValue({
    path: '/repos/core',
    exists: true,
    is_dir: true,
    mode: 'dir',
    reason: '检测到本地普通目录',
  })
})

afterEach(cleanup)

describe('ChannelsView local_worktree_enabled toggle', () => {
  it('defaults to disabled when missing and displays isolation, protection, and no-push guidance', async () => {
    const ch = makeChannel({ local_worktree_enabled: undefined })
    render(<ChannelsView channels={[ch]} agents={AGENTS} onRefresh={async () => {}} toast={() => {}} />)

    fireEvent.click(screen.getByText('# 核心仓库'))

    const sw = await screen.findByRole('switch', { name: '启用本地托管工作树隔离' })
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect(screen.getByText('普通目录直连（默认）')).toBeTruthy()
    expect(screen.getAllByText('托管隔离').length).toBeGreaterThan(0)
    expect(screen.getByText(/改动仅作用于隔离目录，不自动推送/)).toBeTruthy()
    expect(screen.getByText(/「存储管理」手动回源/)).toBeTruthy()
  })

  it('toggles local_worktree_enabled on, disables auto_push_branch, and submits boolean in updateChannel', async () => {
    const ch = makeChannel({ local_worktree_enabled: false, auto_push_branch: true })
    mockApi.updateChannel.mockResolvedValue({ ...ch, local_worktree_enabled: true })
    const toast = vi.fn()

    render(<ChannelsView channels={[ch]} agents={AGENTS} onRefresh={async () => {}} toast={toast} />)
    fireEvent.click(screen.getByText('# 核心仓库'))

    const sw = await screen.findByRole('switch', { name: '启用本地托管工作树隔离' })
    const autoPushCheckbox = screen.getByLabelText('自动推送分支') as HTMLInputElement
    expect(autoPushCheckbox.disabled).toBe(false)

    fireEvent.click(sw)
    expect(sw.getAttribute('aria-checked')).toBe('true')
    expect(autoPushCheckbox.disabled).toBe(true)

    fireEvent.click(screen.getByRole('button', { name: '保存配置' }))

    await waitFor(() =>
      expect(mockApi.updateChannel).toHaveBeenCalledWith(
        'ch-1',
        expect.objectContaining({
          local_worktree_enabled: true,
        }),
      ),
    )
    expect(toast).toHaveBeenCalledWith('频道配置已保存', 'ok')
  })

  it('shows 托管隔离 badge instead of 自动推送 on channel card when enabled', async () => {
    const ch = makeChannel({ local_worktree_enabled: true, auto_push_branch: true })
    render(<ChannelsView channels={[ch]} agents={AGENTS} onRefresh={async () => {}} toast={() => {}} />)

    await waitFor(() => expect(mockApi.nodes).toHaveBeenCalled())
    expect(screen.getByText('托管隔离')).toBeTruthy()
    expect(screen.queryByText('自动推送')).toBeNull()
  })

  it('creates new channel with local_worktree_enabled defaulting to false', async () => {
    const created = makeChannel({ id: 'ch-new', name: '新频道', local_worktree_enabled: false })
    mockApi.createChannel.mockResolvedValue(created)

    render(<ChannelsView channels={[]} agents={AGENTS} onRefresh={async () => {}} toast={() => {}} />)
    fireEvent.click(screen.getByRole('button', { name: '绑定频道' }))

    const sw = await screen.findByRole('switch', { name: '启用本地托管工作树隔离' })
    expect(sw.getAttribute('aria-checked')).toBe('false')

    fireEvent.change(screen.getByPlaceholderText('18-20 位数字 ID'), {
      target: { value: '999999999999999999' },
    })
    fireEvent.click(screen.getByRole('button', { name: '创建绑定' }))

    await waitFor(() =>
      expect(mockApi.createChannel).toHaveBeenCalledWith(
        expect.objectContaining({
          discord_channel_id: '999999999999999999',
          local_worktree_enabled: false,
        }),
      ),
    )
  })

  it('passes local_worktree_enabled to path inspection and shows unsupported warning for legacy workers', async () => {
    mockApi.inspectWorkspacePath.mockResolvedValue({
      path: '/tmp/plain-dir',
      exists: false,
      is_dir: false,
      mode: 'unsupported',
      reason: '执行节点 old-w 版本较旧，不支持托管本地工作树隔离，请升级 Worker 后再启用',
      local_worktree_enabled: true,
    })

    const ch = makeChannel({ name: '旧节点频道', repo_path: '/tmp/plain-dir', local_worktree_enabled: true, node_id: 'old-w' })
    render(<ChannelsView channels={[ch]} agents={AGENTS} onRefresh={async () => {}} toast={() => {}} />)

    fireEvent.click(screen.getByText('# 旧节点频道'))
    await waitFor(() =>
      expect(mockApi.inspectWorkspacePath).toHaveBeenCalledWith('/tmp/plain-dir', 'old-w', true),
    )
    expect(await screen.findByText('节点不支持托管隔离')).toBeTruthy()
  })
})

describe('ChannelsView mobile sticky header', () => {
  it('avoids overflow-y-auto on mobile/short-landscape root and keeps only header actions sticky', async () => {
    render(<ChannelsView channels={[makeChannel()]} agents={AGENTS} onRefresh={async () => {}} toast={() => {}} />)
    await waitFor(() => expect(mockApi.nodes).toHaveBeenCalled())

    const root = screen.getByTestId('channels-view')
    expect(root.className).toContain('overflow-y-visible')
    expect(root.className).toContain('md:overflow-y-auto')
    expect(root.className).toContain('[@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible')
    expect(root.className).not.toContain('overflow-hidden')
    expect(root.className).not.toContain('overflow-x-hidden')

    const header = screen.getByTestId('channels-sticky-header')
    expect(header.className).toContain('app-sticky-bar')
    expect(header.parentElement).toBe(root)
    expect(within(header).getByRole('heading', { name: '频道绑定' })).toBeTruthy()
    expect(within(header).getByPlaceholderText('搜索频道名称或仓库...')).toBeTruthy()
    expect(within(header).getByRole('button', { name: '绑定频道' })).toBeTruthy()
    expect(within(header).queryByText('执行节点')).toBeNull()
    expect(within(header).queryByRole('button', { name: '刷新节点' })).toBeNull()
  })
})
