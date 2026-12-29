import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Agent, DiscordRolesOverview, RemoteRoleInfo } from '../types'
import { DiscordRolesView } from './DiscordRolesView'

vi.mock('../api', () => ({
  api: {
    discordRoles: vi.fn(),
    guildRoles: vi.fn(),
    setAgentRoleBinding: vi.fn(),
    syncDiscordRoles: vi.fn(),
    saveSettings: vi.fn(),
  },
}))
import { api } from '../api'

const mockApi = vi.mocked(api, true)

beforeAll(() => {
  // jsdom lacks PointerEvent; Radix Select gates open/select on pointerType.
  if (!window.PointerEvent) {
    window.PointerEvent = class extends MouseEvent {
      pointerId: number
      pointerType: string
      constructor(type: string, init: PointerEventInit = {}) {
        super(type, init)
        this.pointerId = init.pointerId ?? 1
        this.pointerType = init.pointerType ?? 'mouse'
      }
    } as unknown as typeof PointerEvent
  }
  Element.prototype.scrollIntoView = vi.fn()
  if (!Element.prototype.hasPointerCapture) {
    Element.prototype.hasPointerCapture = () => false
    Element.prototype.setPointerCapture = () => {}
    Element.prototype.releasePointerCapture = () => {}
  }
})

function makeAgent(id: string, name: string, enabled = true): Agent {
  return {
    id,
    name,
    avatar_url: '',
    role_prompt: 'role',
    runtime: 'mock',
    model: '',
    effort: '',
    mode: 'plan',
    api_base_url: '',
    api_key: '',
    enabled,
  }
}

const agents = [makeAgent('planner', '规划者'), makeAgent('executor', '执行者'), makeAgent('reviewer', '审查者', false)]

const remoteRoles: RemoteRoleInfo[] = [
  { id: 'r-exec', name: '执行者', mentionable: true, managed: false, position: 5 },
  { id: 'r-auto', name: '规划者', mentionable: true, managed: true, position: 4 },
]

function makeOverview(overrides: Partial<DiscordRolesOverview> = {}): DiscordRolesOverview {
  return {
    configured: true,
    enabled: true,
    last_sync_at: 1700000000,
    last_results: [
      {
        guild_id: 'g1',
        entries: [
          { agent_id: 'planner', agent_name: '规划者', role_id: 'role-1', action: 'created' },
          { agent_id: 'executor', agent_name: '执行者', role_id: 'r-exec', action: 'error', err: 'discord 403 Missing Permissions' },
        ],
      },
    ],
    guilds: [{ guild_id: 'g1', name: 'Test Guild' }],
    bindings: [
      { role_id: 'role-1', agent_id: 'planner', guild_id: 'g1', role_name: '规划者', managed: true, created_at: 1 },
      { role_id: 'r-exec', agent_id: 'executor', guild_id: 'g1', role_name: '执行者', managed: false, created_at: 2 },
    ],
    ...overrides,
  }
}

describe('DiscordRolesView', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockApi.discordRoles.mockResolvedValue(makeOverview())
    mockApi.guildRoles.mockResolvedValue(remoteRoles)
    mockApi.setAgentRoleBinding.mockResolvedValue({ ok: true })
    mockApi.syncDiscordRoles.mockResolvedValue({ results: [] })
    mockApi.saveSettings.mockResolvedValue({})
  })
  afterEach(cleanup)

  it('renders guilds, agents, bindings and last-sync status', async () => {
    render(<DiscordRolesView agents={agents} toast={vi.fn()} />)
    expect(await screen.findByText('Test Guild')).toBeTruthy()
    expect(screen.getByText('规划者')).toBeTruthy()
    expect(screen.getByText('执行者')).toBeTruthy()
    expect(screen.getByText('审查者')).toBeTruthy()
    // managed vs manual binding badges
    expect(screen.getByText(/自动 · 规划者/)).toBeTruthy()
    expect(screen.getByText(/手动 · 执行者/)).toBeTruthy()
    // sync status: created + error surfaces
    expect(screen.getByText('已创建')).toBeTruthy()
    expect(screen.getByText('失败')).toBeTruthy()
    expect(screen.getByText(/Missing Permissions/)).toBeTruthy()
    // disabled agent badge
    expect(screen.getByText('停用')).toBeTruthy()
  })

  it('shows unconfigured notice when discord bot is missing', async () => {
    mockApi.discordRoles.mockResolvedValue(makeOverview({ configured: false, guilds: [], bindings: [], last_results: null }))
    render(<DiscordRolesView agents={agents} toast={vi.fn()} />)
    expect(await screen.findByText(/未检测到 Discord Bot/)).toBeTruthy()
  })

  it('toggles auto-sync setting', async () => {
    render(<DiscordRolesView agents={agents} toast={vi.fn()} />)
    await screen.findByText('Test Guild')
    const sw = screen.getByRole('switch', { name: '切换身份组自动同步' })
    fireEvent.click(sw)
    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledWith({ role_sync_enabled: '0' }))
  })

  it('manual sync button calls sync endpoint and reloads', async () => {
    const toast = vi.fn()
    render(<DiscordRolesView agents={agents} toast={toast} />)
    await screen.findByText('Test Guild')
    fireEvent.click(screen.getByText('立即同步'))
    await waitFor(() => expect(mockApi.syncDiscordRoles).toHaveBeenCalled())
    await waitFor(() => expect(mockApi.discordRoles).toHaveBeenCalledTimes(2))
  })

  it('bind selector saves manual role binding', async () => {
    render(<DiscordRolesView agents={agents} toast={vi.fn()} />)
    await screen.findByText('Test Guild')
    await waitFor(() => expect(mockApi.guildRoles).toHaveBeenCalledWith('g1'))
    // planner row currently auto-bound: open its select and pick a manual role.
    const triggers = screen.getAllByRole('combobox')
    // Rows order follows agents prop: planner, executor, reviewer.
    // Radix Select: Enter on trigger opens, Enter on the focused option selects.
    fireEvent.keyDown(triggers[0], { key: 'Enter' })
    // The executor row trigger also displays "@执行者"; scope to the open listbox.
    const option = await screen.findByRole('option', { name: /执行者/ })
    fireEvent.keyDown(option, { key: 'Enter' })
    await waitFor(() =>
      expect(mockApi.setAgentRoleBinding).toHaveBeenCalledWith('planner', { guild_id: 'g1', role_id: 'r-exec' }),
    )
  })

  it('uses unified sticky header outside overflow-y-auto on mobile and excludes secondary notices', async () => {
    mockApi.discordRoles.mockResolvedValue(makeOverview({ enabled: false }))
    render(<DiscordRolesView agents={agents} toast={vi.fn()} />)
    await screen.findByText('Test Guild')

    const root = screen.getByTestId('discord-roles-view')
    expect(root.className).toContain('overflow-y-visible')
    expect(root.className).toContain('md:overflow-y-auto')
    expect(root.className).toContain('[@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible')
    expect(root.className).not.toContain('overflow-hidden')
    expect(root.className).not.toContain('overflow-x-hidden')

    const header = screen.getByTestId('discord-roles-sticky-header')
    expect(header.className).toContain('app-sticky-bar')
    expect(header.parentElement).toBe(root)
    expect(within(header).getByRole('heading', { name: 'Discord 身份组' })).toBeTruthy()
    expect(within(header).getByRole('switch', { name: '切换身份组自动同步' })).toBeTruthy()
    expect(within(header).getByRole('button', { name: '立即同步' })).toBeTruthy()
    expect(within(header).queryByText(/自动同步已关闭/)).toBeNull()
    expect(within(header).queryByText(/最近同步：/)).toBeNull()
  })
})
