import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Agent, ModelListResult, RuntimeInfo } from '../types'
import { AgentsView } from './AgentsView'

vi.mock('../api', () => ({
  api: {
    runtimeModels: vi.fn(),
    probeRuntimeModels: vi.fn(),
    createAgent: vi.fn(),
    updateAgent: vi.fn(),
    deleteAgent: vi.fn(),
    uploadAvatar: vi.fn(),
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

const KIMI_HINT = 'plan→Plan；accept-edits→Default（敏感操作走审批）；auto→Auto（自动批准敏感操作）'
const PI_HINT = 'Pi 无内置审批：plan/accept-edits/auto 分别映射为只读/禁 shell/默认工具集'

const runtimes: RuntimeInfo[] = [
  {
    id: 'kimi',
    name: 'Kimi Code',
    command: 'kimi acp',
    category: 'cli',
    available: true,
    unavailable_label: '未安装',
    recommended: true,
    mode_hint: KIMI_HINT,
  },
  {
    id: 'pi',
    name: 'Pi',
    command: 'pi --mode rpc',
    category: 'cli',
    available: true,
    unavailable_label: '未安装',
    recommended: false,
    mode_hint: PI_HINT,
  },
  {
    id: 'acp',
    name: 'Antigravity CLI',
    command: 'agy_acp_server',
    category: 'cli',
    available: false,
    unavailable_label: '未安装',
    recommended: false,
  },
]

function makeAgent(id: string, name: string, runtime: string, mode = 'plan'): Agent {
  return {
    id,
    name,
    avatar_url: '',
    role_prompt: 'role prompt',
    runtime,
    model: '',
    effort: '',
    mode,
    api_base_url: '',
    api_key: '',
    enabled: true,
  }
}

function kimiModels(): ModelListResult {
  return {
    runtime: 'kimi',
    models: [
      { id: 'kimi-code/kimi-for-coding', name: 'Kimi For Coding', is_default: true, efforts: ['low', 'high', 'max'], default_effort: 'high' },
      { id: 'opencode/big-pickle', name: 'Big Pickle' },
    ],
    default_model: 'kimi-code/kimi-for-coding',
    default_efforts: ['low', 'high', 'max'],
    default_effort: 'high',
    cached: false,
  }
}

function renderView(agents: Agent[] = []) {
  return render(
    <AgentsView agents={agents} channels={[]} runtimes={runtimes} onRefresh={async () => {}} toast={vi.fn()} />,
  )
}

async function openAgentCard(name: string) {
  fireEvent.click(await screen.findByText(name))
  await screen.findByText(`编辑 · ${name}`)
}

beforeEach(() => {
  vi.clearAllMocks()
  mockApi.runtimeModels.mockImplementation((rtId: string) =>
    Promise.resolve(rtId === 'kimi' ? kimiModels() : { runtime: rtId, models: [], cached: false }),
  )
  mockApi.probeRuntimeModels.mockResolvedValue({ runtime: 'openai', models: [], cached: false })
  mockApi.createAgent.mockImplementation((a: Partial<Agent>) =>
    Promise.resolve({ ...makeAgent(a.id || 'gen-id', a.name || 'new', a.runtime || 'kimi', a.mode || 'plan'), ...a } as Agent),
  )
  mockApi.updateAgent.mockImplementation((id: string, body: Partial<Agent>) =>
    Promise.resolve({ ...makeAgent(id, 'x', 'kimi'), ...body } as Agent),
  )
  mockApi.deleteAgent.mockResolvedValue({ ok: true })
  mockApi.uploadAvatar.mockResolvedValue({ url: '/avatars/x.png' })
})

afterEach(cleanup)

describe('AgentsView kimi/pi runtimes', () => {
  it('shows kimi mode_hint and probes/refreshes kimi models on edit', async () => {
    renderView([makeAgent('ag-kimi', 'KimiBot', 'kimi')])
    await openAgentCard('KimiBot')

    // mode_hint under 权限模式
    expect(await screen.findByText(KIMI_HINT)).toBeTruthy()

    // drawer auto-probes models once
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('kimi', false))

    // model combobox trigger shows default option meta once models load
    const trigger = await screen.findByTitle(/默认 · kimi-code\/kimi-for-coding/)
    fireEvent.click(trigger)
    fireEvent.click(await screen.findByText('Big Pickle'))
    expect(trigger.textContent).toContain('Big Pickle')

    // 刷新 button forces a re-probe
    fireEvent.click(screen.getByText('刷新'))
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('kimi', true))
  })

  it('shows pi mode_hint after switching runtime in the drawer', async () => {
    renderView([makeAgent('ag-kimi', 'KimiBot', 'kimi')])
    await openAgentCard('KimiBot')
    await screen.findByText(KIMI_HINT)

    // Runtime SelectField is the second combobox in the drawer (after 探测机器).
    const comboboxes = screen.getAllByRole('combobox')
    fireEvent.keyDown(comboboxes[1], { key: 'Enter' })
    const options = await screen.findAllByRole('option')
    const piOption = options.find((o) => o.textContent?.includes('pi --mode rpc'))
    expect(piOption).toBeTruthy()
    fireEvent.keyDown(piOption!, { key: 'Enter' })

    expect(await screen.findByText(PI_HINT)).toBeTruthy()
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('pi', false))
  })

  it('displays missing-CLI model probe errors for pi', async () => {
    mockApi.runtimeModels.mockResolvedValue({
      runtime: 'pi',
      models: [],
      cached: false,
      error: 'pi not found: exec: "pi": executable file not found in $PATH',
    })
    renderView([makeAgent('ag-pi', 'PiBot', 'pi', 'auto')])
    await openAgentCard('PiBot')

    expect(await screen.findByText(PI_HINT)).toBeTruthy()
    expect(await screen.findByText(/executable file not found/)).toBeTruthy()
    // mode badge on the card reflects auto mode
    expect(screen.getAllByText('自动放行').length).toBeGreaterThan(0)
  })

  it('creates a new kimi agent through the drawer form', async () => {
    renderView([])
    fireEvent.click(await screen.findByRole('button', { name: '新建 Agent' }))
    await screen.findByRole('dialog')

    // kimi is recommended+available → default runtime
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('kimi', false))
    expect(await screen.findByText(KIMI_HINT)).toBeTruthy()

    fireEvent.change(screen.getByPlaceholderText('例如：架构规划者'), { target: { value: 'KimiBot' } })
    fireEvent.change(screen.getByPlaceholderText('留空自动生成'), { target: { value: 'ag-kimi' } })
    fireEvent.change(screen.getByPlaceholderText('定义该 Agent 的专长、工作流程、约束和回复风格...'), {
      target: { value: '你是 Kimi 执行者' },
    })

    fireEvent.click(screen.getByText('创建 Agent'))
    await waitFor(() =>
      expect(mockApi.createAgent).toHaveBeenCalledWith(
        expect.objectContaining({
          id: 'ag-kimi',
          name: 'KimiBot',
          runtime: 'kimi',
          mode: 'plan',
          role_prompt: '你是 Kimi 执行者',
        }),
      ),
    )
  })

  it('saves mode change on an existing pi agent', async () => {
    mockApi.runtimeModels.mockResolvedValue({ runtime: 'pi', models: [], cached: false })
    renderView([makeAgent('ag-pi', 'PiBot', 'pi', 'plan')])
    await openAgentCard('PiBot')
    await screen.findByText(PI_HINT)

    // plan → auto via the mode segmented buttons
    fireEvent.click(screen.getByText('自动放行'))
    fireEvent.click(screen.getByText('保存更改'))

    await waitFor(() =>
      expect(mockApi.updateAgent).toHaveBeenCalledWith(
        'ag-pi',
        expect.objectContaining({ runtime: 'pi', mode: 'auto' }),
      ),
    )
  })
})

describe('AgentsView mobile sticky header', () => {
  it('avoids overflow-y-auto on mobile/short-landscape root and keeps only title, search, and create button sticky', () => {
    renderView([makeAgent('ag-kimi', 'KimiBot', 'kimi')])

    const root = screen.getByTestId('agents-view')
    expect(root.className).toContain('overflow-y-visible')
    expect(root.className).toContain('md:overflow-y-auto')
    expect(root.className).toContain('[@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible')
    expect(root.className).not.toContain('overflow-hidden')
    expect(root.className).not.toContain('overflow-x-hidden')

    const header = screen.getByTestId('agents-sticky-header')
    expect(header.className).toContain('app-sticky-bar')
    expect(header.parentElement).toBe(root)
    expect(within(header).getByRole('heading', { name: 'Agent 名册' })).toBeTruthy()
    expect(within(header).getByPlaceholderText('搜索 Agent、模型或运行时...')).toBeTruthy()
    expect(within(header).getByRole('button', { name: '新建 Agent' })).toBeTruthy()
    expect(within(header).queryByText('KimiBot')).toBeNull()
  })
})
