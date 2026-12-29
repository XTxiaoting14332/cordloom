import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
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
  // jsdom lacks scrollIntoView; Radix Select calls it when opening.
  Element.prototype.scrollIntoView = vi.fn()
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

describe('SettingsView context management', () => {
  it('loads persisted values with defaults for missing keys', async () => {
    mockApi.settings.mockResolvedValue({
      session_context_budget_chars: '50000',
      session_rebuild_history_chars: '9000',
      turn_budget: '30',
    })
    renderView({ updateStatus: upd() })

    expect(await screen.findByText('上下文管理')).toBeTruthy()
    const budget = screen.getByDisplayValue('50000') as HTMLInputElement
    expect(budget.value).toBe('50000')
    expect((screen.getByDisplayValue('9000') as HTMLInputElement).value).toBe('9000')
    // Defaults for absent keys.
    expect((screen.getByDisplayValue('20') as HTMLInputElement).value).toBe('20')
    expect((screen.getByDisplayValue('4000') as HTMLInputElement).value).toBe('4000')
    expect((screen.getByDisplayValue('2000') as HTMLInputElement).value).toBe('2000')
    // Summary switch defaults to off; summary-only fields are disabled.
    const sw = screen.getByRole('switch', { name: '启用 AI 摘要压缩' })
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect((screen.getByDisplayValue('4000') as HTMLInputElement).disabled).toBe(true)
  })

  it('documents rebuild-only summaries, batched human delivery, and reset semantics', async () => {
    mockApi.settings.mockResolvedValue({})
    renderView({ updateStatus: upd() })

    const section = (await screen.findByText('上下文管理')).closest('section')
    expect(section?.textContent).toContain('只在会话重建时检查')
    expect(section?.textContent).toContain('仅累计已读且已退出原文窗口的历史')
    expect(section?.textContent).toContain('达到「摘要触发阈值」后按批次尝试压缩')
    expect(section?.textContent).toContain('产生额外开销且内容可能离开本机')
    expect(section?.textContent).toContain('摘要失败时保留已有摘要并继续普通滚动重建')
    expect(section?.textContent).toContain('未启用摘要时，窗口外历史对 Agent 不可见')
    expect(section?.textContent).toContain('清空会话与摘要状态并忽略重置前的消息，但保留聊天记录')
    expect(section?.textContent).toContain('凭据由该服务商运行时配置解析')
  })

  it('validates ranges and requires a provider when summary is enabled', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({ session_summary_enabled: '1', session_summary_provider: 'openai' })
    renderView({ updateStatus: upd(), toast })

    const budget = (await screen.findByDisplayValue('120000')) as HTMLInputElement
    fireEvent.change(budget, { target: { value: '20000000' } })
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))
    await waitFor(() => expect(toast).toHaveBeenCalledWith(expect.stringContaining('会话上下文预算'), 'err'))
    expect(mockApi.saveSettings).not.toHaveBeenCalled()

    // Enable summary without provider -> blocked client-side.
    mockApi.settings.mockResolvedValue({})
    cleanup()
    renderView({ updateStatus: upd(), toast })
    const sw = await screen.findByRole('switch', { name: '启用 AI 摘要压缩' })
    fireEvent.click(sw)
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith('启用 AI 摘要必须选择服务商', 'err'),
    )
    expect(mockApi.saveSettings).not.toHaveBeenCalled()
  })

  it('saves only context keys and echoes the server response', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({
      session_context_budget_chars: '120000',
      session_summary_enabled: '1',
      session_summary_provider: 'openai',
      session_summary_model: 'gpt-5-mini',
    })
    mockApi.saveSettings.mockResolvedValue({
      session_context_budget_chars: '60000',
      session_summary_enabled: '1',
      session_summary_provider: 'anthropic',
      session_summary_model: 'claude-haiku-4-5',
    })
    renderView({ updateStatus: upd(), toast })

    const budget = (await screen.findByDisplayValue('120000')) as HTMLInputElement
    fireEvent.change(budget, { target: { value: '60000' } })
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))

    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledTimes(1))
    const payload = mockApi.saveSettings.mock.calls[0][0]
    // Only the context keys are sent — other settings are never overwritten.
    expect(Object.keys(payload).sort()).toEqual(
      [
        'session_context_budget_chars',
        'session_rebuild_history_chars',
        'session_rebuild_history_msgs',
        'session_summary_enabled',
        'session_summary_max_chars',
        'session_summary_model',
        'session_summary_node',
        'session_summary_provider',
        'session_summary_runtime',
        'session_summary_source',
        'session_summary_trigger_chars',
      ].sort(),
    )
    expect(payload.session_context_budget_chars).toBe('60000')
    expect(payload.session_summary_enabled).toBe('1')
    expect(payload.session_summary_provider).toBe('openai')
    expect(toast).toHaveBeenCalledWith('上下文管理设置已保存', 'ok')
    // Echo: the persisted provider/model from the response are shown.
    await waitFor(() => expect(screen.getByDisplayValue('claude-haiku-4-5')).toBeTruthy())
  })

  it('shows server error feedback and keeps draft on save failure', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({})
    mockApi.saveSettings.mockRejectedValueOnce(new Error('unknown setting keys: session_summary_provider'))
    renderView({ updateStatus: upd(), toast })

    const budget = (await screen.findByDisplayValue('120000')) as HTMLInputElement
    fireEvent.change(budget, { target: { value: '80000' } })
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))

    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledTimes(1))
    const payload = mockApi.saveSettings.mock.calls[0][0]
    expect(Object.keys(payload).sort()).toEqual(
      [
        'session_context_budget_chars',
        'session_rebuild_history_chars',
        'session_rebuild_history_msgs',
        'session_summary_enabled',
        'session_summary_max_chars',
        'session_summary_model',
        'session_summary_node',
        'session_summary_provider',
        'session_summary_runtime',
        'session_summary_source',
        'session_summary_trigger_chars',
      ].sort(),
    )
    expect(payload.session_context_budget_chars).toBe('80000')
    expect(payload.turn_budget).toBeUndefined()
    expect(await screen.findByRole('alert')).toBeTruthy()
    expect(screen.getByText('unknown setting keys: session_summary_provider')).toBeTruthy()
    // Draft is preserved for retry.
    expect((screen.getByDisplayValue('80000') as HTMLInputElement).value).toBe('80000')
  })

  it('rejects control characters in summary model', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({ session_summary_enabled: '1', session_summary_provider: 'openai' })
    renderView({ updateStatus: upd(), toast })

    const model = (await screen.findByPlaceholderText('留空使用服务商默认模型')) as HTMLInputElement
    fireEvent.change(model, { target: { value: 'bad\x07model' } })
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith('摘要模型名称不能包含控制字符', 'err'),
    )
    expect(mockApi.saveSettings).not.toHaveBeenCalled()
  })
})

const SUMMARY_HUB: NodeInfo = {
  ...HUB_NODE,
  summary_runtimes: { claude: 5000 },
}

const SUMMARY_WORKER: NodeInfo = {
  ...WORKER_NODE,
  id: 'w3',
  name: 'builder',
  online: true,
  summary_runtimes: { codex: 9000, claude: 5000 },
}

const OFFLINE_SUMMARY_WORKER: NodeInfo = {
  ...OLD_WORKER,
  id: 'w4',
  name: 'stale-box',
  online: false,
  summary_runtimes: { pi: 5000 },
}

async function chooseOption(combobox: HTMLElement, optionText: string) {
  fireEvent.keyDown(combobox, { key: 'Enter' })
  const options = await screen.findAllByRole('option')
  const opt = options.find((o) => o.textContent?.includes(optionText))
  expect(opt, `option containing "${optionText}"`).toBeTruthy()
  fireEvent.keyDown(opt!, { key: 'Enter' })
}

function contextSection(): HTMLElement {
  const el = screen.getByText('上下文管理').closest('section')
  expect(el).toBeTruthy()
  return el as HTMLElement
}

describe('SettingsView summary source routing', () => {
  it('defaults to api source for legacy configs and keeps provider fields', async () => {
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_provider: 'openai',
    })
    renderView({ updateStatus: upd() })

    const section = contextSection()
    expect(await within(section).findByText('摘要来源')).toBeTruthy()
    expect(within(section).getByText('摘要服务商')).toBeTruthy()
    expect(within(section).getByText('摘要模型')).toBeTruthy()
    // Runtime-only fields stay hidden on the api source.
    expect(within(section).queryByText('摘要节点')).toBeNull()
    expect(within(section).queryByText('摘要运行时')).toBeNull()
    expect(within(section).getByText('服务商 API')).toBeTruthy()
    // api source never probes runtime models.
    expect(mockApi.runtimeModels).not.toHaveBeenCalled()
  })

  it('filters runtime candidates by online-node capability for thread scope', async () => {
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_source: 'runtime',
      session_summary_node: 'thread',
      session_summary_runtime: 'claude',
    })
    mockApi.runtimeModels.mockResolvedValue({
      runtime: 'claude',
      models: [{ id: 'claude-x', name: 'Claude X' }],
      cached: false,
    })
    renderView({
      updateStatus: upd(),
      nodes: [SUMMARY_HUB, SUMMARY_WORKER, OFFLINE_SUMMARY_WORKER],
    })

    const section = contextSection()
    expect(await within(section).findByText('摘要运行时')).toBeTruthy()
    // thread scope probes models unscoped — the bound node is unknown here.
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('claude', false, undefined))

    const comboboxes = within(section).getAllByRole('combobox')
    // [来源, 节点, 运行时] — the runtime picker is last.
    fireEvent.keyDown(comboboxes[2], { key: 'Enter' })
    const options = await screen.findAllByRole('option')
    const texts = options.map((o) => o.textContent || '')
    // claude is advertised by hub+worker, codex only by the worker;
    // pi exists solely on the offline node and must not appear.
    expect(texts.some((t) => t.includes('claude'))).toBe(true)
    expect(texts.some((t) => t.includes('codex'))).toBe(true)
    expect(texts.some((t) => t.includes('pi'))).toBe(false)
    const claudeOpt = options.find((o) => o.textContent?.includes('claude'))
    expect(claudeOpt?.textContent).toContain('本机')
    expect(claudeOpt?.textContent).toContain('builder')
  })

  it('scopes node and runtime options to an explicit worker and pins model probe', async () => {
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_source: 'runtime',
      session_summary_node: 'w3',
      session_summary_runtime: 'codex',
    })
    renderView({
      updateStatus: upd(),
      nodes: [SUMMARY_HUB, SUMMARY_WORKER, OFFLINE_SUMMARY_WORKER],
    })

    const section = contextSection()
    expect(await within(section).findByText('摘要节点')).toBeTruthy()
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('codex', false, 'w3'))

    const comboboxes = within(section).getAllByRole('combobox')
    fireEvent.keyDown(comboboxes[2], { key: 'Enter' })
    const options = await screen.findAllByRole('option')
    const texts = options.map((o) => o.textContent || '')
    // w3 advertises codex+claude; hub-only/offline runtimes are absent.
    expect(texts.some((t) => t.includes('codex'))).toBe(true)
    expect(texts.some((t) => t.includes('claude'))).toBe(true)
    expect(texts.some((t) => t.includes('pi'))).toBe(false)
  })

  it('keeps stale runtime and node values visible without retargeting', async () => {
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_source: 'runtime',
      session_summary_node: 'w-gone',
      session_summary_runtime: 'devin',
    })
    renderView({ updateStatus: upd(), nodes: [SUMMARY_HUB, SUMMARY_WORKER] })

    const section = contextSection()
    await within(section).findByText('摘要运行时')
    // Unknown node id can't be proven incapable locally — the probe is
    // still attempted against that node id and surfaces any backend error.
    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('devin', false, 'w-gone'))

    const comboboxes = within(section).getAllByRole('combobox')
    // Node picker keeps the stale id as a disabled "unknown node" entry.
    fireEvent.keyDown(comboboxes[1], { key: 'Enter' })
    let options = await screen.findAllByRole('option')
    const staleNode = options.find((o) => o.textContent?.includes('w-gone'))
    expect(staleNode?.textContent).toContain('未知节点')
    fireEvent.keyDown(comboboxes[1], { key: 'Escape' })

    fireEvent.keyDown(comboboxes[2], { key: 'Enter' })
    options = await screen.findAllByRole('option')
    const staleRt = options.find((o) => o.textContent?.includes('devin'))
    expect(staleRt).toBeTruthy()
    expect(staleRt?.textContent).toContain('未声明支持')
    expect(staleRt?.getAttribute('aria-disabled')).toBe('true')
  })

  it('requires a runtime when runtime source is enabled', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_source: 'runtime',
      session_summary_node: 'thread',
      session_summary_runtime: '',
    })
    renderView({ updateStatus: upd(), toast, nodes: [SUMMARY_HUB] })

    const budget = (await screen.findByDisplayValue('120000')) as HTMLInputElement
    fireEvent.change(budget, { target: { value: '60000' } })
    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))
    await waitFor(() =>
      expect(toast).toHaveBeenCalledWith('启用 AI 摘要必须选择运行时', 'err'),
    )
    expect(mockApi.saveSettings).not.toHaveBeenCalled()
  })

  it('saves runtime routing keys and preserves api provider settings', async () => {
    const toast = vi.fn()
    mockApi.settings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_provider: 'openai',
      session_summary_source: 'api',
    })
    mockApi.saveSettings.mockResolvedValue({
      session_summary_enabled: '1',
      session_summary_source: 'runtime',
      session_summary_node: 'local',
      session_summary_runtime: 'claude',
      session_summary_provider: 'openai',
    })
    renderView({ updateStatus: upd(), toast, nodes: [SUMMARY_HUB] })

    const section = contextSection()
    await within(section).findByText('摘要来源')

    // Switch source api -> runtime; provider value stays in the draft.
    const comboboxes = within(section).getAllByRole('combobox')
    await chooseOption(comboboxes[0], '节点运行时')

    const nextComboboxes = within(section).getAllByRole('combobox')
    await chooseOption(nextComboboxes[1], '本机 (Hub)')

    const finalComboboxes = within(section).getAllByRole('combobox')
    await chooseOption(finalComboboxes[2], 'claude')

    await waitFor(() => expect(mockApi.runtimeModels).toHaveBeenCalledWith('claude', false, 'local'))

    fireEvent.click(screen.getByRole('button', { name: '保存上下文设置' }))
    await waitFor(() => expect(mockApi.saveSettings).toHaveBeenCalledTimes(1))
    const payload = mockApi.saveSettings.mock.calls[0][0]
    expect(payload.session_summary_source).toBe('runtime')
    expect(payload.session_summary_node).toBe('local')
    expect(payload.session_summary_runtime).toBe('claude')
    // api provider config is preserved untouched while on runtime source.
    expect(payload.session_summary_provider).toBe('openai')
    expect(payload.session_summary_model).toBe('')
  })
})

describe('SettingsView git co-author setting', () => {
  const CO_AUTHOR_TRAILER = 'Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>'

  it('defaults to disabled when git_co_author_enabled is missing and shows the fixed trailer', async () => {
    mockApi.settings.mockResolvedValue({})
    renderView({ updateStatus: upd() })

    const sw = await screen.findByRole('switch', { name: '将 Cordloom 添加为共同作者' })
    expect(sw.getAttribute('aria-checked')).toBe('false')
    expect(screen.getByText(CO_AUTHOR_TRAILER)).toBeTruthy()
    expect(screen.queryByText(/仅影响新提交/)).toBeNull()
    expect(screen.queryByText(/不承诺 Contributors 统计/)).toBeNull()
    expect(screen.queryByText('已开启')).toBeNull()
    expect(screen.queryByText('已关闭')).toBeNull()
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

describe('SettingsView mobile sticky header and section navigation', () => {
  it('uses unified sticky header outside overflow-y-auto, syncs offset height, jumps to sections, and surfaces dirty state', async () => {
    const origResizeObserver = globalThis.ResizeObserver
    const observerCallbacks: ResizeObserverCallback[] = []
    class MockResizeObserver {
      constructor(cb: ResizeObserverCallback) {
        observerCallbacks.push(cb)
      }
      observe() {}
      disconnect() {}
      unobserve() {}
    }
    globalThis.ResizeObserver = MockResizeObserver as unknown as typeof ResizeObserver

    try {
      const { unmount } = renderView({ updateStatus: upd(), nodes: [HUB_NODE] })
      await screen.findByText('上下文管理')

      const root = screen.getByTestId('settings-view')
      expect(root.className).toContain('overflow-y-visible')
      expect(root.className).toContain('md:overflow-y-auto')
      expect(root.className).toContain('[@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible')
      expect(root.className).not.toContain('overflow-hidden')
      expect(root.className).not.toContain('overflow-x-hidden')

      const header = screen.getByTestId('settings-sticky-header')
      expect(header.className).toContain('app-sticky-bar')
      expect(header.parentElement).toBe(root)
      expect(within(header).getByRole('heading', { name: '系统设置' })).toBeTruthy()
      expect(within(header).queryByText(/所有字符预算均按/)).toBeNull()

      const rectSpy = vi.spyOn(header, 'getBoundingClientRect').mockReturnValue({
        height: 73.2,
        width: 375,
        top: 0,
        left: 0,
        right: 375,
        bottom: 73.2,
        x: 0,
        y: 0,
        toJSON: () => ({}),
      })
      observerCallbacks.forEach((cb) => cb([], {} as ResizeObserver))
      expect(root.style.getPropertyValue('--settings-sticky-header-h')).toBe('74px')

      const nav = within(header).getByRole('navigation', { name: '设置分区导航' })
      expect(within(nav).getByRole('button', { name: '更新' })).toBeTruthy()
      expect(within(nav).getByRole('button', { name: '节点' })).toBeTruthy()
      expect(within(nav).getByRole('button', { name: '调度' })).toBeTruthy()
      expect(within(nav).getByRole('button', { name: '上下文' })).toBeTruthy()
      expect(within(nav).getByRole('button', { name: '署名' })).toBeTruthy()
      expect(within(nav).getByRole('button', { name: '运行时' })).toBeTruthy()

      const runtimeSection = document.getElementById('settings-runtimes')
      expect(runtimeSection).toBeTruthy()
      expect(runtimeSection?.style.scrollMarginTop).toBe(
        'calc(var(--app-sticky-top, 0px) + var(--settings-sticky-header-h, 0px) + 16px)',
      )
      const scrollToSpy = vi.fn()
      const origScrollTo = window.scrollTo
      window.scrollTo = scrollToSpy
      const origScrollY = window.scrollY
      Object.defineProperty(window, 'scrollY', { configurable: true, value: 120 })
      const runtimeRectSpy = runtimeSection
        ? vi.spyOn(runtimeSection, 'getBoundingClientRect').mockReturnValue({
            top: 400,
            bottom: 600,
            left: 0,
            right: 375,
            width: 375,
            height: 200,
            x: 0,
            y: 400,
            toJSON: () => ({}),
          })
        : null
      try {
        fireEvent.click(within(nav).getByRole('button', { name: '运行时' }))
        // 120 (scrollY) + 400 (el.top) - 0 (stickyTop in jsdom) - 74 (headerH) - 16 (gap) = 430
        expect(scrollToSpy).toHaveBeenCalledWith({ top: 430, behavior: 'smooth' })
      } finally {
        runtimeRectSpy?.mockRestore()
        Object.defineProperty(window, 'scrollY', { configurable: true, value: origScrollY })
        window.scrollTo = origScrollTo
      }

      expect(within(header).queryByText('未保存')).toBeNull()
      fireEvent.click(screen.getByRole('switch', { name: '启用 AI 摘要压缩' }))
      expect(within(header).getByText('未保存')).toBeTruthy()

      rectSpy.mockRestore()
      unmount()
      expect(root.style.getPropertyValue('--settings-sticky-header-h')).toBe('')
    } finally {
      globalThis.ResizeObserver = origResizeObserver
    }
  })
})
