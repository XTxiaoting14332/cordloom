import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { useState, type ComponentProps } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Page } from '../api'
import type { Agent, Approval, BatchStats, Channel, OverviewResponse, Run, Thread, ThreadBatchWithStats, ThreadDiffResponse, ThreadMessage, WorkflowRun } from '../types'
import { WorkbenchView, type WorkbenchSubTab } from './WorkbenchView'

vi.mock('../api', () => ({
  api: {
    threadMessages: vi.fn(),
    runs: vi.fn(),
    threadBatches: vi.fn(),
    threadTaskGraphs: vi.fn(),
    submitTaskBoard: vi.fn(),
    threadWorkflowRuns: vi.fn(),
    approvals: vi.fn(),
    threadDiff: vi.fn(),
    runLog: vi.fn(),
    sendThreadMessage: vi.fn(),
    stopThread: vi.fn(),
    resetThread: vi.fn(),
    deleteThread: vi.fn(),
    decideApproval: vi.fn(),
    nodes: vi.fn(),
    cleanups: vi.fn(),
    updateThreadNode: vi.fn(),
    retryUnknownThread: vi.fn(),
    resolveUnknownThread: vi.fn(),
    retryCleanup: vi.fn(),
    deleteCleanup: vi.fn(),
  },
}))
import { api } from '../api'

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

function makeMessage(id: number, threadId: string, content: string): ThreadMessage {
  return {
    id,
    thread_id: threadId,
    author_type: 'agent',
    author_id: 'executor',
    kind: 'speech',
    content,
    discord_msg_id: '',
    created_at: 1700000000 + id,
  }
}

type MsgOpts = Parameters<typeof api.threadMessages>[1]

function makeRun2(id: string): Run {
  return {
    id,
    thread_id: 'th-a',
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
}

function makeBatchStats(overrides: Partial<BatchStats>): BatchStats {
  return {
    batch_id: 'b-1',
    run_count: 0,
    metrics_count: 0,
    repair_count: 0,
    local_repairs: 0,
    status_counts: {},
    runtime_ms: 0,
    queue_ms: 0,
    prepare_ms: 0,
    approval_wait_ms: 0,
    handoff_ms: 0,
    first_event_count: 0,
    avg_first_event_ms: 0,
    wall_ms: 0,
    last_activity_at: 0,
    ...overrides,
  }
}

function makeBatchWithStats(id: string, goal: string, stats: BatchStats): ThreadBatchWithStats {
  return {
    id,
    thread_id: 'th-a',
    goal,
    scope: '',
    acceptance: '',
    owner_agent_id: 'executor',
    status: 'done',
    progress: '',
    progress_at: 0,
    created_at: 1700000000,
    updated_at: 1700000000,
    stats,
  }
}

const channels: Channel[] = []
const agents: Agent[] = []
const overview: OverviewResponse = { queue: { active_slots: 0, max_concurrent: 2 }, auth_health: {} }
const pendingApprovals: import('../types').Approval[] = []

interface Props {
  threads: Thread[]
  selectedThreadId: string
  activeSubTab: WorkbenchSubTab
  toastFn?: ComponentProps<typeof WorkbenchView>['toast']
  focusRunId?: string
  onFocusRunHandled?: () => void
}

const noop = () => {}
const noopAsync = async () => {}

function renderView({ threads, selectedThreadId, activeSubTab, toastFn, focusRunId, onFocusRunHandled }: Props) {
  return (
    <WorkbenchView
      threads={threads}
      channels={channels}
      agents={agents}
      overview={overview}
      pendingApprovals={pendingApprovals}
      selectedThreadId={selectedThreadId}
      activeSubTab={activeSubTab}
      threadFilter="all"
      threadsHasMore={false}
      threadsLoadingMore={false}
      onChangeFilter={noop}
      onSelectThread={noop}
      onChangeSubTab={noop}
      onRefresh={noopAsync}
      onLoadMoreThreads={noop}
      onThreadRemoved={noop}
      focusRunId={focusRunId}
      onFocusRunHandled={onFocusRunHandled}
      toast={toastFn ?? noop}
    />
  )
}

const threads = [makeThread('th-a', '任务A'), makeThread('th-b', '任务B')]

beforeEach(() => {
  vi.clearAllMocks()
  mockApi.runs.mockResolvedValue(emptyPage<Run>())
  mockApi.threadBatches.mockResolvedValue([])
  mockApi.threadTaskGraphs.mockResolvedValue([])
  mockApi.threadWorkflowRuns.mockResolvedValue([])
  mockApi.approvals.mockResolvedValue(emptyPage<import('../types').Approval>())
  mockApi.nodes.mockResolvedValue([])
  mockApi.cleanups.mockResolvedValue([])
})

afterEach(cleanup)

describe('WorkbenchView async races', () => {
  it('ignores a late response from a previously selected thread', async () => {
    const pendingA = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((id: string) =>
      id === 'th-a' ? pendingA.promise : Promise.resolve({ items: [makeMessage(2, 'th-b', 'BBB-MSG-B')], hasMore: false, nextCursor: '' }),
    )

    const { rerender } = render(
      renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }),
    )
    expect(mockApi.threadMessages).toHaveBeenCalledWith('th-a', expect.anything())

    // Switch to th-b before th-a's request resolves.
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    await screen.findByText('BBB-MSG-B')

    // th-a resolves late — must not clobber th-b's view.
    await act(async () => {
      pendingA.resolve({ items: [makeMessage(1, 'th-a', 'AAA-MSG-A')], hasMore: false, nextCursor: '' })
    })

    expect(screen.queryByText('AAA-MSG-A')).toBeNull()
    expect(screen.getByText('BBB-MSG-B')).toBeTruthy()
    expect(screen.queryByText('正在加载对话流...')).toBeNull()
  })

  it('aborts in-flight requests on unmount', async () => {
    const pending = deferred<Page<ThreadMessage>>()
    let capturedSignal: AbortSignal | undefined
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      capturedSignal = opts?.signal
      return pending.promise
    })

    const { unmount } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    unmount()

    expect(capturedSignal?.aborted).toBe(true)

    await act(async () => {
      pending.resolve({ items: [makeMessage(1, 'th-a', 'AAA-MSG-A')], hasMore: false, nextCursor: '' })
    })
  })

  it('keeps a stale request from clearing the newer loading state', async () => {
    // Two rapid switches: th-a (slow), th-b (fast), th-a again is not possible
    // via prop change without another render, so exercise refresh-style staleness
    // by switching th-a -> th-b where th-b's response lands first and th-a's
    // finally cannot reset th-b's loading flag.
    const pendingA = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((id: string) =>
      id === 'th-a' ? pendingA.promise : Promise.resolve({ items: [makeMessage(2, 'th-b', 'BBB-MSG-B')], hasMore: false, nextCursor: '' }),
    )

    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    await screen.findByText('BBB-MSG-B')
    expect(screen.queryByText('正在加载对话流...')).toBeNull()

    await act(async () => {
      pendingA.resolve({ items: [makeMessage(1, 'th-a', 'AAA-MSG-A')], hasMore: false, nextCursor: '' })
    })
    // Loading state stays cleared after the stale finally runs.
    expect(screen.queryByText('正在加载对话流...')).toBeNull()
    expect(screen.getByText('BBB-MSG-B')).toBeTruthy()
  })

  it('loads older message pages and merges them without duplicates', async () => {
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (!opts?.beforeId) {
        return Promise.resolve({
          items: [makeMessage(8, 'th-a', 'MSG-8'), makeMessage(9, 'th-a', 'MSG-9')],
          hasMore: true,
          nextCursor: '8',
        })
      }
      return Promise.resolve({
        items: [makeMessage(6, 'th-a', 'MSG-6'), makeMessage(7, 'th-a', 'MSG-7')],
        hasMore: false,
        nextCursor: '',
      })
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    await screen.findByText('MSG-9')

    const btn = screen.getByRole('button', { name: /加载更早的消息/ })
    fireEvent.click(btn)

    await screen.findByText('MSG-6')
    expect(screen.getByText('MSG-7')).toBeTruthy()
    expect(screen.getByText('MSG-8')).toBeTruthy()
    expect(screen.getByText('MSG-9')).toBeTruthy()
    // hasMore=false now — button should be gone.
    expect(screen.queryByRole('button', { name: /加载更早的消息/ })).toBeNull()
  })

  it('does not surface a stale request failure as a toast', async () => {
    const toastFn = vi.fn()
    const pendingA = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((id: string) =>
      id === 'th-a' ? pendingA.promise : Promise.resolve({ items: [makeMessage(2, 'th-b', 'BBB-MSG-B')], hasMore: false, nextCursor: '' }),
    )

    const { rerender } = render(
      renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages', toastFn }),
    )
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages', toastFn }))
    await screen.findByText('BBB-MSG-B')

    await act(async () => {
      pendingA.reject(new Error('stale failure'))
    })

    expect(toastFn).not.toHaveBeenCalled()
    expect(screen.getByText('BBB-MSG-B')).toBeTruthy()
  })

  it('ignores a late run-log response after switching runs', async () => {
    const runA: Run = {
      id: 'run-1', thread_id: 'th-a', agent_id: 'executor', trigger_msg_id: 0,
      is_repair: false, status: 'succeeded', action: '', error_msg: '',
      started_at: 200, ended_at: 201, duration_ms: 1000, token_usage: '', log_path: '',
    }
    const runB: Run = { ...runA, id: 'run-2', started_at: 100, ended_at: 101 }
    mockApi.runs.mockResolvedValue({ items: [runA, runB], hasMore: false, nextCursor: '' })
    const logA = deferred<{ log: string }>()
    mockApi.runLog.mockImplementation((id: string) =>
      id === 'run-1' ? logA.promise : Promise.resolve({ log: 'LOG-B' }),
    )

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    await screen.findAllByText('executor')

    // Open run-1's log (pending), then switch to run-2's log.
    fireEvent.click(screen.getAllByRole('button', { name: '查看日志' })[0])
    fireEvent.click(screen.getByRole('button', { name: '查看日志' }))
    await screen.findByText('LOG-B')

    await act(async () => {
      logA.resolve({ log: 'LOG-A' })
    })

    expect(screen.queryByText('LOG-A')).toBeNull()
    expect(screen.getByText('LOG-B')).toBeTruthy()
  })

  it('opens a focused run log once and clears the focus request', async () => {
    const run = makeRun2('run-deep')
    mockApi.runs.mockResolvedValue({ items: [run], hasMore: false, nextCursor: '' })
    mockApi.runLog.mockResolvedValue({ log: 'LOG-DEEP' })
    const handled = vi.fn()

    const { rerender } = render(renderView({
      threads,
      selectedThreadId: 'th-a',
      activeSubTab: 'runs',
      focusRunId: 'run-deep',
      onFocusRunHandled: handled,
    }))

    await screen.findByText('LOG-DEEP')
    expect(mockApi.runLog).toHaveBeenCalledWith('run-deep', 300, expect.anything())
    expect(handled).toHaveBeenCalledTimes(1)
    expect(screen.getByRole('button', { name: '收起日志' })).toBeTruthy()

    rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs', onFocusRunHandled: handled }))
    fireEvent.click(await screen.findByRole('button', { name: '收起日志' }))
    expect(screen.queryByText('LOG-DEEP')).toBeNull()
    rerender(renderView({
      threads,
      selectedThreadId: 'th-a',
      activeSubTab: 'runs',
      focusRunId: 'run-deep',
      onFocusRunHandled: handled,
    }))
    await screen.findByText('LOG-DEEP')
    expect(mockApi.runLog).toHaveBeenCalledTimes(2)
  })

  it('ignores a stale diff response after switching threads', async () => {
    const diffA = deferred<ThreadDiffResponse>()
    const diffB: ThreadDiffResponse = {
      thread: threads[1],
      diff: { stat: '', commits: 'COMMIT-B', patch: '', line_count: 0, truncated: false, dirty: false, dirty_status: '' },
      compare_url: '',
    }
    mockApi.threadDiff.mockImplementation((id: string) =>
      id === 'th-a' ? diffA.promise : Promise.resolve(diffB),
    )

    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'diff' }))
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'diff' }))
    await screen.findByText('COMMIT-B')

    await act(async () => {
      diffA.resolve({
        thread: threads[0],
        diff: { stat: '', commits: 'COMMIT-A', patch: '', line_count: 0, truncated: false, dirty: false, dirty_status: '' },
        compare_url: '',
      })
    })

    expect(screen.queryByText('COMMIT-A')).toBeNull()
    expect(screen.getByText('COMMIT-B')).toBeTruthy()
  })

  it('keeps thread and global approval lists isolated while both load', async () => {
    const threadAppr = deferred<Page<Approval>>()
    const globalAppr: Approval = {
      id: 'ap-1', run_id: 'run-1', thread_id: 'th-b', action_desc: 'APPR-ALL',
      risk_level: 'low', status: 'pending', discord_msg_id: '', created_at: 1700000001, decided_at: 0,
    }
    mockApi.approvals.mockImplementation((opts?: { threadId?: string }) =>
      opts?.threadId ? threadAppr.promise : Promise.resolve({ items: [globalAppr], hasMore: false, nextCursor: '' }),
    )

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'approvals' }))
    // Switch to the global view while the per-thread request is still pending.
    fireEvent.click(await screen.findByRole('button', { name: '查看全局记录' }))
    await screen.findByText('APPR-ALL')

    await act(async () => {
      threadAppr.resolve({
        items: [{ ...globalAppr, id: 'ap-2', action_desc: 'APPR-THREAD' }],
        hasMore: false,
        nextCursor: '',
      })
    })

    expect(screen.getByText('APPR-ALL')).toBeTruthy()
    expect(screen.queryByText('APPR-THREAD')).toBeNull()
  })
})

describe('WorkbenchView batch stats card', () => {
  function batchCard(goal: string): HTMLElement {
    const el = screen.getByText(goal)
    const card = el.closest('.stripe-card')
    if (!card) throw new Error(`no batch card for ${goal}`)
    return card as HTMLElement
  }

  it('shows measured 0ms stage sums and a 0ms first-event average when samples exist', async () => {
    mockApi.threadBatches.mockResolvedValue([
      makeBatchWithStats('b-zero', '全零批次', makeBatchStats({
        run_count: 2,
        metrics_count: 2,
        local_repairs: 1,
        status_counts: { done: 2 },
        first_event_count: 1,
        avg_first_event_ms: 0,
      })),
    ])

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    fireEvent.click(await screen.findByRole('tab', { name: /执行可视化/ }))
    await screen.findByText('全零批次')

    const card = batchCard('全零批次')
    expect(card.textContent).toContain('指标样本')
    expect(card.textContent).toContain('2/2')
    expect(card.textContent).toContain('本地修复 1')
    // Every stage sum is a measured 0 across sampled runs: must render 0ms,
    // not the "-" that fmtDuration gives zero, nor the unknown em-dash.
    expect(card.textContent).not.toContain('—')
    expect(card.textContent).toContain('首事件均值')
    expect(card.textContent).toContain('0ms')
    expect(card.textContent).toContain('（1）')
  })

  it('shows unknown for stage sums and hides first-event average when no run has metrics', async () => {
    mockApi.threadBatches.mockResolvedValue([
      makeBatchWithStats('b-none', '无样本批次', makeBatchStats({
        run_count: 3,
        metrics_count: 0,
        status_counts: { done: 2, failed: 1 },
      })),
    ])

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    fireEvent.click(await screen.findByRole('tab', { name: /执行可视化/ }))
    await screen.findByText('无样本批次')

    const card = batchCard('无样本批次')
    expect(card.textContent).toContain('指标样本')
    expect(card.textContent).toContain('0/3')
    // No metrics samples: stage sums are unknown (em-dash), and with zero
    // first-event samples the average must not render at all.
    expect(card.textContent).toContain('—')
    expect(card.textContent).not.toContain('首事件均值')
    expect(card.textContent).not.toContain('0ms')
  })
})

describe('WorkbenchView slow-request loading states', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })
  afterEach(() => {
    vi.useRealTimers()
  })

  it('clears message loading when a silent poll supersedes a slow initial load', async () => {
    const slow = deferred<Page<ThreadMessage>>()
    let calls = 0
    mockApi.threadMessages.mockImplementation(() => {
      calls++
      return calls === 1
        ? slow.promise
        : Promise.resolve({ items: [makeMessage(9, 'th-a', 'POLL-MSG')], hasMore: false, nextCursor: '' })
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0)
    })
    expect(screen.getByText('正在加载对话流...')).toBeTruthy()

    // The 10s silent poll supersedes the in-flight initial request.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    expect(screen.queryByText('正在加载对话流...')).toBeNull()
    expect(screen.getByText('POLL-MSG')).toBeTruthy()

    // The stale initial response must not overwrite the polled data.
    await act(async () => {
      slow.resolve({ items: [makeMessage(1, 'th-a', 'SLOW-MSG')], hasMore: false, nextCursor: '' })
    })
    expect(screen.queryByText('SLOW-MSG')).toBeNull()
    expect(screen.getByText('POLL-MSG')).toBeTruthy()
  })

  it('clears runs loading when a silent poll supersedes a slow initial load', async () => {
    const slow = deferred<Page<Run>>()
    let calls = 0
    mockApi.runs.mockImplementation(() => {
      calls++
      return calls === 1
        ? slow.promise
        : Promise.resolve({ items: [makeRun2('run-9')], hasMore: false, nextCursor: '' })
    })

    const { container } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0)
    })
    expect(screen.getByText('正在加载执行记录...')).toBeTruthy()

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10000)
    })
    expect(screen.queryByText('正在加载执行记录...')).toBeNull()
    expect(screen.getAllByText('executor').length).toBeGreaterThan(0)

    await act(async () => {
      slow.resolve({ items: [makeRun2('run-1')], hasMore: false, nextCursor: '' })
    })
    // Stale page must not add a second run card (the viz row is not a card).
    expect(container.querySelectorAll('[data-testid^="run-card-"]')).toHaveLength(1)
  })

  it('clears run-log loading when the live tail supersedes the initial fetch', async () => {
    const liveRun: Run = {
      id: 'run-live', thread_id: 'th-a', agent_id: 'executor', trigger_msg_id: 0,
      is_repair: false, status: 'running', action: '', error_msg: '',
      started_at: 200, ended_at: 0, duration_ms: 0, token_usage: '', log_path: '',
    }
    mockApi.runs.mockResolvedValue({ items: [liveRun], hasMore: false, nextCursor: '' })
    const slowLog = deferred<{ log: string }>()
    let logCalls = 0
    mockApi.runLog.mockImplementation(() => {
      logCalls++
      return logCalls === 1 ? slowLog.promise : Promise.resolve({ log: 'LOG-LIVE' })
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0)
    })
    fireEvent.click(screen.getByRole('button', { name: '实时日志' }))
    await act(async () => {
      await vi.advanceTimersByTimeAsync(0)
    })
    expect(screen.getByText('加载日志中...')).toBeTruthy()

    // The 2.5s live-tail tick supersedes the pending initial log fetch.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(2500)
    })
    expect(screen.queryByText('加载日志中...')).toBeNull()
    expect(screen.getByText('LOG-LIVE')).toBeTruthy()

    await act(async () => {
      slowLog.resolve({ log: 'LOG-SLOW' })
    })
    expect(screen.queryByText('LOG-SLOW')).toBeNull()
    expect(screen.getByText('LOG-LIVE')).toBeTruthy()
  })
})

describe('WorkbenchView workflow runs', () => {
  function makeWfRun(overrides: Partial<WorkflowRun>): WorkflowRun {
    return {
      id: 'wfr-1',
      thread_id: 'th-a',
      channel_id: 'ch-1',
      task_name: 'tests',
      config_hash: 'h1',
      workspace_version: 'tree:v1',
      node_id: 'local',
      status: 'success',
      exit_code: 0,
      duration_ms: 0,
      output_tail: '',
      trigger: 'handoff',
      agent_run_id: 'run-1',
      created_at: 1700000000,
      started_at: 1700000001,
      finished_at: 1700000002,
      ...overrides,
    }
  }

  it('renders verification status, duration, exit code and output tail', async () => {
    mockApi.threadWorkflowRuns.mockResolvedValue([
      makeWfRun({
        id: 'wfr-fail',
        task_name: 'tests',
        status: 'failed',
        exit_code: 1,
        duration_ms: 5230,
        output_tail: 'FAIL: package broken',
        finished_at: 1700000006,
      }),
      makeWfRun({
        id: 'wfr-ok',
        task_name: 'lint',
        status: 'running',
        duration_ms: 0,
        started_at: 1700000001,
        finished_at: 0,
      }),
    ])

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))

    fireEvent.click(await screen.findByRole('tab', { name: /自动化验证/ }))
    expect(await screen.findByTestId('runs-section-panel-verify')).toBeTruthy()
    expect(screen.getByText('tests')).toBeTruthy()
    expect(screen.getByText('lint')).toBeTruthy()
    expect(screen.getByText('失败')).toBeTruthy()
    expect(screen.getByText('运行中')).toBeTruthy()
    expect(screen.getByText(/exit 1/)).toBeTruthy()
    expect(screen.getByText(/FAIL: package broken/)).toBeTruthy()
    // Duration renders for the finished run.
    expect(screen.getByText('5.2s')).toBeTruthy()
  })

  it('shows empty state on verification tab when a thread has no runs', async () => {
    mockApi.threadWorkflowRuns.mockResolvedValue([])
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    // Default section is logs; verification cards are not rendered there.
    expect(await screen.findByText('该 Thread 暂无执行记录')).toBeTruthy()
    expect(screen.queryByTestId('runs-section-panel-verify')).toBeNull()

    fireEvent.click(screen.getByRole('tab', { name: /自动化验证/ }))
    expect(await screen.findByText('该 Thread 暂无自动化验证记录')).toBeTruthy()
  })
})

describe('WorkbenchView execution visualization', () => {
  function makeDagTask(id: string, runId: string, status: string) {
    return {
      graph_id: 'g1', id, thread_id: 'th-a', goal: `goal-${id}`, agent_id: 'executor',
      agent_name: '', access: 'read', deps: '', dep_ids: [] as string[], status,
      result: '', run_id: runId, error: '', node_hint: '', assigned_node: 'node-1',
      assign_reason: '', node_snapshot: '', assigned_at: 0, lease_owner: '',
      lease_expires_at: 0, migrate_attempts: 0, base_sha: '', task_branch: '',
      workspace_path: '', result_sha: '', change_summary: '', integration_status: '',
      created_at: 0, started_at: 0, finished_at: 0, duration_s: 3,
    }
  }
  function makeGraph() {
    return [{
      id: 'g1', thread_id: 'th-a', coordinator_agent_id: 'planner', status: 'active',
      summary: '', created_at: 0, updated_at: 0, aggregated_at: 0,
      tasks: [makeDagTask('t1', 'run-dag', 'running'), makeDagTask('t2', '', 'ready')],
    }]
  }

  it('shows the collapsible visualization panel on the runs tab', async () => {
    mockApi.runs.mockResolvedValue({ items: [makeRun2('run-viz')], hasMore: false, nextCursor: '' })
    mockApi.threadTaskGraphs.mockResolvedValue(makeGraph())

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    fireEvent.click(await screen.findByRole('tab', { name: /执行可视化/ }))
    const panel = await screen.findByTestId('execution-viz')
    expect(panel.textContent).toContain('执行可视化')
    // Waterfall is the default view and contains the run row.
    expect(screen.getByTestId('waterfall-view')).toBeTruthy()
    expect(screen.getByTestId('wf-row-run-viz')).toBeTruthy()

    // Collapse hides the body but keeps the header.
    fireEvent.click(screen.getByRole('button', { name: '折叠执行可视化' }))
    expect(screen.queryByTestId('waterfall-view')).toBeNull()
    expect(screen.getByTestId('execution-viz')).toBeTruthy()
  })

  it('switches to the assignment tree and renders DAG nodes without stale data', async () => {
    mockApi.runs.mockResolvedValue({ items: [makeRun2('run-viz')], hasMore: false, nextCursor: '' })
    mockApi.threadTaskGraphs.mockImplementation((id: string) =>
      Promise.resolve(id === 'th-a' ? makeGraph() : []),
    )

    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    fireEvent.click(await screen.findByRole('tab', { name: /执行可视化/ }))
    await screen.findByTestId('wf-row-run-viz')
    // Switch to tree view.
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    expect(screen.getByTestId('tree-view')).toBeTruthy()
    expect(screen.getByTestId('tree-node-t1')).toBeTruthy()
    expect(screen.getByTestId('tree-node-t2')).toBeTruthy()

    // Switching threads clears graphs — th-b has none.
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'runs' }))
    await screen.findByText(/暂无任务图/)
    expect(screen.queryByTestId('graph-svg-g1')).toBeNull()
  })
})

describe('WorkbenchView runs section partitioning', () => {
  function makeTask(id: string) {
    return {
      graph_id: 'g-part', id, thread_id: 'th-a', goal: `goal-${id}`, agent_id: 'executor',
      agent_name: '', access: 'read', deps: '', dep_ids: [] as string[], status: 'running',
      result: '', run_id: '', error: '', node_hint: '', assigned_node: 'node-1',
      assign_reason: '', node_snapshot: '', assigned_at: 0, lease_owner: '',
      lease_expires_at: 0, migrate_attempts: 0, base_sha: '', task_branch: '',
      workspace_path: '', result_sha: '', change_summary: '', integration_status: '',
      created_at: 0, started_at: 0, finished_at: 0, duration_s: 1,
    }
  }

  beforeEach(() => {
    mockApi.runs.mockResolvedValue({ items: [makeRun2('run-p1')], hasMore: false, nextCursor: '' })
    mockApi.threadTaskGraphs.mockResolvedValue([{
      id: 'g-part', thread_id: 'th-a', coordinator_agent_id: 'planner', status: 'active',
      summary: '', created_at: 0, updated_at: 0, aggregated_at: 0,
      tasks: [makeTask('t1'), makeTask('t2')],
    }])
    mockApi.threadWorkflowRuns.mockResolvedValue([{
      id: 'wfr-p1', thread_id: 'th-a', channel_id: 'ch-1', task_name: 'unit-tests',
      config_hash: 'h1', workspace_version: 'v1', node_id: 'local', status: 'failed',
      exit_code: 1, duration_ms: 1500, output_tail: 'boom', trigger: 'handoff',
      agent_run_id: 'run-p1', created_at: 1700000000, started_at: 1700000001, finished_at: 1700000002,
    }])
    mockApi.runLog.mockResolvedValue({ log: 'DEEP-LINK-LOG' })
  })

  it('defaults to logs and switches cleanly between all four sections with counts', async () => {
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))

    expect(await screen.findByTestId('runs-section-panel-logs')).toBeTruthy()
    expect(await screen.findByTestId('run-card-run-p1')).toBeTruthy()
    expect(screen.queryByTestId('execution-viz')).toBeNull()
    expect(screen.queryByTestId('task-board')).toBeNull()

    expect(screen.getByTestId('runs-section-tab-logs').textContent).toContain('1')
    expect(screen.getByTestId('runs-section-tab-board').textContent).toContain('2')
    expect(screen.getByTestId('runs-section-tab-verify').textContent).toContain('1')

    fireEvent.click(screen.getByTestId('runs-section-tab-viz'))
    expect(screen.getByTestId('runs-section-panel-viz')).toBeTruthy()
    expect(screen.getByTestId('execution-viz')).toBeTruthy()
    expect(screen.queryByTestId('run-card-run-p1')).toBeNull()
    expect(screen.queryByTestId('task-board')).toBeNull()

    fireEvent.click(screen.getByTestId('runs-section-tab-board'))
    expect(screen.getByTestId('runs-section-panel-board')).toBeTruthy()
    expect(screen.getByTestId('task-board')).toBeTruthy()
    expect(screen.queryByTestId('execution-viz')).toBeNull()
    expect(screen.queryByTestId('run-card-run-p1')).toBeNull()

    fireEvent.click(screen.getByTestId('runs-section-tab-verify'))
    expect(screen.getByTestId('runs-section-panel-verify')).toBeTruthy()
    expect(screen.getByText('unit-tests')).toBeTruthy()
    expect(screen.queryByTestId('task-board')).toBeNull()

    fireEvent.click(screen.getByTestId('runs-section-tab-logs'))
    expect(screen.getByTestId('runs-section-panel-logs')).toBeTruthy()
    expect(screen.getByTestId('run-card-run-p1')).toBeTruthy()
  })

  it('switches back to logs when focusRunId triggers from another section', async () => {
    const handled = vi.fn()
    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    await screen.findByTestId('run-card-run-p1')

    fireEvent.click(screen.getByTestId('runs-section-tab-verify'))
    expect(screen.getByTestId('runs-section-panel-verify')).toBeTruthy()

    rerender(renderView({
      threads,
      selectedThreadId: 'th-a',
      activeSubTab: 'runs',
      focusRunId: 'run-p1',
      onFocusRunHandled: handled,
    }))

    expect(await screen.findByTestId('runs-section-panel-logs')).toBeTruthy()
    expect(await screen.findByText('DEEP-LINK-LOG')).toBeTruthy()
    expect(handled).toHaveBeenCalledTimes(1)
  })
})

describe('composer drafts (P2-2)', () => {
  beforeEach(() => {
    sessionStorage.clear()
    mockApi.threadMessages.mockResolvedValue(emptyPage<ThreadMessage>())
    mockApi.sendThreadMessage.mockResolvedValue({ ok: true })
  })

  it('restores the saved draft for the selected thread on mount', async () => {
    sessionStorage.setItem('cordloom:draft:th-a', 'unsent draft A')
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const input = await screen.findByPlaceholderText(/发送消息追问/)
    expect((input as HTMLInputElement).value).toBe('unsent draft A')
  })

  it('isolates drafts per thread across switches', async () => {
    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const input = await screen.findByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'draft for A' } })
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe('draft for A')

    // Switch to th-b: its (empty) draft loads, A's text stays stored.
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    await act(async () => {})
    const inputB = screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement
    expect(inputB.value).toBe('')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe('draft for A')

    fireEvent.change(inputB, { target: { value: 'draft for B' } })
    expect(sessionStorage.getItem('cordloom:draft:th-b')).toBe('draft for B')

    // Back to th-a restores ITS draft, not B's.
    rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    await act(async () => {})
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe('draft for A')
    expect(sessionStorage.getItem('cordloom:draft:th-b')).toBe('draft for B')
  })

  it('clears the draft after a successful send', async () => {
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const input = await screen.findByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'send me' } })
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe('send me')

    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'send me')
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe('')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBeNull()
  })

  it('keeps the draft when the send fails', async () => {
    mockApi.sendThreadMessage.mockRejectedValue(new Error('network down'))
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const input = await screen.findByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'keep me' } })

    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe('keep me')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe('keep me')
  })

  it('strips only the sent prefix when the user keeps typing mid-flight', async () => {
    const pending = deferred<{ ok: boolean }>()
    mockApi.sendThreadMessage.mockReturnValue(pending.promise)
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const input = await screen.findByPlaceholderText(/发送消息追问/) as HTMLInputElement
    fireEvent.change(input, { target: { value: 'hello' } })

    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'hello')

    // User keeps typing while the request is in flight.
    fireEvent.change(input, { target: { value: 'hello world' } })
    await act(async () => {
      pending.resolve({ ok: true })
    })

    // The sent prefix is gone; the in-flight edit survives as the draft.
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe(' world')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe(' world')
  })

  it('does not wipe another thread\'s composer when a delayed send resolves after a switch', async () => {
    const pending = deferred<{ ok: boolean }>()
    mockApi.sendThreadMessage.mockReturnValue(pending.promise)
    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const inputA = await screen.findByPlaceholderText(/发送消息追问/) as HTMLInputElement
    fireEvent.change(inputA, { target: { value: 'send me' } })

    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'send me')

    // Switch to th-b while th-a's send is still in flight, then draft there.
    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    await act(async () => {})
    const inputB = screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement
    expect(inputB.value).toBe('')
    fireEvent.change(inputB, { target: { value: 'draft for B' } })
    expect(sessionStorage.getItem('cordloom:draft:th-b')).toBe('draft for B')

    // th-a's send resolves late: its own draft key clears, th-b's composer
    // and draft are untouched.
    await act(async () => {
      pending.resolve({ ok: true })
    })
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe('draft for B')
    expect(sessionStorage.getItem('cordloom:draft:th-b')).toBe('draft for B')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBeNull()
  })
})

describe('WorkbenchView mobile single-page layout', () => {
  type MediaListener = () => void
  function installMatchMedia(initialMobile: boolean) {
    let matches = initialMobile
    const listeners = new Set<MediaListener>()
    const mq = {
      get matches() { return matches },
      media: '(max-width: 767px)',
      onchange: null,
      addEventListener: (_: string, cb: MediaListener) => listeners.add(cb),
      removeEventListener: (_: string, cb: MediaListener) => listeners.delete(cb),
      addListener: (cb: MediaListener) => listeners.add(cb),
      removeListener: (cb: MediaListener) => listeners.delete(cb),
      dispatchEvent: () => true,
    }
    vi.stubGlobal('matchMedia', vi.fn(() => mq))
    return {
      setMobile(next: boolean) {
        matches = next
        listeners.forEach((cb) => cb())
      },
    }
  }

  function installDocScroller(initialHeight = 1200, initialTop = 0) {
    let scrollHeight = initialHeight
    let scrollTop = initialTop
    const scroller = {
      get scrollHeight() { return scrollHeight },
      set scrollHeight(v: number) { scrollHeight = v },
      get scrollTop() { return scrollTop },
      set scrollTop(v: number) { scrollTop = v },
    }
    const origScrollingElement = Object.getOwnPropertyDescriptor(document, 'scrollingElement')
    Object.defineProperty(document, 'scrollingElement', { configurable: true, get: () => scroller })
    return {
      scroller,
      restore() {
        if (origScrollingElement) Object.defineProperty(document, 'scrollingElement', origScrollingElement)
        else Reflect.deleteProperty(document, 'scrollingElement')
      },
    }
  }

  function ControlledWorkbench({
    initialThreads = threads,
    initialSelected = '',
    initialSubTab = 'messages' as WorkbenchSubTab,
    initialFilter = 'all' as 'all' | 'running' | 'pending',
    initialApprovals = pendingApprovals,
    initialOverview = overview,
    initialFocusRunId = '',
  }: {
    initialThreads?: Thread[]
    initialSelected?: string
    initialSubTab?: WorkbenchSubTab
    initialFilter?: 'all' | 'running' | 'pending'
    initialApprovals?: Approval[]
    initialOverview?: OverviewResponse
    initialFocusRunId?: string
  }) {
    const [list, setList] = useState(initialThreads)
    const [selected, setSelected] = useState(initialSelected)
    const [subTab, setSubTab] = useState<WorkbenchSubTab>(initialSubTab)
    const [filter, setFilter] = useState(initialFilter)
    const [focusRunId, setFocusRunId] = useState(initialFocusRunId)
    return (
      <WorkbenchView
        threads={list}
        channels={channels}
        agents={agents}
        overview={initialOverview}
        pendingApprovals={initialApprovals}
        selectedThreadId={selected}
        activeSubTab={subTab}
        threadFilter={filter}
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={setFilter}
        onSelectThread={(id, nextSub) => {
          setFocusRunId('')
          setSelected(id)
          if (nextSub) setSubTab(nextSub)
        }}
        onChangeSubTab={setSubTab}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={(id) => setList((prev) => prev.filter((t) => t.id !== id))}
        focusRunId={focusRunId}
        onFocusRunHandled={() => setFocusRunId('')}
        toast={noop}
      />
    )
  }

  let docMock: ReturnType<typeof installDocScroller> | null = null

  beforeEach(() => {
    sessionStorage.clear()
    mockApi.threadMessages.mockResolvedValue(emptyPage<ThreadMessage>())
    mockApi.sendThreadMessage.mockResolvedValue({ ok: true })
    mockApi.deleteThread.mockResolvedValue({ ok: true, cleanup_deferred: false })
  })

  afterEach(() => {
    docMock?.restore()
    docMock = null
    vi.unstubAllGlobals()
  })

  it('starts on the list pane on mobile when no thread is explicitly selected and removes fixed scroll caps', async () => {
    installMatchMedia(true)
    const { container } = render(renderView({ threads, selectedThreadId: '', activeSubTab: 'messages' }))

    const listPane = screen.getByTestId('workbench-list-pane')
    const detailPane = screen.getByTestId('workbench-detail-pane')
    expect(listPane.className).not.toContain('hidden')
    expect(detailPane.className).toContain('hidden')
    expect(listPane.className).not.toContain('max-h-[38vh]')
    expect(container.innerHTML).not.toContain('max-h-[38vh]')
    // Does not auto-load messages for the unselected first thread on mobile.
    expect(mockApi.threadMessages).not.toHaveBeenCalled()
  })

  it('preserves filter, search, list scroll position, and draft across detail/back navigation', async () => {
    installMatchMedia(true)
    docMock = installDocScroller(1600, 360)

    const { rerender } = render(<ControlledWorkbench initialThreads={threads} initialSelected="" />)
    const searchInput = screen.getByPlaceholderText(/筛选任务/)
    fireEvent.change(searchInput, { target: { value: '任务A' } })
    expect(screen.getByText('任务A')).toBeTruthy()
    expect(screen.queryByText('任务B')).toBeNull()

    // Click task -> enters detail, resets scroll to top.
    fireEvent.click(screen.getByText('任务A'))
    await act(async () => {})
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-list-pane').className).toContain('hidden')
    expect(docMock.scroller.scrollTop).toBe(0)

    // Draft is saved under th-a.
    const composer = await screen.findByPlaceholderText(/发送消息追问/)
    fireEvent.change(composer, { target: { value: 'mobile draft A' } })
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBe('mobile draft A')

    // Go back -> restores list pane, scrollTop, and search filter.
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('hidden')
    expect(docMock.scroller.scrollTop).toBe(360)
    expect((screen.getByPlaceholderText(/筛选任务/) as HTMLInputElement).value).toBe('任务A')

    // Re-enter task -> draft survives.
    fireEvent.click(within(screen.getByTestId('workbench-list-pane')).getByText('任务A'))
    await act(async () => {})
    expect((screen.getByPlaceholderText(/发送消息追问/) as HTMLInputElement).value).toBe('mobile draft A')

    // Also verify rerender does not break desktop toggle.
    rerender(<ControlledWorkbench initialThreads={threads} initialSelected="th-a" />)
  })

  it('opens detail directly for explicit thread or focused run jump, and stays on list for stale id', async () => {
    installMatchMedia(true)
    const run = makeRun2('run-deep')
    mockApi.runs.mockResolvedValue({ items: [run], hasMore: false, nextCursor: '' })
    mockApi.runLog.mockResolvedValue({ log: 'MOBILE-LOG-DEEP' })

    const { unmount } = render(
      <ControlledWorkbench
        initialThreads={threads}
        initialSelected="th-a"
        initialSubTab="runs"
        initialFocusRunId="run-deep"
      />,
    )
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')
    expect(await screen.findByText('MOBILE-LOG-DEEP')).toBeTruthy()

    // Manual back returns to list and does not reopen detail when unrelated updates happen.
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')

    unmount()

    // Stale/missing selectedThreadId falls back to list rather than opening the first thread.
    render(renderView({ threads, selectedThreadId: 'th-missing', activeSubTab: 'messages' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('hidden')
  })

  it('opens detail when an explicit initial thread arrives after empty load', async () => {
    installMatchMedia(true)
    const { rerender } = render(renderView({ threads: [], selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByText(/暂无 Thread/)).toBeTruthy()

    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    await act(async () => {})
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')
    expect(screen.getByRole('heading', { name: '任务B' })).toBeTruthy()
  })

  it('returns to the list and clears draft when deleting current thread or when removed externally', async () => {
    installMatchMedia(true)
    sessionStorage.setItem('cordloom:draft:th-a', 'to delete')
    const { rerender } = render(<ControlledWorkbench initialThreads={threads} initialSelected="th-a" />)
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')

    fireEvent.click(screen.getByRole('button', { name: '删除' }))
    const confirmBtn = await screen.findByRole('button', { name: '确认删除' })
    await act(async () => {
      fireEvent.click(confirmBtn)
    })
    expect(mockApi.deleteThread).toHaveBeenCalledWith('th-a')
    expect(sessionStorage.getItem('cordloom:draft:th-a')).toBeNull()
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('hidden')

    // External disappearance of selected thread also falls back to list.
    rerender(renderView({ threads: [makeThread('th-b', '任务B')], selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')
    rerender(renderView({ threads: [], selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByText(/暂无 Thread/)).toBeTruthy()
  })

  it('collapses secondary metadata on mobile while keeping important warnings and actions reachable', async () => {
    installMatchMedia(true)
    const warnThread: Thread = { ...makeThread('th-w', '异常任务'), node_id: '', status: 'outcome_unknown' }
    const approval: Approval = {
      id: 'ap-w',
      run_id: 'r-w',
      thread_id: 'th-w',
      action_desc: 'git push --force origin feature/very-long-branch-name',
      risk_level: 'high',
      status: 'pending',
      discord_msg_id: '',
      created_at: 1700000001,
      decided_at: 0,
    }
    render(
      <WorkbenchView
        threads={[warnThread]}
        channels={channels}
        agents={agents}
        overview={overview}
        pendingApprovals={[approval]}
        selectedThreadId="th-w"
        activeSubTab="messages"
        threadFilter="all"
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={noop}
        onSelectThread={noop}
        onChangeSubTab={noop}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={noop}
        toast={noop}
      />,
    )

    const metaPanel = screen.getByTestId('thread-meta-panel')
    const toggleBtn = screen.getByRole('button', { name: '详情' })
    expect(toggleBtn.getAttribute('aria-expanded')).toBe('false')
    expect(metaPanel.className).toContain('hidden')

    // Important warning banners remain visible even while metadata is collapsed.
    expect(screen.getByText(/git push --force/)).toBeTruthy()
    expect(screen.getByRole('button', { name: '批准执行' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '绑定并继续' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '确认重试' })).toBeTruthy()
    expect(screen.getByRole('button', { name: '停止' })).toBeTruthy()

    fireEvent.click(toggleBtn)
    expect(toggleBtn.getAttribute('aria-expanded')).toBe('true')
    expect(metaPanel.className).not.toContain('hidden')
  })

  it('restores document scroll when loading earlier messages on mobile and scrolls to bottom after send', async () => {
    installMatchMedia(true)
    docMock = installDocScroller(1000, 120)
    const earlier = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (!opts?.beforeId) {
        return Promise.resolve({
          items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9')],
          hasMore: true,
          nextCursor: '8',
        })
      }
      return earlier.promise
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    await screen.findByText('M9')
    // Initial load jumps directly to the bottom of the conversation.
    expect(docMock.scroller.scrollTop).toBe(1000)

    // User scrolls up before loading earlier messages.
    docMock.scroller.scrollTop = 120
    fireEvent.scroll(window)
    fireEvent.click(screen.getByRole('button', { name: /加载更早的消息/ }))
    // Simulate document growing taller as older messages are prepended.
    docMock.scroller.scrollHeight = 1450
    await act(async () => {
      earlier.resolve({
        items: [makeMessage(6, 'th-a', 'M6'), makeMessage(7, 'th-a', 'M7')],
        hasMore: false,
        nextCursor: '',
      })
    })
    expect(screen.getByText('M6')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(1450 - 1000 + 120)

    // Sending a message scrolls the document to the newest message.
    const input = screen.getByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'hello mobile' } })
    docMock.scroller.scrollHeight = 1800
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'hello mobile')
    expect(docMock.scroller.scrollTop).toBe(1800)
  })

  it('tracks visualViewport keyboard inset on the mobile composer and drops redundant safe-area gap', async () => {
    installMatchMedia(true)
    const vvListeners = new Set<() => void>()
    const vv = {
      height: 800,
      offsetTop: 0,
      addEventListener: (_: string, cb: () => void) => vvListeners.add(cb),
      removeEventListener: (_: string, cb: () => void) => vvListeners.delete(cb),
    }
    const origInnerHeight = window.innerHeight
    Object.defineProperty(window, 'innerHeight', { configurable: true, value: 800 })
    vi.stubGlobal('visualViewport', vv)

    try {
      render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      const form = await screen.findByTestId('workbench-composer')
      expect(form.style.bottom).toBe('')
      expect(form.className).toContain('safe-area-inset-bottom')

      // Simulate soft keyboard opening (300px tall).
      vv.height = 500
      await act(async () => {
        vvListeners.forEach((cb) => cb())
      })
      expect(form.style.bottom).toBe('300px')
      expect(form.className).toContain('pb-2.5')
      expect(form.className).not.toContain('pb-[calc(0.625rem+env(safe-area-inset-bottom,0px))]')
    } finally {
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: origInnerHeight })
    }
  })

  it('keeps desktop dual-column classes and auto-selects first thread when matchMedia reports desktop', async () => {
    installMatchMedia(false)
    render(renderView({ threads, selectedThreadId: '', activeSubTab: 'messages' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-list-pane').className).toContain('md:w-76')
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('md:flex')
    expect(screen.getByRole('heading', { name: '任务A' })).toBeTruthy()
  })

  it('renders mobile diff refresh button and wraps diff output safely against horizontal overflow', async () => {
    installMatchMedia(true)
    const diffRes: ThreadDiffResponse = {
      thread: threads[0],
      diff: {
        stat: '',
        commits: 'a'.repeat(120),
        patch: 'diff --git a/foo.ts b/foo.ts\n@@ -1 +1 @@\n-old\n+' + 'x'.repeat(120),
        line_count: 4,
        truncated: false,
        dirty: false,
        dirty_status: '',
      },
      compare_url: 'https://example.com/compare',
    }
    mockApi.threadDiff.mockResolvedValue(diffRes)
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'diff' }))
    expect(await screen.findByRole('link', { name: 'Compare' })).toBeTruthy()
    const refreshBtns = screen.getAllByRole('button', { name: /刷新 Diff/ })
    expect(refreshBtns.length).toBeGreaterThanOrEqual(1)
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('min-w-0')
    expect(screen.getByText('a'.repeat(120)).className).toContain('overflow-x-auto')
  })

  it('uses unified sticky list header, detail action bar, and sub-tabs offset sync on mobile', async () => {
    installMatchMedia(true)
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
      const { unmount } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      const listHeader = screen.getByTestId('workbench-list-header')
      expect(listHeader.className).toContain('app-sticky-bar')
      expect(listHeader.className).toContain('md:static')

      const detailPane = screen.getByTestId('workbench-detail-pane')
      const actionBar = screen.getByTestId('workbench-detail-action-bar')
      expect(actionBar.className).toContain('app-sticky-bar')
      expect(actionBar.className).toContain('md:hidden')

      const rectSpy = vi.spyOn(actionBar, 'getBoundingClientRect').mockReturnValue({
        height: 48.3,
        width: 360,
        top: 89,
        left: 0,
        right: 360,
        bottom: 137.3,
        x: 0,
        y: 89,
        toJSON: () => ({}),
      })
      observerCallbacks.forEach((cb) => cb([], {} as ResizeObserver))
      expect(detailPane.style.getPropertyValue('--wb-action-bar-h')).toBe('49px')

      const subtabsBar = screen.getByTestId('workbench-subtabs-bar')
      expect(subtabsBar.style.top).toBe('calc(var(--app-sticky-top, 0px) + var(--wb-action-bar-h, 0px))')
      expect(subtabsBar.className).toContain('sticky')
      expect(subtabsBar.className).toContain('md:static')

      const composer = screen.getByTestId('workbench-composer')
      expect(composer.className).toContain('wb-composer')
      expect(composer.className).toContain('z-[var(--app-z-in-page-sticky)]')

      rectSpy.mockRestore()
      unmount()
      expect(detailPane.style.getPropertyValue('--wb-action-bar-h')).toBe('')
    } finally {
      globalThis.ResizeObserver = origResizeObserver
    }
  })
})

describe('WorkbenchView conversation initial scroll positioning', () => {
  function installMatchMedia(initialMobile: boolean) {
    const mq = {
      matches: initialMobile,
      media: '(max-width: 767px)',
      onchange: null,
      addEventListener: () => {},
      removeEventListener: () => {},
      addListener: () => {},
      removeListener: () => {},
      dispatchEvent: () => true,
    }
    vi.stubGlobal('matchMedia', vi.fn(() => mq))
  }

  function installDocScroller(initialHeight = 1200, initialTop = 0, clientHeight = 600) {
    let scrollHeight = initialHeight
    let scrollTop = initialTop
    let ch = clientHeight
    const scroller = {
      get scrollHeight() { return scrollHeight },
      set scrollHeight(v: number) { scrollHeight = v },
      get scrollTop() { return scrollTop },
      set scrollTop(v: number) { scrollTop = v },
      get clientHeight() { return ch },
      set clientHeight(v: number) { ch = v },
    }
    const origScrollingElement = Object.getOwnPropertyDescriptor(document, 'scrollingElement')
    Object.defineProperty(document, 'scrollingElement', { configurable: true, get: () => scroller })
    return {
      scroller,
      restore() {
        if (origScrollingElement) Object.defineProperty(document, 'scrollingElement', origScrollingElement)
        else Reflect.deleteProperty(document, 'scrollingElement')
      },
    }
  }

  function mockElScroll(el: HTMLElement, initialHeight: number, clientHeight = 500, initialTop = 0) {
    let scrollHeight = initialHeight
    let ch = clientHeight
    let scrollTop = initialTop
    Object.defineProperty(el, 'scrollHeight', { configurable: true, get: () => scrollHeight, set: (v: number) => { scrollHeight = v } })
    Object.defineProperty(el, 'clientHeight', { configurable: true, get: () => ch, set: (v: number) => { ch = v } })
    Object.defineProperty(el, 'scrollTop', { configurable: true, get: () => scrollTop, set: (v: number) => { scrollTop = v } })
    return {
      get scrollHeight() { return scrollHeight },
      set scrollHeight(v: number) { scrollHeight = v },
      get scrollTop() { return scrollTop },
      set scrollTop(v: number) { scrollTop = v },
      get clientHeight() { return ch },
      set clientHeight(v: number) { ch = v },
    }
  }

  function ControlledScrollWorkbench({
    initialThreads = threads,
    initialSelected = '',
    initialSubTab = 'messages' as WorkbenchSubTab,
    initialOverview = overview,
  }: {
    initialThreads?: Thread[]
    initialSelected?: string
    initialSubTab?: WorkbenchSubTab
    initialOverview?: OverviewResponse
  }) {
    const [selected, setSelected] = useState(initialSelected)
    const [subTab, setSubTab] = useState<WorkbenchSubTab>(initialSubTab)
    return (
      <WorkbenchView
        threads={initialThreads}
        channels={channels}
        agents={agents}
        overview={initialOverview}
        pendingApprovals={pendingApprovals}
        selectedThreadId={selected}
        activeSubTab={subTab}
        threadFilter="all"
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={noop}
        onSelectThread={(id, nextSub) => {
          setSelected(id)
          if (nextSub) setSubTab(nextSub)
        }}
        onChangeSubTab={setSubTab}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={noop}
        toast={noop}
      />
    )
  }

  let docMock: ReturnType<typeof installDocScroller> | null = null
  let origScrollIntoView: typeof Element.prototype.scrollIntoView

  beforeEach(() => {
    vi.clearAllMocks()
    sessionStorage.clear()
    origScrollIntoView = Element.prototype.scrollIntoView
    Element.prototype.scrollIntoView = vi.fn()
    mockApi.runs.mockResolvedValue(emptyPage<Run>())
    mockApi.threadBatches.mockResolvedValue([])
    mockApi.threadTaskGraphs.mockResolvedValue([])
    mockApi.threadWorkflowRuns.mockResolvedValue([])
    mockApi.approvals.mockResolvedValue(emptyPage<Approval>())
    mockApi.nodes.mockResolvedValue([])
    mockApi.cleanups.mockResolvedValue([])
    mockApi.sendThreadMessage.mockResolvedValue({ ok: true })
  })

  afterEach(() => {
    vi.useRealTimers()
    docMock?.restore()
    docMock = null
    Element.prototype.scrollIntoView = origScrollIntoView
    vi.unstubAllGlobals()
  })

  it('desktop: jumps directly to bottom on initial load without smooth scrollIntoView', async () => {
    installMatchMedia(false)
    const pending = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockReturnValue(pending.promise)

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const scrollEl = screen.getByTestId('workbench-msg-scroll')
    const metrics = mockElScroll(scrollEl, 1800, 500, 0)

    await act(async () => {
      pending.resolve({
        items: [makeMessage(1, 'th-a', 'FIRST'), makeMessage(2, 'th-a', 'LATEST')],
        hasMore: false,
        nextCursor: '',
      })
    })
    expect(screen.getByText('LATEST')).toBeTruthy()
    expect(metrics.scrollTop).toBe(1800)
    expect(Element.prototype.scrollIntoView).not.toHaveBeenCalled()
  })

  it('desktop: ignores late stale response and jumps to bottom when switching threads', async () => {
    installMatchMedia(false)
    const pendingA = deferred<Page<ThreadMessage>>()
    const pendingB = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((id: string) =>
      id === 'th-a' ? pendingA.promise : pendingB.promise,
    )

    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const scrollEl = screen.getByTestId('workbench-msg-scroll')
    const metrics = mockElScroll(scrollEl, 900, 500, 120)

    rerender(renderView({ threads, selectedThreadId: 'th-b', activeSubTab: 'messages' }))
    // Simulate th-a resolving late while th-b is still loading.
    await act(async () => {
      pendingA.resolve({ items: [makeMessage(1, 'th-a', 'STALE-A')], hasMore: false, nextCursor: '' })
    })
    expect(screen.queryByText('STALE-A')).toBeNull()
    expect(metrics.scrollTop).toBe(120)

    metrics.scrollHeight = 2200
    await act(async () => {
      pendingB.resolve({ items: [makeMessage(10, 'th-b', 'MSG-B-LATEST')], hasMore: false, nextCursor: '' })
    })
    expect(screen.getByText('MSG-B-LATEST')).toBeTruthy()
    expect(metrics.scrollTop).toBe(2200)
  })

  it('desktop: jumps directly to bottom when entering messages tab from another sub-tab', async () => {
    installMatchMedia(false)
    mockApi.threadMessages.mockResolvedValue({
      items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')],
      hasMore: false,
      nextCursor: '',
    })

    // Use prototype accessors so freshly mounted Radix Tabs.Content nodes
    // report a non-zero height immediately during useLayoutEffect.
    const origScrollHeight = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'scrollHeight')
    const origScrollTop = Object.getOwnPropertyDescriptor(HTMLElement.prototype, 'scrollTop')
    let trackedHeight = 1750
    let trackedTop = 0
    Object.defineProperty(HTMLElement.prototype, 'scrollHeight', { configurable: true, get: () => trackedHeight })
    Object.defineProperty(HTMLElement.prototype, 'scrollTop', {
      configurable: true,
      get: () => trackedTop,
      set: (v: number) => { trackedTop = v },
    })

    try {
      const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
      await act(async () => {})
      expect(screen.queryByTestId('workbench-msg-scroll')).toBeNull()

      // First entry from runs -> messages jumps straight to bottom.
      rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      expect(screen.getByText('M2')).toBeTruthy()
      const firstEl = screen.getByTestId('workbench-msg-scroll')
      expect(firstEl.scrollTop).toBe(1750)
      expect(trackedTop).toBe(1750)

      // User scrolls up, visits diff, then returns to messages -> jumps back to bottom.
      const scrollEl = screen.getByTestId('workbench-msg-scroll')
      trackedTop = 50
      fireEvent.scroll(scrollEl)
      rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'diff' }))
      trackedHeight = 1900
      trackedTop = 0
      rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      expect(trackedTop).toBe(1900)
    } finally {
      if (origScrollHeight) Object.defineProperty(HTMLElement.prototype, 'scrollHeight', origScrollHeight)
      else Reflect.deleteProperty(HTMLElement.prototype, 'scrollHeight')
      if (origScrollTop) Object.defineProperty(HTMLElement.prototype, 'scrollTop', origScrollTop)
      else Reflect.deleteProperty(HTMLElement.prototype, 'scrollTop')
    }
  })

  it('desktop: silent refresh preserves reading position when scrolled up and follows when at bottom', async () => {
    vi.useFakeTimers()
    installMatchMedia(false)
    let call = 0
    mockApi.threadMessages.mockImplementation(() => {
      call += 1
      if (call === 1) {
        return Promise.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')], hasMore: false, nextCursor: '' })
      }
      if (call === 2) {
        return Promise.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3')], hasMore: false, nextCursor: '' })
      }
      return Promise.resolve({
        items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3'), makeMessage(4, 'th-a', 'M4')],
        hasMore: false,
        nextCursor: '',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    render(<ControlledScrollWorkbench initialThreads={threads} initialSelected="th-a" initialOverview={runningOverview} />)
    const scrollEl = screen.getByTestId('workbench-msg-scroll')
    const metrics = mockElScroll(scrollEl, 1200, 500, 0)

    await act(async () => {
      await Promise.resolve()
    })
    expect(screen.getByText('M2')).toBeTruthy()
    expect(metrics.scrollTop).toBe(1200)

    // User scrolls up to read earlier messages.
    metrics.scrollTop = 180
    fireEvent.scroll(scrollEl)

    // Silent refresh adds M3 -> must NOT yank user back to bottom.
    metrics.scrollHeight = 1450
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M3')).toBeTruthy()
    expect(metrics.scrollTop).toBe(180)

    // User scrolls back to bottom -> next silent refresh with M4 must follow bottom.
    metrics.scrollTop = 1450 - 500
    fireEvent.scroll(scrollEl)
    metrics.scrollHeight = 1700
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M4')).toBeTruthy()
    expect(metrics.scrollTop).toBe(1700)
  })

  it('desktop: preserves earlier-message scroll restore and scrolls on send', async () => {
    installMatchMedia(false)
    const earlier = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (!opts?.beforeId) {
        return Promise.resolve({ items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9')], hasMore: true, nextCursor: '8' })
      }
      return earlier.promise
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const scrollEl = screen.getByTestId('workbench-msg-scroll')
    const metrics = mockElScroll(scrollEl, 1000, 500, 0)

    await act(async () => {
      await Promise.resolve()
    })
    expect(metrics.scrollTop).toBe(1000)

    metrics.scrollTop = 80
    fireEvent.scroll(scrollEl)
    fireEvent.click(screen.getByRole('button', { name: /加载更早的消息/ }))
    metrics.scrollHeight = 1400
    await act(async () => {
      earlier.resolve({ items: [makeMessage(6, 'th-a', 'M6'), makeMessage(7, 'th-a', 'M7')], hasMore: false, nextCursor: '' })
    })
    expect(screen.getByText('M6')).toBeTruthy()
    expect(metrics.scrollTop).toBe(1400 - 1000 + 80)

    // Sending a message scrolls back to bottom.
    const input = screen.getByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'hello desktop' } })
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'hello desktop')
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledWith({ behavior: 'smooth', block: 'end' })
  })

  it('desktop: handles empty thread and follows when first message arrives', async () => {
    vi.useFakeTimers()
    installMatchMedia(false)
    let call = 0
    mockApi.threadMessages.mockImplementation(() => {
      call += 1
      if (call === 1) return Promise.resolve(emptyPage<ThreadMessage>())
      return Promise.resolve({ items: [makeMessage(1, 'th-a', 'FIRST-MSG')], hasMore: false, nextCursor: '' })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    render(<ControlledScrollWorkbench initialThreads={threads} initialSelected="th-a" initialOverview={runningOverview} />)
    const scrollEl = screen.getByTestId('workbench-msg-scroll')
    const metrics = mockElScroll(scrollEl, 0, 500, 0)

    await act(async () => {
      await Promise.resolve()
    })
    expect(screen.getByText('暂无对话消息')).toBeTruthy()
    expect(metrics.scrollTop).toBe(0)

    metrics.scrollHeight = 800
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('FIRST-MSG')).toBeTruthy()
    expect(metrics.scrollTop).toBe(800)
  })

  it('mobile: jumps to bottom on open and re-enter, restores list scroll on back, and resets empty thread to top', async () => {
    installMatchMedia(true)
    docMock = installDocScroller(1600, 360, 600)
    const pendingA = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((id: string) =>
      id === 'th-a' ? pendingA.promise : Promise.resolve(emptyPage<ThreadMessage>()),
    )

    render(<ControlledScrollWorkbench initialThreads={threads} initialSelected="" />)

    // Open th-a from list at scrollTop=360.
    fireEvent.click(screen.getByText('任务A'))
    expect(docMock.scroller.scrollTop).toBe(0)
    docMock.scroller.scrollHeight = 2000
    await act(async () => {
      pendingA.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')], hasMore: false, nextCursor: '' })
    })
    expect(screen.getByText('M2')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(2000)
    expect(Element.prototype.scrollIntoView).not.toHaveBeenCalled()

    // Back restores list scroll position (360).
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(docMock.scroller.scrollTop).toBe(360)

    // Re-enter already-loaded th-a -> immediately jumps back to bottom.
    docMock.scroller.scrollHeight = 2100
    fireEvent.click(within(screen.getByTestId('workbench-list-pane')).getByText('任务A'))
    expect(docMock.scroller.scrollTop).toBe(2100)

    // Back again, then open empty th-b -> resets cleanly to top (0).
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(docMock.scroller.scrollTop).toBe(360)
    fireEvent.click(within(screen.getByTestId('workbench-list-pane')).getByText('任务B'))
    await act(async () => {})
    expect(screen.getByText('暂无对话消息')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(0)
  })

  it('mobile: does not scroll list when initial message load resolves after navigating back', async () => {
    installMatchMedia(true)
    docMock = installDocScroller(1600, 420, 600)
    const pendingA = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockReturnValue(pendingA.promise)

    render(<ControlledScrollWorkbench initialThreads={threads} initialSelected="" />)
    fireEvent.click(screen.getByText('任务A'))
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(docMock.scroller.scrollTop).toBe(420)

    // Late response arrives while on list pane -> must NOT jump list to bottom.
    docMock.scroller.scrollHeight = 2400
    await act(async () => {
      pendingA.resolve({ items: [makeMessage(1, 'th-a', 'LATE-M1')], hasMore: false, nextCursor: '' })
    })
    expect(docMock.scroller.scrollTop).toBe(420)

    // Re-entering th-a now lands directly at bottom.
    fireEvent.click(within(screen.getByTestId('workbench-list-pane')).getByText('任务A'))
    expect(docMock.scroller.scrollTop).toBe(2400)
  })

  it('mobile: jumps to bottom when switching from runs sub-tab to messages sub-tab', async () => {
    installMatchMedia(true)
    docMock = installDocScroller(1800, 0, 600)
    mockApi.threadMessages.mockResolvedValue({
      items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')],
      hasMore: false,
      nextCursor: '',
    })

    const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    await act(async () => {})
    expect(docMock.scroller.scrollTop).toBe(0)

    rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    expect(docMock.scroller.scrollTop).toBe(1800)
  })

  it('mobile: silent refresh preserves reading position when scrolled up and follows when at bottom', async () => {
    vi.useFakeTimers()
    installMatchMedia(true)
    docMock = installDocScroller(1400, 0, 600)
    let call = 0
    mockApi.threadMessages.mockImplementation(() => {
      call += 1
      if (call === 1) return Promise.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')], hasMore: false, nextCursor: '' })
      if (call === 2) return Promise.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3')], hasMore: false, nextCursor: '' })
      return Promise.resolve({
        items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3'), makeMessage(4, 'th-a', 'M4')],
        hasMore: false,
        nextCursor: '',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    render(<ControlledScrollWorkbench initialThreads={threads} initialSelected="th-a" initialOverview={runningOverview} />)
    await act(async () => {
      await Promise.resolve()
    })
    expect(docMock.scroller.scrollTop).toBe(1400)

    // Scroll up -> silent refresh must not force scroll back.
    docMock.scroller.scrollTop = 150
    fireEvent.scroll(window)
    docMock.scroller.scrollHeight = 1650
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M3')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(150)

    // Scroll back to bottom -> next silent refresh follows.
    docMock.scroller.scrollTop = 1650 - 600
    fireEvent.scroll(window)
    docMock.scroller.scrollHeight = 1900
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M4')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(1900)
  })
})

describe('WorkbenchView short-landscape sticky actions & decoupled scroll mode', () => {
  type ViewportMode = 'mobile' | 'short-landscape' | 'tablet' | 'desktop'
  type MediaListener = () => void

  function installViewportMedia(initial: ViewportMode) {
    let mode: ViewportMode = initial
    const listenersByQuery = new Map<string, Set<MediaListener>>()
    const matchesQuery = (query: string) => {
      if (query.includes('max-width: 767px')) return mode === 'mobile'
      if (query.includes('min-width: 768px') && query.includes('max-width: 1023px') && query.includes('max-height: 500px')) {
        return mode === 'short-landscape'
      }
      return false
    }
    vi.stubGlobal(
      'matchMedia',
      vi.fn((query: string) => {
        let listeners = listenersByQuery.get(query)
        if (!listeners) {
          listeners = new Set()
          listenersByQuery.set(query, listeners)
        }
        return {
          get matches() { return matchesQuery(query) },
          media: query,
          onchange: null,
          addEventListener: (_: string, cb: MediaListener) => listeners!.add(cb),
          removeEventListener: (_: string, cb: MediaListener) => listeners!.delete(cb),
          addListener: (cb: MediaListener) => listeners!.add(cb),
          removeListener: (cb: MediaListener) => listeners!.delete(cb),
          dispatchEvent: () => true,
        }
      }),
    )
    return {
      setMode(next: ViewportMode) {
        mode = next
        listenersByQuery.forEach((set) => set.forEach((cb) => cb()))
      },
    }
  }

  function installDocScroller(initialHeight = 1400, initialTop = 0, clientHeight = 390) {
    let scrollHeight = initialHeight
    let scrollTop = initialTop
    let ch = clientHeight
    const scroller = {
      get scrollHeight() { return scrollHeight },
      set scrollHeight(v: number) { scrollHeight = v },
      get scrollTop() { return scrollTop },
      set scrollTop(v: number) { scrollTop = v },
      get clientHeight() { return ch },
      set clientHeight(v: number) { ch = v },
    }
    const origScrollingElement = Object.getOwnPropertyDescriptor(document, 'scrollingElement')
    Object.defineProperty(document, 'scrollingElement', { configurable: true, get: () => scroller })
    return {
      scroller,
      restore() {
        if (origScrollingElement) Object.defineProperty(document, 'scrollingElement', origScrollingElement)
        else Reflect.deleteProperty(document, 'scrollingElement')
      },
    }
  }

  function mockElScroll(el: HTMLElement, initialHeight: number, clientHeight = 500, initialTop = 0) {
    let scrollHeight = initialHeight
    let ch = clientHeight
    let scrollTop = initialTop
    Object.defineProperty(el, 'scrollHeight', { configurable: true, get: () => scrollHeight, set: (v: number) => { scrollHeight = v } })
    Object.defineProperty(el, 'clientHeight', { configurable: true, get: () => ch, set: (v: number) => { ch = v } })
    Object.defineProperty(el, 'scrollTop', { configurable: true, get: () => scrollTop, set: (v: number) => { scrollTop = v } })
    return {
      get scrollHeight() { return scrollHeight },
      set scrollHeight(v: number) { scrollHeight = v },
      get scrollTop() { return scrollTop },
      set scrollTop(v: number) { scrollTop = v },
      get clientHeight() { return ch },
      set clientHeight(v: number) { ch = v },
    }
  }

  let docMock: ReturnType<typeof installDocScroller> | null = null
  let origScrollIntoView: typeof Element.prototype.scrollIntoView

  beforeEach(() => {
    vi.clearAllMocks()
    sessionStorage.clear()
    origScrollIntoView = Element.prototype.scrollIntoView
    Element.prototype.scrollIntoView = vi.fn()
    mockApi.threadMessages.mockResolvedValue(emptyPage<ThreadMessage>())
    mockApi.sendThreadMessage.mockResolvedValue({ ok: true })
    mockApi.runs.mockResolvedValue(emptyPage<Run>())
    mockApi.threadBatches.mockResolvedValue([])
    mockApi.threadTaskGraphs.mockResolvedValue([])
    mockApi.threadWorkflowRuns.mockResolvedValue([])
    mockApi.approvals.mockResolvedValue(emptyPage<Approval>())
    mockApi.threadDiff.mockResolvedValue({
      thread: threads[0],
      diff: { stat: '', commits: '', patch: '', line_count: 0, truncated: false, dirty: false, dirty_status: '' },
      compare_url: 'https://example.com/compare',
    })
    mockApi.nodes.mockResolvedValue([])
    mockApi.cleanups.mockResolvedValue([])
  })

  afterEach(() => {
    vi.useRealTimers()
    Element.prototype.scrollIntoView = origScrollIntoView
    docMock?.restore()
    docMock = null
    vi.unstubAllGlobals()
  })

  it('keeps dual-pane layout while rendering sticky action bar without duplicate controls and syncing --wb-action-bar-h', async () => {
    const vp = installViewportMedia('short-landscape')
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
      render(renderView({ threads, selectedThreadId: '', activeSubTab: 'messages' }))
      await act(async () => {})

      // Dual-pane stays visible via md:flex and auto-selects first thread.
      expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
      expect(screen.getByTestId('workbench-detail-pane').className).toContain('md:flex')
      expect(screen.getByRole('heading', { name: '任务A' })).toBeTruthy()

      const detailPane = screen.getByTestId('workbench-detail-pane')
      const actionBar = screen.getByTestId('workbench-detail-action-bar')
      expect(actionBar.className).toContain('app-sticky-bar')
      expect(actionBar.className).toContain('wb-detail-action-bar')
      expect(actionBar.className).not.toContain('md:hidden')
      expect(within(actionBar).queryByRole('button', { name: '返回' })).toBeNull()
      expect(within(actionBar).queryByRole('button', { name: '详情' })).toBeNull()

      // Exactly one set of core action buttons exists (no duplicate desktop actions).
      expect(screen.getAllByRole('button', { name: '停止' })).toHaveLength(1)
      expect(screen.getAllByRole('button', { name: '重置' })).toHaveLength(1)
      expect(screen.getAllByRole('button', { name: '删除' })).toHaveLength(1)

      const rectSpy = vi.spyOn(actionBar, 'getBoundingClientRect').mockReturnValue({
        height: 36.2,
        width: 540,
        top: 73,
        left: 304,
        right: 844,
        bottom: 109.2,
        x: 304,
        y: 73,
        toJSON: () => ({}),
      })
      observerCallbacks.forEach((cb) => cb([], {} as ResizeObserver))
      expect(detailPane.style.getPropertyValue('--wb-action-bar-h')).toBe('37px')
      expect(screen.getByTestId('workbench-subtabs-bar').style.top).toBe(
        'calc(var(--app-sticky-top, 0px) + var(--wb-action-bar-h, 0px))',
      )

      // Transition to desktop removes sticky action bar and clears offset var.
      await act(async () => {
        vp.setMode('desktop')
      })
      expect(screen.queryByTestId('workbench-detail-action-bar')).toBeNull()
      expect(detailPane.style.getPropertyValue('--wb-action-bar-h')).toBe('')
      expect(screen.getAllByRole('button', { name: '停止' })).toHaveLength(1)

      rectSpy.mockRestore()
    } finally {
      globalThis.ResizeObserver = origResizeObserver
    }
  })

  it('uses document scroll in short landscape for initial jump, silent follow, scrolled-up retention, history restore, and send', async () => {
    vi.useFakeTimers()
    installViewportMedia('short-landscape')
    docMock = installDocScroller(1500, 0, 390)

    const earlier = deferred<Page<ThreadMessage>>()
    let call = 0
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (opts?.beforeId) return earlier.promise
      call += 1
      if (call === 1) {
        return Promise.resolve({
          items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9')],
          hasMore: true,
          nextCursor: '8',
        })
      }
      if (call === 2) {
        return Promise.resolve({
          items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9'), makeMessage(10, 'th-a', 'M10')],
          hasMore: true,
          nextCursor: '8',
        })
      }
      return Promise.resolve({
        items: [
          makeMessage(6, 'th-a', 'M6'),
          makeMessage(7, 'th-a', 'M7'),
          makeMessage(8, 'th-a', 'M8'),
          makeMessage(9, 'th-a', 'M9'),
          makeMessage(10, 'th-a', 'M10'),
          makeMessage(11, 'th-a', 'M11'),
        ],
        hasMore: false,
        nextCursor: '',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    render(
      <WorkbenchView
        threads={threads}
        channels={channels}
        agents={agents}
        overview={runningOverview}
        pendingApprovals={pendingApprovals}
        selectedThreadId="th-a"
        activeSubTab="messages"
        threadFilter="all"
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={noop}
        onSelectThread={noop}
        onChangeSubTab={noop}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={noop}
        toast={noop}
      />,
    )
    const msgEl = screen.getByTestId('workbench-msg-scroll')
    const elMetrics = mockElScroll(msgEl, 1500, 390, 0)

    await act(async () => {
      await Promise.resolve()
    })
    expect(screen.getByText('M9')).toBeTruthy()
    // Initial jump uses document scroller, NOT inner msg element.
    expect(docMock.scroller.scrollTop).toBe(1500)
    expect(elMetrics.scrollTop).toBe(0)

    // Scroll up in document -> silent poll must keep reading position.
    docMock.scroller.scrollTop = 180
    fireEvent.scroll(window)
    docMock.scroller.scrollHeight = 1750
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M10')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(180)
    expect(elMetrics.scrollTop).toBe(0)

    // Load earlier messages restores document scrollTop offset.
    fireEvent.click(screen.getByRole('button', { name: /加载更早的消息/ }))
    docMock.scroller.scrollHeight = 2200
    await act(async () => {
      earlier.resolve({
        items: [makeMessage(6, 'th-a', 'M6'), makeMessage(7, 'th-a', 'M7')],
        hasMore: false,
        nextCursor: '',
      })
      await Promise.resolve()
    })
    expect(screen.getByText('M6')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(2200 - 1750 + 180)

    // Sending a message scrolls document to bottom without calling scrollIntoView.
    const input = screen.getByPlaceholderText(/发送消息追问/)
    fireEvent.change(input, { target: { value: 'hello landscape' } })
    docMock.scroller.scrollHeight = 2600
    await act(async () => {
      fireEvent.click(screen.getByRole('button', { name: '发送' }))
      await Promise.resolve()
    })
    expect(mockApi.sendThreadMessage).toHaveBeenCalledWith('th-a', 'hello landscape')
    expect(docMock.scroller.scrollTop).toBe(2600)
    expect(Element.prototype.scrollIntoView).not.toHaveBeenCalled()
  })

  it('tracks visualViewport keyboard inset in short landscape and places Compare link in sticky bar on diff tab', async () => {
    installViewportMedia('short-landscape')
    const vvListeners = new Set<() => void>()
    const vv = {
      height: 390,
      offsetTop: 0,
      addEventListener: (_: string, cb: () => void) => vvListeners.add(cb),
      removeEventListener: (_: string, cb: () => void) => vvListeners.delete(cb),
    }
    const origInnerHeight = window.innerHeight
    Object.defineProperty(window, 'innerHeight', { configurable: true, value: 390 })
    vi.stubGlobal('visualViewport', vv)

    try {
      const { rerender } = render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      const form = await screen.findByTestId('workbench-composer')
      vv.height = 210
      await act(async () => {
        vvListeners.forEach((cb) => cb())
      })
      expect(form.style.bottom).toBe('180px')

      rerender(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'diff' }))
      await act(async () => {
        await Promise.resolve()
      })
      const actionBar = screen.getByTestId('workbench-detail-action-bar')
      expect(within(actionBar).getByRole('link', { name: 'Compare' })).toBeTruthy()
    } finally {
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: origInnerHeight })
    }
  })

  it('preserves scrolled-up position across orientation switches and discards stale history restore snapshots', async () => {
    const vp = installViewportMedia('short-landscape')
    docMock = installDocScroller(1600, 0, 390)
    const earlier = deferred<Page<ThreadMessage>>()
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (opts?.beforeId) return earlier.promise
      return Promise.resolve({
        items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9')],
        hasMore: true,
        nextCursor: '8',
      })
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const msgEl = screen.getByTestId('workbench-msg-scroll')
    const elMetrics = mockElScroll(msgEl, 1600, 500, 0)
    await act(async () => {
      await Promise.resolve()
    })
    expect(docMock.scroller.scrollTop).toBe(1600)

    // Scroll up in short landscape (doc mode).
    docMock.scroller.scrollTop = 120
    fireEvent.scroll(window)

    // Rotate to portrait mobile (still doc mode) -> must NOT force-scroll to bottom.
    await act(async () => {
      vp.setMode('mobile')
    })
    expect(docMock.scroller.scrollTop).toBe(120)

    // Rotate back to short landscape, start loading earlier messages (doc snapshot).
    await act(async () => {
      vp.setMode('short-landscape')
    })
    expect(docMock.scroller.scrollTop).toBe(120)
    fireEvent.click(screen.getByRole('button', { name: /加载更早的消息/ }))

    // Switch to desktop (el mode) BEFORE earlier messages resolve -> must NOT force-scroll
    // desktop element to bottom or apply the stale doc snapshot to el.scrollTop.
    elMetrics.scrollTop = 45
    await act(async () => {
      vp.setMode('desktop')
    })
    expect(elMetrics.scrollTop).toBe(45)

    elMetrics.scrollHeight = 2000
    await act(async () => {
      earlier.resolve({
        items: [makeMessage(6, 'th-a', 'M6'), makeMessage(7, 'th-a', 'M7')],
        hasMore: false,
        nextCursor: '',
      })
      await Promise.resolve()
    })
    expect(screen.getByText('M6')).toBeTruthy()
    expect(elMetrics.scrollTop).toBe(45)
  })

  it('re-anchors the newly active scroll container when switching mode while following the bottom', async () => {
    const vp = installViewportMedia('desktop')
    docMock = installDocScroller(1800, 0, 390)
    mockApi.threadMessages.mockResolvedValue({
      items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')],
      hasMore: false,
      nextCursor: '',
    })

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
    const msgEl = screen.getByTestId('workbench-msg-scroll')
    const elMetrics = mockElScroll(msgEl, 1800, 500, 0)
    await act(async () => {
      await Promise.resolve()
    })
    expect(elMetrics.scrollTop).toBe(1800)

    // Switch from desktop (el, following bottom) to short landscape (doc) -> anchors doc to bottom.
    await act(async () => {
      vp.setMode('short-landscape')
    })
    expect(docMock.scroller.scrollTop).toBe(1800)
  })

  it('preserves the same visible message anchor when switching from short landscape doc scroll to desktop inner scroll', async () => {
    const vp = installViewportMedia('short-landscape')
    docMock = installDocScroller(2200, 0, 390)
    const origInnerHeight = window.innerHeight
    Object.defineProperty(window, 'innerHeight', { configurable: true, value: 390 })
    mockApi.threadMessages.mockResolvedValue({
      items: [
        makeMessage(1, 'th-a', 'M1'),
        makeMessage(2, 'th-a', 'M2'),
        makeMessage(3, 'th-a', 'M3'),
      ],
      hasMore: false,
      nextCursor: '',
    })

    const rectSpy = vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect')
    let activeMode: ViewportMode = 'short-landscape'
    let docTop = 0
    let elTop = 0
    rectSpy.mockImplementation(function (this: HTMLElement) {
      const testId = this.getAttribute('data-testid')
      const msgId = this.getAttribute('data-msg-id')
      if (testId === 'workbench-subtabs-bar') {
        return { top: 110, bottom: 149, left: 0, right: 844, width: 844, height: 39, x: 0, y: 110, toJSON: () => ({}) } as DOMRect
      }
      if (testId === 'workbench-detail-action-bar') {
        return { top: 73, bottom: 110, left: 304, right: 844, width: 540, height: 37, x: 304, y: 73, toJSON: () => ({}) } as DOMRect
      }
      if (testId === 'app-mobile-header') {
        return { top: 0, bottom: 73, left: 0, right: 844, width: 844, height: 73, x: 0, y: 0, toJSON: () => ({}) } as DOMRect
      }
      if (testId === 'workbench-composer') {
        return { top: 341, bottom: 390, left: 0, right: 844, width: 844, height: 49, x: 0, y: 341, toJSON: () => ({}) } as DOMRect
      }
      if (testId === 'workbench-msg-scroll') {
        return { top: 120, bottom: 720, left: 320, right: 1280, width: 960, height: 600, x: 320, y: 120, toJSON: () => ({}) } as DOMRect
      }
      if (msgId) {
        const idx = Number(msgId) - 1
        // Simulate real message offsets inside document vs internal container.
        const baseY = activeMode === 'short-landscape' ? 200 - docTop : 120 - elTop
        const top = baseY + idx * 400
        return { top, bottom: top + 380, left: 0, right: 600, width: 600, height: 380, x: 0, y: top, toJSON: () => ({}) } as DOMRect
      }
      return { top: 0, bottom: 0, left: 0, right: 0, width: 0, height: 0, x: 0, y: 0, toJSON: () => ({}) } as DOMRect
    })

    try {
      const mockHeader = document.createElement('header')
      mockHeader.setAttribute('data-testid', 'app-mobile-header')
      document.body.appendChild(mockHeader)
      render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'messages' }))
      const msgEl = screen.getByTestId('workbench-msg-scroll')
      const elMetrics = mockElScroll(msgEl, 1600, 600, 0)
      await act(async () => {
        await Promise.resolve()
      })

      // Scroll up in short landscape so M2 (top=600) is visible right below subtabs (149) at offset +21.
      docTop = 430
      docMock.scroller.scrollTop = docTop
      fireEvent.scroll(window)

      // Switch to desktop (el mode, el.scrollTop starts at 0 -> M2 would be at y=520 without anchoring).
      activeMode = 'desktop'
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: 800 })
      elTop = 0
      elMetrics.scrollTop = 0
      await act(async () => {
        vp.setMode('desktop')
      })

      // Expected M2 top inside el: bounds.top(120) + anchor.offset(21) = 141.
      // At elTop=0, M2 top was 520, so delta = 520 - 141 = 379.
      expect(elMetrics.scrollTop).toBe(379)
    } finally {
      document.querySelector('[data-testid="app-mobile-header"]')?.remove()
      rectSpy.mockRestore()
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: origInnerHeight })
    }
  })

  it('keeps an auto-selected short-landscape thread open in detail view when rotating to portrait mobile', async () => {
    const vp = installViewportMedia('short-landscape')
    docMock = installDocScroller(1800, 0, 390)
    const onSelectThread = vi.fn()
    mockApi.threadMessages.mockResolvedValue({
      items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')],
      hasMore: false,
      nextCursor: '',
    })

    render(
      <WorkbenchView
        threads={threads}
        channels={channels}
        agents={agents}
        overview={overview}
        pendingApprovals={pendingApprovals}
        selectedThreadId=""
        activeSubTab="messages"
        threadFilter="all"
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={noop}
        onSelectThread={onSelectThread}
        onChangeSubTab={noop}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={noop}
        toast={noop}
      />,
    )
    await act(async () => {
      await Promise.resolve()
    })
    expect(screen.getByRole('heading', { name: '任务A' })).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(1800)

    // Scroll up before rotating.
    docMock.scroller.scrollTop = 210
    fireEvent.scroll(window)

    // Rotate directly to portrait mobile WITHOUT having manually clicked th-a.
    await act(async () => {
      vp.setMode('mobile')
    })

    // Must remain inside th-a detail view, keep reading position, and promote selection.
    expect(screen.getByTestId('workbench-detail-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-list-pane').className).toContain('hidden')
    expect(screen.getByRole('heading', { name: '任务A' })).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(210)
    expect(onSelectThread).toHaveBeenCalledWith('th-a')

    // Manual back returns cleanly to list pane.
    fireEvent.click(screen.getByRole('button', { name: '返回' }))
    expect(screen.getByTestId('workbench-list-pane').className).not.toContain('hidden')
    expect(screen.getByTestId('workbench-detail-pane').className).toContain('hidden')
  })

  it('does not consume the history scroll snapshot when a silent refresh resolves before the older page', async () => {
    vi.useFakeTimers()
    installViewportMedia('short-landscape')
    docMock = installDocScroller(1200, 0, 390)
    const earlier = deferred<Page<ThreadMessage>>()
    let pollCount = 0
    mockApi.threadMessages.mockImplementation((_id: string, opts?: MsgOpts) => {
      if (opts?.beforeId) return earlier.promise
      pollCount += 1
      if (pollCount === 1) {
        return Promise.resolve({
          items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9')],
          hasMore: true,
          nextCursor: '8',
        })
      }
      // Silent poll resolves FIRST while earlier page is still in flight.
      return Promise.resolve({
        items: [makeMessage(8, 'th-a', 'M8'), makeMessage(9, 'th-a', 'M9'), makeMessage(10, 'th-a', 'M10')],
        hasMore: true,
        nextCursor: '8',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    render(
      <WorkbenchView
        threads={threads}
        channels={channels}
        agents={agents}
        overview={runningOverview}
        pendingApprovals={pendingApprovals}
        selectedThreadId="th-a"
        activeSubTab="messages"
        threadFilter="all"
        threadsHasMore={false}
        threadsLoadingMore={false}
        onChangeFilter={noop}
        onSelectThread={noop}
        onChangeSubTab={noop}
        onRefresh={noopAsync}
        onLoadMoreThreads={noop}
        onThreadRemoved={noop}
        toast={noop}
      />,
    )
    await act(async () => {
      await Promise.resolve()
    })
    expect(docMock.scroller.scrollTop).toBe(1200)

    // Scroll up and trigger load earlier (captures snapshot height=1200, top=150).
    docMock.scroller.scrollTop = 150
    fireEvent.scroll(window)
    fireEvent.click(screen.getByRole('button', { name: /加载更早的消息/ }))

    // Silent refresh arrives FIRST and appends M10 (height grows from 1200 -> 1300).
    // Snapshot must NOT be consumed yet, and reading position must stay at 150.
    docMock.scroller.scrollHeight = 1300
    await act(async () => {
      vi.advanceTimersByTime(3000)
      await Promise.resolve()
    })
    expect(screen.getByText('M10')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(150)

    // Older page now arrives and prepends M6/M7 (height grows to 1750).
    // Snapshot must still be intact and restore scrollTop accurately.
    docMock.scroller.scrollHeight = 1750
    await act(async () => {
      earlier.resolve({
        items: [makeMessage(6, 'th-a', 'M6'), makeMessage(7, 'th-a', 'M7')],
        hasMore: false,
        nextCursor: '',
      })
      await Promise.resolve()
    })
    expect(screen.getByText('M6')).toBeTruthy()
    expect(docMock.scroller.scrollTop).toBe(1750 - 1200 + 150)
  })

  it('keeps scroll-up retention and bottom follow working after same-breakpoint resize in short landscape (844x390 -> 844x420)', async () => {
    vi.useFakeTimers()
    installViewportMedia('short-landscape')
    const origW = window.innerWidth
    const origH = window.innerHeight
    Object.defineProperty(window, 'innerWidth', { configurable: true, value: 844 })
    Object.defineProperty(window, 'innerHeight', { configurable: true, value: 390 })
    docMock = installDocScroller(1600, 0, 390)

    let call = 0
    mockApi.threadMessages.mockImplementation(() => {
      call += 1
      if (call === 1) {
        return Promise.resolve({ items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2')], hasMore: false, nextCursor: '' })
      }
      if (call === 2) {
        return Promise.resolve({
          items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3')],
          hasMore: false,
          nextCursor: '',
        })
      }
      return Promise.resolve({
        items: [makeMessage(1, 'th-a', 'M1'), makeMessage(2, 'th-a', 'M2'), makeMessage(3, 'th-a', 'M3'), makeMessage(4, 'th-a', 'M4')],
        hasMore: false,
        nextCursor: '',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    try {
      render(
        <WorkbenchView
          threads={threads}
          channels={channels}
          agents={agents}
          overview={runningOverview}
          pendingApprovals={pendingApprovals}
          selectedThreadId="th-a"
          activeSubTab="messages"
          threadFilter="all"
          threadsHasMore={false}
          threadsLoadingMore={false}
          onChangeFilter={noop}
          onSelectThread={noop}
          onChangeSubTab={noop}
          onRefresh={noopAsync}
          onLoadMoreThreads={noop}
          onThreadRemoved={noop}
          toast={noop}
        />,
      )
      await act(async () => {
        await Promise.resolve()
      })
      expect(docMock.scroller.scrollTop).toBe(1600)

      // Resize within the SAME short-landscape breakpoint (844x390 -> 844x420).
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: 420 })
      docMock.scroller.clientHeight = 420
      fireEvent(window, new Event('resize'))

      // Scroll up to 340 -> next message MUST keep position at 340.
      docMock.scroller.scrollTop = 340
      fireEvent.scroll(window)
      docMock.scroller.scrollHeight = 1850
      await act(async () => {
        vi.advanceTimersByTime(3000)
        await Promise.resolve()
      })
      expect(screen.getByText('M3')).toBeTruthy()
      expect(docMock.scroller.scrollTop).toBe(340)

      // Scroll back near bottom -> next message MUST resume auto-follow.
      docMock.scroller.scrollTop = 1850 - 420
      fireEvent.scroll(window)
      docMock.scroller.scrollHeight = 2100
      await act(async () => {
        vi.advanceTimersByTime(3000)
        await Promise.resolve()
      })
      expect(screen.getByText('M4')).toBeTruthy()
      expect(docMock.scroller.scrollTop).toBe(2100)
    } finally {
      Object.defineProperty(window, 'innerWidth', { configurable: true, value: origW })
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: origH })
    }
  })

  it('keeps scroll-up retention and bottom follow working after same-breakpoint resize on desktop inner scroll (1280x800 -> 1440x900)', async () => {
    vi.useFakeTimers()
    installViewportMedia('desktop')
    const origW = window.innerWidth
    const origH = window.innerHeight
    Object.defineProperty(window, 'innerWidth', { configurable: true, value: 1280 })
    Object.defineProperty(window, 'innerHeight', { configurable: true, value: 800 })

    let call = 0
    mockApi.threadMessages.mockImplementation(() => {
      call += 1
      if (call === 1) {
        return Promise.resolve({ items: [makeMessage(1, 'th-a', 'D1'), makeMessage(2, 'th-a', 'D2')], hasMore: false, nextCursor: '' })
      }
      if (call === 2) {
        return Promise.resolve({
          items: [makeMessage(1, 'th-a', 'D1'), makeMessage(2, 'th-a', 'D2'), makeMessage(3, 'th-a', 'D3')],
          hasMore: false,
          nextCursor: '',
        })
      }
      return Promise.resolve({
        items: [makeMessage(1, 'th-a', 'D1'), makeMessage(2, 'th-a', 'D2'), makeMessage(3, 'th-a', 'D3'), makeMessage(4, 'th-a', 'D4')],
        hasMore: false,
        nextCursor: '',
      })
    })

    const runningOverview: OverviewResponse = {
      queue: {
        active_slots: 1,
        max_concurrent: 2,
        threads: [{ thread_id: 'th-a', running: true, waiting_approval: false, wait_reason: '', active_agent: 'executor', active_run_id: 'run-1' }],
      },
      auth_health: {},
    }

    try {
      render(
        <WorkbenchView
          threads={threads}
          channels={channels}
          agents={agents}
          overview={runningOverview}
          pendingApprovals={pendingApprovals}
          selectedThreadId="th-a"
          activeSubTab="messages"
          threadFilter="all"
          threadsHasMore={false}
          threadsLoadingMore={false}
          onChangeFilter={noop}
          onSelectThread={noop}
          onChangeSubTab={noop}
          onRefresh={noopAsync}
          onLoadMoreThreads={noop}
          onThreadRemoved={noop}
          toast={noop}
        />,
      )
      const msgEl = screen.getByTestId('workbench-msg-scroll')
      const elMetrics = mockElScroll(msgEl, 1500, 600, 0)
      await act(async () => {
        await Promise.resolve()
      })
      expect(elMetrics.scrollTop).toBe(1500)

      // Resize within the SAME desktop breakpoint (1280x800 -> 1440x900).
      Object.defineProperty(window, 'innerWidth', { configurable: true, value: 1440 })
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: 900 })
      elMetrics.clientHeight = 700
      fireEvent(window, new Event('resize'))

      // Scroll up to 240 -> next message MUST keep position at 240.
      elMetrics.scrollTop = 240
      fireEvent.scroll(msgEl)
      elMetrics.scrollHeight = 1750
      await act(async () => {
        vi.advanceTimersByTime(3000)
        await Promise.resolve()
      })
      expect(screen.getByText('D3')).toBeTruthy()
      expect(elMetrics.scrollTop).toBe(240)

      // Scroll back near bottom -> next message MUST resume auto-follow.
      elMetrics.scrollTop = 1750 - 700
      fireEvent.scroll(msgEl)
      elMetrics.scrollHeight = 2000
      await act(async () => {
        vi.advanceTimersByTime(3000)
        await Promise.resolve()
      })
      expect(screen.getByText('D4')).toBeTruthy()
      expect(elMetrics.scrollTop).toBe(2000)
    } finally {
      Object.defineProperty(window, 'innerWidth', { configurable: true, value: origW })
      Object.defineProperty(window, 'innerHeight', { configurable: true, value: origH })
    }
  })
})
