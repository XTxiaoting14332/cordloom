import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { ComponentProps } from 'react'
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

    expect(await screen.findByText('自动化验证')).toBeTruthy()
    expect(screen.getByText('tests')).toBeTruthy()
    expect(screen.getByText('lint')).toBeTruthy()
    expect(screen.getByText('失败')).toBeTruthy()
    expect(screen.getByText('运行中')).toBeTruthy()
    expect(screen.getByText(/exit 1/)).toBeTruthy()
    expect(screen.getByText(/FAIL: package broken/)).toBeTruthy()
    // Duration renders for the finished run.
    expect(screen.getByText('5.2s')).toBeTruthy()
  })

  it('hides the verification section when a thread has no runs', async () => {
    mockApi.threadWorkflowRuns.mockResolvedValue([])
    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
    // Wait for the runs tab to finish loading, then the section must stay hidden.
    expect(await screen.findByText('该 Thread 暂无执行记录')).toBeTruthy()
    expect(screen.queryByText('自动化验证')).toBeNull()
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
