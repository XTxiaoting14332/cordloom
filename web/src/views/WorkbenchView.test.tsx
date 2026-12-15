import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import type { ComponentProps } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Page } from '../api'
import type { Agent, Approval, Channel, OverviewResponse, Run, Thread, ThreadDiffResponse, ThreadMessage } from '../types'
import { WorkbenchView, type WorkbenchSubTab } from './WorkbenchView'

vi.mock('../api', () => ({
  api: {
    threadMessages: vi.fn(),
    runs: vi.fn(),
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

    render(renderView({ threads, selectedThreadId: 'th-a', activeSubTab: 'runs' }))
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
    // Stale page must not add a second run card.
    expect(screen.getAllByText('executor')).toHaveLength(1)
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
