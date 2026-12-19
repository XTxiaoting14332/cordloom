import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import type { Agent, DagTask, Run, TaskGraph, ThreadBatchWithStats } from '../types'
import { ExecutionViz } from './ExecutionViz'

function makeRun(overrides: Partial<Run> = {}): Run {
  return {
    id: 'run-1',
    thread_id: 'th-1',
    agent_id: 'exec',
    trigger_msg_id: 0,
    is_repair: false,
    status: 'done',
    action: '',
    error_msg: '',
    started_at: 1000,
    ended_at: 1005,
    duration_ms: 5000,
    token_usage: '',
    log_path: '',
    ...overrides,
  }
}

function makeTask(overrides: Partial<DagTask> = {}): DagTask {
  return {
    graph_id: 'g1',
    id: 't1',
    thread_id: 'th-1',
    goal: '实现功能',
    agent_id: 'exec',
    agent_name: '',
    access: 'write',
    deps: '',
    dep_ids: [],
    status: 'succeeded',
    result: '',
    run_id: '',
    error: '',
    node_hint: '',
    assigned_node: 'node-1',
    assign_reason: '',
    node_snapshot: '',
    assigned_at: 0,
    lease_owner: '',
    lease_expires_at: 0,
    migrate_attempts: 0,
    base_sha: '',
    task_branch: '',
    workspace_path: '',
    result_sha: '',
    change_summary: '',
    integration_status: '',
    created_at: 0,
    started_at: 0,
    finished_at: 0,
    duration_s: 12,
    ...overrides,
  }
}

function makeGraph(tasks: DagTask[], overrides: Partial<TaskGraph> = {}): TaskGraph {
  return {
    id: 'g1',
    thread_id: 'th-1',
    coordinator_agent_id: 'plan',
    status: 'active',
    summary: '并行开发',
    created_at: 0,
    updated_at: 0,
    aggregated_at: 0,
    tasks,
    ...overrides,
  }
}

function makeAgent(id: string, name: string): Agent {
  return {
    id,
    name,
    avatar_url: '',
    role_prompt: '',
    runtime: 'claude',
    model: '',
    effort: '',
    mode: 'auto',
    api_base_url: '',
    api_key: '',
    enabled: true,
  }
}

const agents: Agent[] = [
  makeAgent('exec', '执行者'),
  makeAgent('plan', '规划者'),
  makeAgent('rev', '审查者'),
]

const nodeLabel = (id: string) => (id ? `节点·${id}` : '')

function renderViz(props: Partial<Parameters<typeof ExecutionViz>[0]> = {}) {
  return render(
    <ExecutionViz
      runs={[]}
      batches={[]}
      graphs={[]}
      agents={agents}
      nodeLabel={nodeLabel}
      {...props}
    />,
  )
}

afterEach(cleanup)

describe('ExecutionViz panel', () => {
  it('renders expanded by default and collapses', () => {
    renderViz({ runs: [makeRun()] })
    expect(screen.getByTestId('execution-viz')).toBeTruthy()
    expect(screen.getByTestId('waterfall-view')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: '折叠执行可视化' }))
    expect(screen.queryByTestId('waterfall-view')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: '展开执行可视化' }))
    expect(screen.getByTestId('waterfall-view')).toBeTruthy()
  })

  it('shows an empty state with no runs', () => {
    renderViz()
    expect(screen.getByText('暂无可展示的执行记录')).toBeTruthy()
  })

  it('renders run rows and opens detail on click, toggling off on second click', () => {
    renderViz({
      runs: [
        makeRun({ id: 'r1', agent_id: 'exec', status: 'done', duration_ms: 5000 }),
        makeRun({ id: 'r2', agent_id: 'plan', status: 'running', started_at: 1001, ended_at: 0, duration_ms: 0 }),
      ],
    })
    expect(screen.getByTestId('wf-row-r1')).toBeTruthy()
    expect(screen.getByTestId('wf-row-r2')).toBeTruthy()
    expect(screen.getByTestId('wf-row-r2').textContent).toContain('运行中')

    const rowBtn = () => within(screen.getByTestId('wf-row-r1')).getByRole('button')
    fireEvent.click(rowBtn())
    const detail = screen.getByTestId('viz-detail')
    expect(detail.textContent).toContain('执行者')
    expect(detail.textContent).toContain('完成')

    fireEvent.click(rowBtn())
    expect(screen.queryByTestId('viz-detail')).toBeNull()
  })

  it('shows metrics stage note and approval-wait annotation in detail', () => {
    renderViz({
      runs: [
        makeRun({
          id: 'rm',
          metrics: {
            queue_ms: 100,
            prepare_ms: 50,
            runtime_ms: 5000,
            first_event_ms: 300,
            first_event_seen: true,
            approval_wait_ms: 900,
            handoff_ms: 40,
          },
        }),
      ],
    })
    fireEvent.click(within(screen.getByTestId('wf-row-rm')).getByRole('button'))
    const detail = screen.getByTestId('viz-detail')
    expect(detail.textContent).toContain('审批等待')
    expect(detail.textContent).toContain('子集')
    expect(detail.textContent).toContain('首事件')
  })

  it('shows a live run duration in detail instead of 0ms', () => {
    const startedSec = Math.floor(Date.now() / 1000) - 30
    renderViz({
      runs: [makeRun({ id: 'lv', status: 'running', started_at: startedSec, ended_at: 0, duration_ms: 0 })],
    })
    fireEvent.click(within(screen.getByTestId('wf-row-lv')).getByRole('button'))
    const detail = screen.getByTestId('viz-detail')
    // duration_ms is 0 while running — detail must fall back to the live span.
    expect(detail.textContent).toMatch(/耗时\s*\d/)
    expect(detail.textContent).not.toContain('耗时0ms')
  })

  it('filters rows by batch and graph selections', () => {
    const batches: ThreadBatchWithStats[] = [
      {
        id: 'b1', thread_id: 'th-1', goal: '批次一', scope: '', acceptance: '',
        owner_agent_id: 'exec', status: 'done', progress: '', progress_at: 0,
        created_at: 0, updated_at: 0,
        stats: {
          batch_id: 'b1', run_count: 1, metrics_count: 0, repair_count: 0, local_repairs: 0,
          status_counts: {}, runtime_ms: 0, queue_ms: 0, prepare_ms: 0, approval_wait_ms: 0,
          handoff_ms: 0, first_event_count: 0, avg_first_event_ms: 0, wall_ms: 0, last_activity_at: 0,
        },
      },
    ]
    const graph = makeGraph([makeTask({ id: 'gt', run_id: 'gr', status: 'running' })])
    renderViz({
      runs: [
        makeRun({ id: 'br', batch_id: 'b1' }),
        makeRun({ id: 'gr', action: 'dag_task', agent_id: 'exec' }),
        makeRun({ id: 'sr', agent_id: 'exec' }),
      ],
      batches,
      graphs: [graph],
    })
    const select = screen.getByLabelText('可视化筛选')
    fireEvent.change(select, { target: { value: 'batch:b1' } })
    expect(screen.getByTestId('wf-row-br')).toBeTruthy()
    expect(screen.queryByTestId('wf-row-gr')).toBeNull()
    expect(screen.queryByTestId('wf-row-sr')).toBeNull()

    fireEvent.change(select, { target: { value: 'graph:g1' } })
    expect(screen.getByTestId('wf-row-gr')).toBeTruthy()
    expect(screen.queryByTestId('wf-row-br')).toBeNull()
    expect(screen.queryByTestId('wf-row-sr')).toBeNull()
    // Filtered scope is stated in the range note.
    expect(screen.getByText(/筛选范围内 1 条执行记录/)).toBeTruthy()
  })

  it('recomputes the axis domain over the filtered subset', () => {
    // Two runs 1h apart; filtering to the recent one must not leave the
    // axis stretched across the hidden older run (P2 regression).
    const now = Math.floor(Date.now() / 1000)
    renderViz({
      runs: [
        makeRun({ id: 'old', started_at: now - 4000, ended_at: now - 3999, duration_ms: 1000, batch_id: 'b-old' }),
        makeRun({ id: 'new', started_at: now - 60, ended_at: now - 59, duration_ms: 1000, batch_id: 'b-new' }),
      ],
      batches: [
        {
          id: 'b-old', thread_id: 'th-1', goal: '旧批次', scope: '', acceptance: '',
          owner_agent_id: 'exec', status: 'done', progress: '', progress_at: 0,
          created_at: 0, updated_at: 0,
          stats: {
            batch_id: 'b-old', run_count: 1, metrics_count: 0, repair_count: 0, local_repairs: 0,
            status_counts: {}, runtime_ms: 0, queue_ms: 0, prepare_ms: 0, approval_wait_ms: 0,
            handoff_ms: 0, first_event_count: 0, avg_first_event_ms: 0, wall_ms: 0, last_activity_at: 0,
          },
        },
        {
          id: 'b-new', thread_id: 'th-1', goal: '新批次', scope: '', acceptance: '',
          owner_agent_id: 'exec', status: 'done', progress: '', progress_at: 0,
          created_at: 0, updated_at: 0,
          stats: {
            batch_id: 'b-new', run_count: 1, metrics_count: 0, repair_count: 0, local_repairs: 0,
            status_counts: {}, runtime_ms: 0, queue_ms: 0, prepare_ms: 0, approval_wait_ms: 0,
            handoff_ms: 0, first_event_count: 0, avg_first_event_ms: 0, wall_ms: 0, last_activity_at: 0,
          },
        },
      ],
    })
    fireEvent.change(screen.getByLabelText('可视化筛选'), { target: { value: 'batch:b-new' } })
    expect(screen.getByTestId('wf-row-new')).toBeTruthy()
    expect(screen.queryByTestId('wf-row-old')).toBeNull()
    // With a ~1min span the axis ticks are seconds-scale; the unfiltered
    // ~66min span would produce '10m'-style labels instead.
    const axis = screen.getByTestId('waterfall-view').textContent || ''
    expect(axis).toMatch(/\d+s/)
    expect(axis).not.toContain('10m')
  })

  it('lists pending DAG tasks and keeps selection across rerenders', () => {
    const graph = makeGraph([makeTask({ id: 'pend', status: 'ready', agent_id: 'rev' })])
    const { rerender } = renderViz({ graphs: [graph] })
    fireEvent.click(screen.getByText('pend'))
    expect(screen.getByTestId('viz-detail').textContent).toContain('审查者')
    // Simulate a poll refresh with new array identities — selection must survive.
    rerender(
      <ExecutionViz
        runs={[]}
        batches={[]}
        graphs={[{ ...graph, tasks: [...graph.tasks] }]}
        agents={agents}
        nodeLabel={nodeLabel}
      />,
    )
    expect(screen.getByTestId('viz-detail')).toBeTruthy()
  })

  it('defaults waterfall to recent 15 runs inside a bounded scrollable viewport and expands on 全部记录', () => {
    const now = Math.floor(Date.now() / 1000)
    const runs: Run[] = []
    for (let i = 1; i <= 20; i++) {
      const start = i <= 5 ? now - 4000 + i : now - 60 + i
      runs.push(
        makeRun({
          id: `r${i}`,
          started_at: start,
          ended_at: start + 1,
          duration_ms: 1000,
        }),
      )
    }
    renderViz({ runs })

    const select = screen.getByLabelText('可视化筛选') as HTMLSelectElement
    expect(select.value).toBe('recent:15')

    const scrollBox = screen.getByTestId('waterfall-scroll')
    expect(scrollBox.className).toContain('max-h-[360px]')
    expect(scrollBox.className).toContain('overflow-auto')

    for (let i = 1; i <= 5; i++) {
      expect(screen.queryByTestId(`wf-row-r${i}`)).toBeNull()
    }
    for (let i = 6; i <= 20; i++) {
      expect(screen.getByTestId(`wf-row-r${i}`)).toBeTruthy()
    }

    const viewText = screen.getByTestId('waterfall-view').textContent || ''
    expect(viewText).toContain('展示最近 15 条')
    expect(viewText).toMatch(/\d+s/)
    expect(viewText).not.toContain('10m')

    fireEvent.change(select, { target: { value: '' } })
    for (let i = 1; i <= 20; i++) {
      expect(screen.getByTestId(`wf-row-r${i}`)).toBeTruthy()
    }
  })
})

describe('ExecutionViz tree view', () => {
  const diamond = () =>
    makeGraph([
      makeTask({ id: 't1', agent_id: 'exec' }),
      makeTask({ id: 't2', agent_id: 'exec' }),
      makeTask({ id: 't3', agent_id: 'rev', dep_ids: ['t1', 't2'], status: 'running' }),
      makeTask({ id: 't4', agent_id: 'plan', dep_ids: ['t3'], status: 'pending' }),
    ])

  it('renders coordinator root, per-task nodes and dep edges for a diamond', () => {
    const { container } = renderViz({ graphs: [diamond()] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    expect(screen.getByTestId('tree-view')).toBeTruthy()
    expect(screen.getByTestId('graph-svg-g1')).toBeTruthy()
    for (const id of ['t1', 't2', 't3', 't4']) {
      expect(screen.getByTestId(`tree-node-${id}`)).toBeTruthy()
    }
    // Diamond convergence: exactly 3 dep edges, converge node drawn once.
    expect(container.querySelectorAll('.viz-dep-edge')).toHaveLength(3)
    // Dispatch bus: 3 structural paths + one tick per task.
    expect(container.querySelectorAll('.viz-dispatch path')).toHaveLength(3 + 4)
    // Header done-count uses the same 'succeeded' criterion as the detail.
    expect(screen.getByText(/2\/4 完成/)).toBeTruthy()
    // The batch/graph filter only applies to the waterfall — hidden here.
    expect(screen.queryByLabelText('可视化筛选')).toBeNull()
  })

  it('shows the same executor as separate parallel task nodes', () => {
    renderViz({ graphs: [diamond()] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    const execNodes = screen.getAllByText('执行者')
    // Two task nodes + waterfall-free tree only: both t1/t2 titled 执行者.
    expect(execNodes.length).toBeGreaterThanOrEqual(2)
  })

  it('shows an empty state when the thread has no DAG', () => {
    renderViz({ graphs: [] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    expect(screen.getByText(/暂无任务图/)).toBeTruthy()
  })

  it('clicking a task node shows detail with deps, node and status', () => {
    renderViz({ graphs: [diamond()] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    fireEvent.click(screen.getByTestId('tree-node-t3'))
    const detail = screen.getByTestId('viz-detail')
    expect(detail.textContent).toContain('t3')
    expect(detail.textContent).toContain('t1, t2')
    expect(detail.textContent).toContain('节点·node-1')
    expect(detail.textContent).toContain('运行中')
  })

  it('fetches and shows the run log inline for tasks that produced a run', async () => {
    const fetchRunLog = vi.fn().mockResolvedValue('LOG-LINE-1\nLOG-LINE-2')
    const g = makeGraph([makeTask({ id: 't1', run_id: 'run-9', status: 'succeeded' })])
    renderViz({ graphs: [g], fetchRunLog })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    fireEvent.click(screen.getByTestId('tree-node-t1'))
    fireEvent.click(screen.getByRole('button', { name: '查看执行日志' }))
    expect(fetchRunLog).toHaveBeenCalledWith('run-9')
    expect(await screen.findByText(/LOG-LINE-1/)).toBeTruthy()
    // Toggle closes the inline log.
    fireEvent.click(screen.getByRole('button', { name: '收起日志' }))
    expect(screen.queryByTestId('viz-log')).toBeNull()
  })

  it('shows an explicit empty-log hint when the run has no log', async () => {
    const fetchRunLog = vi.fn().mockResolvedValue('')
    renderViz({
      runs: [makeRun({ id: 'r-empty', action: 'dag_task' })],
      fetchRunLog,
    })
    fireEvent.click(within(screen.getByTestId('wf-row-r-empty')).getByRole('button'))
    fireEvent.click(screen.getByRole('button', { name: '查看执行日志' }))
    expect(await screen.findByText(/暂无日志记录/)).toBeTruthy()
    // Task/run detail fields remain visible alongside the hint.
    const detail = screen.getByTestId('viz-detail')
    expect(detail.textContent).toContain('执行者')
  })

  it('ticks live DAG task durations without run records, then clears the timer', () => {
    vi.useFakeTimers()
    vi.setSystemTime(1_800_000_000_000)
    try {
      const started = Math.floor(Date.now() / 1000) - 30
      const liveGraph = () =>
        makeGraph([
          makeTask({ id: 'lt', status: 'running', started_at: started, finished_at: 0, duration_s: 0 }),
        ])
      const { rerender, unmount } = renderViz({ runs: [], graphs: [liveGraph()] })
      fireEvent.click(screen.getByRole('button', { name: '分配树' }))
      const node = screen.getByTestId('tree-node-lt')
      expect(node.textContent).toContain('30.0s')
      expect(vi.getTimerCount()).toBeGreaterThan(0)

      act(() => {
        vi.advanceTimersByTime(5000)
      })
      expect(node.textContent).toContain('35.0s')

      // The detail panel reads the same ticking nowMs.
      fireEvent.click(node)
      expect(screen.getByTestId('viz-detail').textContent).toContain('35.0s')

      // Completing the task flips hasLive off → the interval is cleared.
      rerender(
        <ExecutionViz
          runs={[]}
          batches={[]}
          graphs={[
            makeGraph([
              makeTask({
                id: 'lt',
                status: 'succeeded',
                started_at: started,
                finished_at: started + 40,
                duration_s: 40,
              }),
            ]),
          ]}
          agents={agents}
          nodeLabel={nodeLabel}
        />,
      )
      expect(vi.getTimerCount()).toBe(0)
      unmount()
      expect(vi.getTimerCount()).toBe(0)
    } finally {
      vi.useRealTimers()
    }
  })

  it('shows integration stop reason instead of succeeded task summary when all tasks succeeded', () => {
    const graph: TaskGraph = {
      ...makeGraph([
        makeTask({ id: 'seam_fix', status: 'succeeded', access: 'write', integration_status: 'blocked_parent' }),
      ]),
      id: 'g-int-stop',
      status: 'failed',
      summary: '- [seam_fix] 执行者 (succeeded): done\n\n集成：父工作区未更新 —— parent workspace has uncommitted changes',
    }
    renderViz({ runs: [], graphs: [graph] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))
    expect(screen.getAllByText('集成未合入').length).toBeGreaterThan(0)
    expect(screen.getAllByText(/集成：父工作区未更新/).length).toBeGreaterThan(0)
    fireEvent.click(screen.getByTestId('tree-node-coord'))
    expect(screen.getByTestId('viz-detail').textContent).toContain('集成未合入')
    expect(screen.getByTestId('viz-detail').textContent).toContain('集成：父工作区未更新')
  })

  it('defaults tree view to only the latest/active graph and lets the user switch scope', () => {
    const gNewest = makeGraph([makeTask({ id: 'tn', graph_id: 'g-newest', status: 'cancelled' })], {
      id: 'g-newest',
      status: 'cancelled',
      summary: '最新已取消',
    })
    const gFailed = makeGraph([makeTask({ id: 'tf', graph_id: 'g-failed', status: 'failed' })], {
      id: 'g-failed',
      status: 'failed',
      summary: '旧失败图',
    })
    const gDone = makeGraph([makeTask({ id: 'td', graph_id: 'g-done', status: 'succeeded' })], {
      id: 'g-done',
      status: 'done',
      summary: '旧完成图',
    })

    const { rerender } = renderViz({ runs: [], graphs: [gNewest, gFailed, gDone] })
    fireEvent.click(screen.getByRole('button', { name: '分配树' }))

    const scopeSelect = screen.getByLabelText('任务图筛选') as HTMLSelectElement
    expect(scopeSelect.value).toBe('latest')
    // Only the newest graph is rendered by default.
    expect(screen.getByTestId('tree-node-tn')).toBeTruthy()
    expect(screen.queryByTestId('tree-node-tf')).toBeNull()
    expect(screen.queryByTestId('tree-node-td')).toBeNull()

    // Switch to all → all three graphs render.
    fireEvent.change(scopeSelect, { target: { value: 'all' } })
    expect(screen.getByTestId('tree-node-tn')).toBeTruthy()
    expect(screen.getByTestId('tree-node-tf')).toBeTruthy()
    expect(screen.getByTestId('tree-node-td')).toBeTruthy()

    // Switch to a single historical graph → only that graph renders.
    fireEvent.change(scopeSelect, { target: { value: 'graph:g-done' } })
    expect(screen.queryByTestId('tree-node-tn')).toBeNull()
    expect(screen.queryByTestId('tree-node-tf')).toBeNull()
    expect(screen.getByTestId('tree-node-td')).toBeTruthy()

    // If an active graph exists alongside older graphs, 'latest' prefers the active one.
    const gActive = makeGraph([makeTask({ id: 'ta', graph_id: 'g-active', status: 'running' })], {
      id: 'g-active',
      status: 'active',
      summary: '执行中',
    })
    fireEvent.change(scopeSelect, { target: { value: 'latest' } })
    rerender(
      <ExecutionViz
        runs={[]}
        batches={[]}
        graphs={[gNewest, gActive, gDone]}
        agents={agents}
        nodeLabel={nodeLabel}
      />,
    )
    expect(screen.getByTestId('tree-node-ta')).toBeTruthy()
    expect(screen.queryByTestId('tree-node-tn')).toBeNull()
    expect(screen.queryByTestId('tree-node-td')).toBeNull()
  })
})
