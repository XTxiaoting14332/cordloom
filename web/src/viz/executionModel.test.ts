import { describe, expect, it } from 'vitest'
import type { DagTask, Run, RunMetrics, TaskGraph } from '../types'
import {
  axisTicks,
  buildWaterfall,
  computeWaterfallDomain,
  extractIntegrationNote,
  graphStatusMeta,
  layoutTaskGraph,
  niceStep,
  pctOf,
  svgText,
  svgTextPx,
  taskDurationMs,
} from './executionModel'

const agentName = (id: string) => ({ exec: '执行者', rev: '审查者', plan: '规划者' } as Record<string, string>)[id] || ''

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

function makeMetrics(overrides: Partial<RunMetrics> = {}): RunMetrics {
  return {
    queue_ms: 0,
    prepare_ms: 0,
    runtime_ms: 5000,
    first_event_ms: 0,
    first_event_seen: false,
    approval_wait_ms: 0,
    handoff_ms: 0,
    ...overrides,
  }
}

function makeTask(overrides: Partial<DagTask> = {}): DagTask {
  return {
    graph_id: 'g1',
    id: 't1',
    thread_id: 'th-1',
    goal: 'goal',
    agent_id: 'exec',
    agent_name: '执行者',
    access: 'read',
    deps: '',
    dep_ids: [],
    status: 'pending',
    result: '',
    run_id: '',
    error: '',
    node_hint: '',
    assigned_node: '',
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
    duration_s: 0,
    ...overrides,
  }
}

function makeGraph(tasks: DagTask[], overrides: Partial<TaskGraph> = {}): TaskGraph {
  return {
    id: 'g1',
    thread_id: 'th-1',
    coordinator_agent_id: 'plan',
    status: 'active',
    summary: '',
    created_at: 0,
    updated_at: 0,
    aggregated_at: 0,
    tasks,
    ...overrides,
  }
}

describe('buildWaterfall stage segments', () => {
  it('reconstructs queue/prepare/runtime/handoff around the run start', () => {
    const run = makeRun({
      started_at: 1000, // → 1_000_000 ms
      duration_ms: 5000,
      metrics: makeMetrics({
        queue_ms: 2000,
        prepare_ms: 1000,
        runtime_ms: 5000,
        first_event_ms: 800,
        first_event_seen: true,
        approval_wait_ms: 1200,
        handoff_ms: 500,
      }),
    })
    const m = buildWaterfall([run], [], agentName, 2_000_000)
    const e = m.entries[0]
    expect(e.startMs).toBe(1_000_000)
    expect(e.endMs).toBe(1_005_000)
    expect(e.segments).toEqual([
      { kind: 'queue', start: 997_000, end: 999_000 },
      { kind: 'prepare', start: 999_000, end: 1_000_000 },
      { kind: 'runtime', start: 1_000_000, end: 1_005_000 },
      { kind: 'handoff', start: 1_005_000, end: 1_005_500 },
    ])
    expect(e.firstEventMs).toBe(800)
    expect(e.approvalWaitMs).toBe(1200)
    // approval wait is a subset annotation — never its own segment.
    expect(e.segments.some((s) => (s as { kind: string }).kind === 'approval')).toBe(false)
    expect(m.t0).toBeLessThanOrEqual(997_000)
    expect(m.t1).toBeGreaterThanOrEqual(1_005_500)
  })

  it('keeps a measured 0ms first event instead of showing "unseen"', () => {
    const run = makeRun({
      metrics: makeMetrics({ first_event_ms: 0, first_event_seen: true, runtime_ms: 5000 }),
    })
    const e = buildWaterfall([run], [], agentName, 2_000_000).entries[0]
    expect(e.firstEventMs).toBe(0)
    // …while unseen stays null.
    const unseen = makeRun({
      id: 'u',
      metrics: makeMetrics({ first_event_ms: 0, first_event_seen: false }),
    })
    expect(buildWaterfall([unseen], [], agentName, 2_000_000).entries[0].firstEventMs).toBeNull()
  })

  it('falls back to a single runtime bar when metrics are missing', () => {
    const run = makeRun({ started_at: 1000, duration_ms: 5000 })
    const m = buildWaterfall([run], [], agentName, 2_000_000)
    const e = m.entries[0]
    expect(e.hasMetrics).toBe(false)
    expect(e.segments).toEqual([{ kind: 'runtime', start: 1_000_000, end: 1_005_000 }])
    expect(e.firstEventMs).toBeNull()
  })

  it('handles zero duration and inverted timestamps safely', () => {
    const zero = makeRun({ id: 'z', started_at: 1000, ended_at: 1000, duration_ms: 0 })
    const inv = makeRun({ id: 'i', started_at: 2000, ended_at: 1999, duration_ms: 0 })
    const m = buildWaterfall([zero, inv], [], agentName, 3_000_000)
    for (const e of m.entries) {
      expect(e.endMs).toBe(e.startMs)
      expect(e.segments.every((s) => s.end >= s.start)).toBe(true)
    }
  })

  it('puts never-started runs in a not-started bucket sorted last', () => {
    const pending = makeRun({ id: 'p', status: 'queued', started_at: 0, ended_at: 0, duration_ms: 0 })
    const done = makeRun({ id: 'd', started_at: 1000, ended_at: 1001, duration_ms: 1000 })
    const m = buildWaterfall([pending, done], [], agentName, 2_000_000)
    expect(m.entries[0].runId).toBe('d')
    expect(m.entries[1].runId).toBe('p')
    expect(m.entries[1].startMs).toBeNull()
    expect(m.entries[1].segments).toEqual([])
  })

  it('extends live runs toward now', () => {
    const live = makeRun({ id: 'live', status: 'running', started_at: 1000, ended_at: 0, duration_ms: 0 })
    const now = 1_030_000
    const m = buildWaterfall([live], [], agentName, now)
    const e = m.entries[0]
    expect(e.live).toBe(true)
    expect(e.endMs).toBe(now)
    // Without metrics the runtime bar still spans start→now.
    expect(e.segments[0]).toMatchObject({ kind: 'runtime', start: 1_000_000, end: now })
  })

  it('does not treat queued runs as live (queued is never persisted on Run)', () => {
    const q = makeRun({ id: 'q', status: 'queued', started_at: 1000, ended_at: 0, duration_ms: 0 })
    const m = buildWaterfall([q], [], agentName, 2_000_000)
    const e = m.entries[0]
    expect(e.live).toBe(false)
    expect(e.endMs).toBe(e.startMs)
  })

  it('places overlapping parallel runs on one shared axis', () => {
    // Same executor, two overlapping windows — the whole point of the chart.
    const a = makeRun({ id: 'a', agent_id: 'exec', started_at: 1000, duration_ms: 10_000 })
    const b = makeRun({ id: 'b', agent_id: 'exec', started_at: 1005, duration_ms: 10_000 })
    const m = buildWaterfall([a, b], [], agentName, 2_000_000)
    const [ea, eb] = m.entries
    expect(ea.startMs).toBe(1_000_000)
    expect(eb.startMs).toBe(1_005_000)
    // Shared axis: b's start lands inside a's span.
    expect(eb.startMs!).toBeGreaterThan(ea.startMs!)
    expect(eb.startMs!).toBeLessThan(ea.endMs!)
    expect(pctOf(eb.startMs!, m.t0, m.spanMs)).toBeGreaterThan(pctOf(ea.startMs!, m.t0, m.spanMs))
    expect(pctOf(eb.startMs!, m.t0, m.spanMs)).toBeLessThan(pctOf(ea.endMs!, m.t0, m.spanMs))
  })
})

describe('buildWaterfall DAG linkage', () => {
  it('links runs to their DAG task and lists tasks without runs as pending', () => {
    const run = makeRun({ id: 'run-x', action: 'dag_task', agent_id: 'exec' })
    const graph = makeGraph([
      makeTask({ id: 't1', run_id: 'run-x', status: 'running', assigned_node: 'node-1' }),
      makeTask({ id: 't2', status: 'ready', agent_id: 'rev' }),
    ])
    const m = buildWaterfall([run], [graph], agentName, 2_000_000)
    const e = m.entries.find((x) => x.runId === 'run-x')!
    expect(e.graphId).toBe('g1')
    expect(e.taskId).toBe('t1')
    expect(e.assignedNode).toBe('node-1')
    expect(m.pending).toHaveLength(1)
    expect(m.pending[0].taskId).toBe('t2')
    expect(m.pending[0].agentName).toBe('审查者')
  })
})

describe('layoutTaskGraph', () => {
  const nodeLabel = (id: string) => (id ? `node:${id}` : '')

  it('lays out a diamond DAG with real dep edges and no duplicated converge node', () => {
    // t1,t2 → t3 → t4 ; t1 and t2 share the same executor.
    const g = makeGraph([
      makeTask({ id: 't1', agent_id: 'exec' }),
      makeTask({ id: 't2', agent_id: 'exec' }),
      makeTask({ id: 't3', agent_id: 'rev', dep_ids: ['t1', 't2'] }),
      makeTask({ id: 't4', agent_id: 'plan', dep_ids: ['t3'] }),
    ])
    const l = layoutTaskGraph(g, agentName, nodeLabel)
    expect(l.nodes).toHaveLength(4)
    expect(new Set(l.nodes.map((n) => n.key)).size).toBe(4)
    // Same executor → two distinct nodes.
    const execs = l.nodes.filter((n) => n.agentId === 'exec')
    expect(execs).toHaveLength(2)
    // Coordinator root.
    expect(l.coord.kind).toBe('coordinator')
    expect(l.coord.key).toBe('coord:g1')
    // Diamond edges: t1→t3, t2→t3, t3→t4 — converge node drawn once.
    expect(l.edges).toHaveLength(3)
    const edgePairs = l.edges.map((e) => `${e.fromKey}->${e.toKey}`).sort()
    expect(edgePairs).toEqual([
      'task:g1:t1->task:g1:t3',
      'task:g1:t2->task:g1:t3',
      'task:g1:t3->task:g1:t4',
    ])
    // Depth layering: t1/t2 same row, t3 below, t4 lowest.
    const y = (id: string) => l.nodes.find((n) => n.taskId === id)!.y
    expect(y('t1')).toBe(y('t2'))
    expect(y('t3')).toBeGreaterThan(y('t1'))
    expect(y('t4')).toBeGreaterThan(y('t3'))
    // Dispatch bus has one tick per task.
    expect(l.busTicks).toHaveLength(4)
  })

  it('ignores dep_ids pointing outside the graph', () => {
    const g = makeGraph([makeTask({ id: 't1', dep_ids: ['ghost'] })])
    const l = layoutTaskGraph(g, agentName, nodeLabel)
    expect(l.edges).toHaveLength(0)
    expect(l.nodes[0].deps).toEqual(['ghost'])
  })

  it('survives dep cycles without hanging', () => {
    const g = makeGraph([
      makeTask({ id: 't1', dep_ids: ['t2'] }),
      makeTask({ id: 't2', dep_ids: ['t1'] }),
    ])
    const l = layoutTaskGraph(g, agentName, nodeLabel)
    expect(l.nodes).toHaveLength(2)
    expect(l.edges).toHaveLength(2)
  })

  it('produces positive geometry for a single task', () => {
    const l = layoutTaskGraph(makeGraph([makeTask({ id: 'solo' })]), agentName, nodeLabel)
    expect(l.width).toBeGreaterThan(0)
    expect(l.height).toBeGreaterThan(0)
    expect(l.nodes[0].x).toBeGreaterThanOrEqual(0)
  })
})

describe('taskDurationMs', () => {
  const NOW = 1_800_000_000_000

  it('prefers duration_s when present', () => {
    const t = makeTask({ duration_s: 42, started_at: 1000, finished_at: 2000, status: 'succeeded' })
    expect(taskDurationMs(t, NOW)).toBe(42_000)
  })

  it('extends running tasks with a valid start to now', () => {
    const t = makeTask({ status: 'running', started_at: 1_799_999_900, finished_at: 0, duration_s: 0 })
    expect(taskDurationMs(t, NOW)).toBe(100_000)
  })

  it('uses finished-started for tasks that ran but lack duration_s', () => {
    const t = makeTask({ status: 'cancelled', started_at: 1000, finished_at: 1042, duration_s: 0 })
    expect(taskDurationMs(t, NOW)).toBe(42_000)
  })

  it('returns null for skipped tasks with finished_at but no started_at (no epoch bug)', () => {
    const t = makeTask({ status: 'skipped', started_at: 0, finished_at: 1_700_000_000, duration_s: 0 })
    expect(taskDurationMs(t, NOW)).toBeNull()
  })

  it('returns null for never-started and stuck tasks', () => {
    expect(taskDurationMs(makeTask({ status: 'pending' }), NOW)).toBeNull()
    expect(taskDurationMs(makeTask({ status: 'outcome_unknown', started_at: 1000, finished_at: 0 }), NOW)).toBeNull()
  })
})

describe('computeWaterfallDomain', () => {
  it('shrinks the axis to a filtered subset instead of the full history', () => {
    // Two batches far apart on the timeline.
    const old = makeRun({ id: 'old', started_at: 1000, ended_at: 1001, duration_ms: 1000, batch_id: 'b-old' })
    const recent = makeRun({ id: 'new', started_at: 10_000, ended_at: 10_001, duration_ms: 1000, batch_id: 'b-new' })
    const m = buildWaterfall([old, recent], [], agentName, 20_000_000)
    const full = computeWaterfallDomain(m.entries, 20_000_000)
    const filtered = computeWaterfallDomain(m.entries.filter((e) => e.batchId === 'b-new'), 20_000_000)
    expect(full.spanMs).toBeGreaterThan(filtered.spanMs)
    expect(filtered.t0).toBeGreaterThan(full.t0)
    // The filtered domain tightly covers the recent run.
    const e = m.entries.find((x) => x.runId === 'new')!
    expect(filtered.t0).toBeLessThanOrEqual(e.startMs!)
    expect(filtered.t1).toBeGreaterThanOrEqual(e.endMs!)
  })
})

describe('axis helpers', () => {
  it('niceStep picks a readable interval', () => {
    expect(niceStep(60_000)).toBeLessThanOrEqual(15_000)
    expect(niceStep(600_000)).toBeGreaterThanOrEqual(60_000)
  })

  it('axisTicks covers the span with aligned labels', () => {
    const ticks = axisTicks(0, 60_000)
    expect(ticks.length).toBeGreaterThanOrEqual(4)
    expect(ticks[0].pct).toBe(0)
    expect(ticks[ticks.length - 1].pct).toBeLessThanOrEqual(100)
    expect(ticks.every((t) => t.label.length > 0)).toBe(true)
  })

  it('pctOf clamps to [0,100]', () => {
    expect(pctOf(-5, 0, 100)).toBe(0)
    expect(pctOf(105, 0, 100)).toBe(100)
    expect(pctOf(50, 0, 100)).toBe(50)
  })

  it('svgText truncates by code points', () => {
    expect(svgText('short', 10)).toBe('short')
    const long = 'a'.repeat(30)
    expect([...svgText(long, 10)].length).toBe(10)
    expect(svgText(long, 10).endsWith('…')).toBe(true)
  })

  it('svgTextPx fits CJK text where a char budget would overflow', () => {
    // 30 CJK chars at 9.5px ≈ 285px — far beyond a 180px node interior.
    const cjk = '解析工作流批次中的运行指标，重建排队准备执行与交棒四个阶段的耗时区间并处理缺失数据'
    const out = svgTextPx(cjk, 180, 9.5)
    expect(out.endsWith('…')).toBe(true)
    expect([...out].length).toBeLessThan([...cjk].length)
    // …and the estimate used for the budget agrees the result fits.
    expect(out.length).toBeLessThanOrEqual([...cjk].length)
    // Short latin text passes through untouched.
    expect(svgTextPx('t-metrics · node-1 · write', 180, 9)).toBe('t-metrics · node-1 · write')
  })

  it('extractIntegrationNote and graphStatusMeta highlight blocked_parent integration stops', () => {
    const summary = '- [t1] exec (succeeded): ok\n\n集成：父工作区未更新 —— parent workspace has uncommitted changes'
    expect(extractIntegrationNote(summary)).toBe(
      '集成：父工作区未更新 —— parent workspace has uncommitted changes',
    )
    const graph: TaskGraph = {
      id: 'g-blocked',
      thread_id: 'th-1',
      coordinator_agent_id: 'plan',
      status: 'failed',
      summary,
      created_at: 1,
      updated_at: 2,
      aggregated_at: 2,
      tasks: [
        makeTask({
          id: 't1',
          graph_id: 'g-blocked',
          access: 'write',
          goal: 'fix',
          status: 'succeeded',
          result: 'ok',
          run_id: 'run-1',
          assigned_node: 'node-1',
          base_sha: 'aaa',
          task_branch: 'dag-1',
          result_sha: 'bbb',
          integration_status: 'blocked_parent',
          started_at: 1,
          finished_at: 2,
          duration_s: 1,
        }),
      ],
    }
    expect(graphStatusMeta(graph)).toEqual({ label: '集成未合入', tone: 'amber' })
    const layout = layoutTaskGraph(graph, agentName, (id) => id)
    expect(layout.coord.meta).toEqual({ label: '集成未合入', tone: 'amber' })
    expect(layout.coord.goal).toBe('集成：父工作区未更新 —— parent workspace has uncommitted changes')
    expect(layout.coord.error).toBe('集成：父工作区未更新 —— parent workspace has uncommitted changes')
  })
})
