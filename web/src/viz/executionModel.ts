import type { DagTask, Run, TaskGraph } from '../types'

// executionModel.ts — pure data transforms for the Workbench execution
// visualizations (waterfall timeline + DAG assignment tree). Everything
// here is deterministic and unit-testable; components only render.

export type VizTone = 'sky' | 'indigo' | 'emerald' | 'amber' | 'red' | 'neutral'

export interface VizMeta {
  label: string
  tone: VizTone
}

const RUN_STATUS: Record<string, VizMeta> = {
  done: { label: '完成', tone: 'emerald' },
  succeeded: { label: '完成', tone: 'emerald' },
  running: { label: '运行中', tone: 'sky' },
  queued: { label: '排队中', tone: 'neutral' },
  waiting_approval: { label: '等待审批', tone: 'amber' },
  cancelled: { label: '已取消', tone: 'neutral' },
  interrupted: { label: '已中断', tone: 'amber' },
  outcome_unknown: { label: '结果未知', tone: 'amber' },
  awaiting_human: { label: '待人工', tone: 'amber' },
  confirmed_done: { label: '已确认', tone: 'emerald' },
  retried: { label: '已重试', tone: 'neutral' },
  failed: { label: '失败', tone: 'red' },
  timeout: { label: '超时', tone: 'amber' },
  error: { label: '异常', tone: 'red' },
  pending: { label: '等待', tone: 'neutral' },
  ready: { label: '就绪', tone: 'sky' },
  assigned: { label: '已分配', tone: 'sky' },
  skipped: { label: '已跳过', tone: 'amber' },
  success: { label: '通过', tone: 'emerald' },
  active: { label: '执行中', tone: 'indigo' },
}

export function vizStatusMeta(status: string): VizMeta {
  return RUN_STATUS[status] || { label: status || '未知', tone: 'neutral' }
}

/** extractIntegrationNote pulls the first `集成：...` status line from a graph summary. */
export function extractIntegrationNote(summary: string): string {
  if (!summary) return ''
  for (const raw of summary.split('\n')) {
    const line = raw.trim()
    if (line.startsWith('集成：')) {
      return line
    }
  }
  return ''
}

/**
 * graphStatusMeta distinguishes a graph whose tasks all succeeded but stopped
 * during integration from a graph with failed subtasks.
 */
export function graphStatusMeta(graph: TaskGraph): VizMeta {
  const tasks = graph.tasks || []
  if (graph.status === 'failed' && tasks.length > 0 && tasks.every((t) => t.status === 'succeeded')) {
    const writeTasks = tasks.filter((t) => t.access === 'write')
    const hasHardFailure = writeTasks.some(
      (t) =>
        t.integration_status === 'conflict' ||
        t.integration_status === 'verify_failed' ||
        t.integration_status === 'failed' ||
        t.integration_status === 'commit_failed',
    )
    const hasBlockedParent = writeTasks.some((t) => t.integration_status === 'blocked_parent')
    if (hasBlockedParent && !hasHardFailure) {
      return { label: '集成未合入', tone: 'amber' }
    }
    return { label: '集成失败', tone: 'red' }
  }
  return vizStatusMeta(
    graph.status === 'active'
      ? 'active'
      : graph.status === 'done'
        ? 'done'
        : graph.status === 'failed'
          ? 'failed'
          : graph.status,
  )
}

// LIVE_RUN_STATUSES keep extending their bar toward "now" while polling
// refreshes the run list. Runs are only ever persisted as "running" or
// "waiting_approval" mid-flight; "queued" is never written to Run records.
export const LIVE_RUN_STATUSES = new Set(['running', 'waiting_approval'])

// ---------------------------------------------------------------------------
// Waterfall
// ---------------------------------------------------------------------------

export type StageKind = 'queue' | 'prepare' | 'runtime' | 'handoff'

export interface StageSeg {
  kind: StageKind
  start: number // absolute ms on the shared axis
  end: number
}

export interface WaterfallEntry {
  key: string // 'run:' + run.id
  runId: string
  agentId: string
  agentName: string
  status: string
  meta: VizMeta
  /** Absolute ms of the run record creation; null when the run never started. */
  startMs: number | null
  /** Absolute ms end; for live runs this is the build-time "now". */
  endMs: number | null
  live: boolean
  hasMetrics: boolean
  /** Reconstructed stage segments on the shared axis (may extend before startMs). */
  segments: StageSeg[]
  /** Offset inside the runtime stage of the first text event; null when unseen. */
  firstEventMs: number | null
  /** Subset of runtime — annotation only, never a bar segment. */
  approvalWaitMs: number
  /** Stage durations in ms (0 when metrics are missing). */
  queueMs: number
  prepareMs: number
  handoffMs: number
  durationMs: number
  batchId: string
  isRepair: boolean
  action: string
  error: string
  startedAtSec: number
  endedAtSec: number
  // DAG linkage when this run belongs to a task graph.
  graphId: string
  taskId: string
  taskGoal: string
  assignedNode: string
  access: string
}

export interface PendingTask {
  key: string // 'task:' + graphId + ':' + taskId
  graphId: string
  taskId: string
  agentName: string
  goal: string
  status: string
  meta: VizMeta
  nodeId: string
  durationMs: number | null
  error: string
  runId: string
}

export interface WaterfallDomain {
  t0: number
  t1: number
  spanMs: number
}

/**
 * computeWaterfallDomain derives the shared axis bounds from a set of
 * entries — used both for the full model and for filtered subsets so the
 * axis shrinks to the visible range instead of staying anchored to hidden
 * history.
 */
export function computeWaterfallDomain(entries: WaterfallEntry[], nowMs: number): WaterfallDomain {
  let t0 = Number.POSITIVE_INFINITY
  let t1 = Number.NEGATIVE_INFINITY
  for (const e of entries) {
    for (const s of e.segments) {
      if (s.start < t0) t0 = s.start
      if (s.end > t1) t1 = s.end
    }
    if (e.startMs != null && e.startMs < t0) t0 = e.startMs
    if (e.endMs != null && e.endMs > t1) t1 = e.endMs
  }
  if (!Number.isFinite(t0) || !Number.isFinite(t1)) {
    t0 = nowMs - 60_000
    t1 = nowMs
  }
  if (t1 <= t0) t1 = t0 + 1000
  const pad = Math.max(500, (t1 - t0) * 0.02)
  t0 -= pad
  t1 += pad
  return { t0, t1, spanMs: t1 - t0 }
}

export interface WaterfallModel {
  entries: WaterfallEntry[]
  pending: PendingTask[]
  t0: number
  t1: number
  spanMs: number
}

interface TaskLink {
  graphId: string
  task: DagTask
}

function taskLinkIndex(graphs: TaskGraph[]): Map<string, TaskLink> {
  const m = new Map<string, TaskLink>()
  for (const g of graphs) {
    for (const t of g.tasks || []) {
      if (t.run_id) m.set(t.run_id, { graphId: g.id, task: t })
    }
  }
  return m
}

function num(v: unknown): number {
  const n = Number(v)
  return Number.isFinite(n) && n > 0 ? n : 0
}

/** Statuses where a DAG task is actively executing (elapsed grows to now). */
const LIVE_DAG_TASK_STATUS = new Set(['running'])

/**
 * taskDurationMs computes a DAG task's elapsed time in ms, or null when no
 * honest duration exists:
 *   - duration_s > 0 wins (authoritative, written at finish);
 *   - finished_at > started_at > 0 gives the real span (covers cancelled/
 *     interrupted tasks that did run);
 *   - status 'running' with a valid started_at extends to nowMs;
 *   - everything else (never started, skipped with finished_at but no
 *     started_at, stuck states) returns null → render as "—".
 * The started_at=0 && finished_at>0 case must NOT produce an epoch-sized
 * duration.
 */
export function taskDurationMs(t: DagTask, nowMs: number): number | null {
  const durS = num(t.duration_s)
  if (durS > 0) return durS * 1000
  const startedMs = t.started_at > 0 ? t.started_at * 1000 : 0
  const finishedMs = t.finished_at > 0 ? t.finished_at * 1000 : 0
  if (startedMs > 0 && finishedMs > startedMs) return finishedMs - startedMs
  if (LIVE_DAG_TASK_STATUS.has(t.status) && startedMs > 0) {
    return Math.max(0, nowMs - startedMs)
  }
  return null
}

/** True when any DAG task is mid-flight with a valid start — the tree's live
 *  durations need the same 1s tick as live waterfall runs, even when the
 *  task's run record hasn't been loaded into `runs` yet. */
export function hasLiveDagTask(graphs: TaskGraph[]): boolean {
  return (graphs || []).some((g) =>
    (g.tasks || []).some((t) => LIVE_DAG_TASK_STATUS.has(t.status) && t.started_at > 0),
  )
}

/**
 * buildWaterfall converts run records (+ DAG graphs for linkage and pending
 * tasks) into timeline entries on one shared millisecond axis.
 *
 * Timing model (see scheduler): run.started_at is second-precision and marks
 * run-record creation ≈ RunTurn start; duration_ms == metrics.runtime_ms is
 * the precise runtime length. queue_ms and prepare_ms are reconstructed
 * BEFORE startMs, handoff_ms AFTER it. approval_wait_ms is a subset of
 * runtime and is surfaced as an annotation, never a segment.
 */
export function buildWaterfall(
  runs: Run[],
  graphs: TaskGraph[],
  agentName: (id: string) => string,
  nowMs: number,
): WaterfallModel {
  const linkByRun = taskLinkIndex(graphs)
  const entries: WaterfallEntry[] = []
  const pending: PendingTask[] = []

  for (const g of graphs) {
    for (const t of g.tasks || []) {
      if (t.run_id) continue
      pending.push({
        key: `task:${g.id}:${t.id}`,
        graphId: g.id,
        taskId: t.id,
        agentName: agentName(t.agent_id) || t.agent_name || t.agent_id,
        goal: t.goal,
        status: t.status,
        meta: vizStatusMeta(t.status),
        nodeId: t.assigned_node,
        durationMs: taskDurationMs(t, nowMs),
        error: t.error,
        runId: t.run_id,
      })
    }
  }

  for (const r of runs) {
    const link = linkByRun.get(r.id)
    const task = link?.task
    const status = r.status || ''
    const meta = vizStatusMeta(status)
    const live = LIVE_RUN_STATUSES.has(status) && r.started_at > 0
    const startMs = r.started_at > 0 ? r.started_at * 1000 : null

    const m = r.metrics
    const hasMetrics = m != null
    const durationMs = num(r.duration_ms)
    let endMs: number | null = null
    if (startMs != null) {
      if (live) {
        endMs = nowMs
      } else if (durationMs > 0) {
        endMs = startMs + durationMs
      } else if (r.ended_at > r.started_at) {
        endMs = r.ended_at * 1000
      } else {
        endMs = startMs
      }
      if (endMs < startMs) endMs = startMs
    }

    const segments: StageSeg[] = []
    let firstEventMs: number | null = null
    let approvalWaitMs = 0
    let queueMs = 0
    let prepareMs = 0
    let handoffMs = 0
    if (startMs != null && endMs != null) {
      const runDur = Math.max(endMs - startMs, durationMs)
      const rtEnd = startMs + runDur
      if (hasMetrics) {
        queueMs = num(m.queue_ms)
        prepareMs = num(m.prepare_ms)
        handoffMs = num(m.handoff_ms)
        // queue → prepare → runtime → handoff, contiguous by construction.
        if (queueMs > 0) {
          segments.push({ kind: 'queue', start: startMs - prepareMs - queueMs, end: startMs - prepareMs })
        }
        if (prepareMs > 0) {
          segments.push({ kind: 'prepare', start: startMs - prepareMs, end: startMs })
        }
        // queueMs/prepareMs/handoffMs were captured above for the detail panel.
        segments.push({ kind: 'runtime', start: startMs, end: rtEnd })
        if (handoffMs > 0) {
          segments.push({ kind: 'handoff', start: rtEnd, end: rtEnd + handoffMs })
        }
        // first_event_seen distinguishes a measured 0ms from "never seen" —
        // keep the real zero instead of dropping it.
        if (m.first_event_seen) {
          const fe = Number(m.first_event_ms)
          if (Number.isFinite(fe) && fe >= 0 && fe <= runDur) firstEventMs = fe
        }
        approvalWaitMs = num(m.approval_wait_ms)
      } else {
        segments.push({ kind: 'runtime', start: startMs, end: endMs })
      }
    }

    entries.push({
      key: `run:${r.id}`,
      runId: r.id,
      agentId: r.agent_id,
      agentName: agentName(r.agent_id) || r.agent_id,
      status,
      meta,
      startMs,
      endMs,
      live,
      hasMetrics,
      segments,
      firstEventMs,
      approvalWaitMs,
      queueMs,
      prepareMs,
      handoffMs,
      durationMs,
      batchId: r.batch_id || '',
      isRepair: r.is_repair,
      action: r.action || '',
      error: r.error_msg || '',
      startedAtSec: r.started_at,
      endedAtSec: r.ended_at,
      graphId: link?.graphId || '',
      taskId: task?.id || '',
      taskGoal: task?.goal || '',
      assignedNode: task?.assigned_node || '',
      access: task?.access || '',
    })
  }

  entries.sort((a, b) => {
    const sa = a.startMs ?? Number.POSITIVE_INFINITY
    const sb = b.startMs ?? Number.POSITIVE_INFINITY
    if (sa !== sb) return sa - sb
    return a.runId.localeCompare(b.runId)
  })

  const domain = computeWaterfallDomain(entries, nowMs)
  return { entries, pending, ...domain }
}

// ---------------------------------------------------------------------------
// Axis helpers
// ---------------------------------------------------------------------------

/** niceStep picks a round tick interval so ~6-8 labels fit the span. */
export function niceStep(spanMs: number): number {
  const target = spanMs / 7
  const steps = [500, 1000, 2000, 5000, 10_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000]
  for (const s of steps) if (s >= target) return s
  return 900_000
}

export interface AxisTick {
  pos: number // absolute ms
  pct: number // 0..100
  label: string
  align: 'start' | 'center' | 'end'
}

export function axisTicks(t0: number, t1: number): AxisTick[] {
  let step = niceStep(t1 - t0)
  // Hard cap on tick count — degenerate spans (e.g. a live run anchored to a
  // bogus old timestamp) must not allocate millions of labels.
  while ((t1 - t0) / step > 48 && step < Number.MAX_SAFE_INTEGER / 2) step *= 2
  const first = Math.ceil(t0 / step) * step
  const ticks: AxisTick[] = []
  for (let p = first; p <= t1; p += step) {
    ticks.push({
      pos: p,
      pct: ((p - t0) / (t1 - t0)) * 100,
      label: fmtAxisMs(p - t0),
      align: p === first ? 'start' : p >= t1 - step / 2 ? 'end' : 'center',
    })
  }
  return ticks
}

export function pctOf(ms: number, t0: number, span: number): number {
  if (span <= 0) return 0
  return Math.min(100, Math.max(0, ((ms - t0) / span) * 100))
}

export function fmtAxisMs(ms: number): string {
  if (ms < 1000) return `${Math.round(ms)}ms`
  const sec = ms / 1000
  if (sec < 60) return `${sec.toFixed(sec < 10 ? 1 : 0)}s`
  const m = Math.floor(sec / 60)
  const s = Math.round(sec % 60)
  return s === 0 ? `${m}m` : `${m}m${s}s`
}

// ---------------------------------------------------------------------------
// Assignment tree layout
// ---------------------------------------------------------------------------

export const TREE_NODE_W = 208
export const TREE_NODE_H = 84
export const TREE_GAP_X = 40
export const TREE_GAP_Y = 78
export const TREE_COORD_W = 232
export const TREE_COORD_H = 74
export const TREE_TOP = 10
export const TREE_BUS_X = 16
export const TREE_LEFT_PAD = TREE_BUS_X + 14

export interface TreeNode {
  key: string // 'coord' or 'task:<graphId>:<taskId>'
  kind: 'coordinator' | 'task'
  graphId: string
  taskId: string
  runId: string
  agentId: string
  title: string
  subtitle: string
  goal: string
  status: string
  meta: VizMeta
  /** Elapsed ms, or null when no honest duration exists (not started /
   *  skipped before start / unknown outcome). */
  durationMs: number | null
  nodeId: string
  access: string
  error: string
  result: string
  deps: string[]
  x: number
  y: number
  w: number
  h: number
}

export interface TreeEdge {
  fromKey: string
  toKey: string
  kind: 'dep' // dispatch is rendered as the coordinator bus, not edges
}

export interface GraphLayout {
  width: number
  height: number
  coord: TreeNode
  nodes: TreeNode[]
  edges: TreeEdge[]
  /** Dispatch-bus tick targets: each task's left edge at row mid-height. */
  busTicks: Array<{ x: number; y: number }>
  /** y where the horizontal dispatch bus sits (just under the coordinator). */
  busY: number
}

function taskDepth(task: DagTask, byID: Map<string, DagTask>, memo: Map<string, number>, visiting: Set<string>): number {
  const hit = memo.get(task.id)
  if (hit !== undefined) return hit
  if (visiting.has(task.id)) return 0 // defensive: dep cycles are rejected upstream
  visiting.add(task.id)
  let d = 0
  for (const dep of task.dep_ids || []) {
    const p = byID.get(dep)
    if (!p) continue
    const pd = taskDepth(p, byID, memo, visiting) + 1
    if (pd > d) d = pd
  }
  visiting.delete(task.id)
  memo.set(task.id, d)
  return d
}

/**
 * layoutTaskGraph computes a layered left-to-right… top-to-bottom layout:
 * the coordinator sits on top, tasks are grouped by dependency depth
 * (longest path over dep_ids), and dep edges are drawn between real
 * dependency pairs only — never inferred from timing. Dispatch from the
 * coordinator is conveyed by a bus rail, kept visually distinct.
 */
export function layoutTaskGraph(
  graph: TaskGraph,
  agentName: (id: string) => string,
  nodeLabel: (id: string) => string,
  nowMs: number = Date.now(),
): GraphLayout {
  const tasks = graph.tasks || []
  const byID = new Map(tasks.map((t) => [t.id, t]))
  const memo = new Map<string, number>()
  const visiting = new Set<string>()

  const layers = new Map<number, DagTask[]>()
  for (const t of tasks) {
    const d = taskDepth(t, byID, memo, visiting)
    const arr = layers.get(d) || []
    arr.push(t)
    layers.set(d, arr)
  }
  for (const arr of layers.values()) arr.sort((a, b) => a.id.localeCompare(b.id))
  const depths = [...layers.keys()].sort((a, b) => a - b)
  const maxDepth = depths.length ? depths[depths.length - 1] : 0

  const layerWidth = (n: number) => (n > 0 ? n * TREE_NODE_W + (n - 1) * TREE_GAP_X : 0)
  const widest = Math.max(0, ...[...layers.values()].map((l) => layerWidth(l.length)))
  const width = Math.max(
    TREE_COORD_W + TREE_LEFT_PAD + 16,
    widest + TREE_LEFT_PAD + 16,
    420,
  )
  const usable = width - TREE_LEFT_PAD - 8
  const firstTaskY = TREE_TOP + TREE_COORD_H + 64
  const height = firstTaskY + (maxDepth + 1) * (TREE_NODE_H + TREE_GAP_Y) - TREE_GAP_Y + 14

  const integrationNote = graph.status === 'failed' ? extractIntegrationNote(graph.summary || '') : ''
  const coord: TreeNode = {
    key: `coord:${graph.id}`,
    kind: 'coordinator',
    graphId: graph.id,
    taskId: '',
    runId: '',
    agentId: graph.coordinator_agent_id,
    title: agentName(graph.coordinator_agent_id) || graph.coordinator_agent_id,
    subtitle: '协调派发',
    goal: integrationNote || graph.summary || '',
    status: graph.status,
    meta: graphStatusMeta(graph),
    durationMs: null,
    nodeId: '',
    access: '',
    error: integrationNote,
    result: '',
    deps: [],
    x: (width - TREE_COORD_W) / 2,
    y: TREE_TOP,
    w: TREE_COORD_W,
    h: TREE_COORD_H,
  }

  const nodes: TreeNode[] = []
  const busTicks: Array<{ x: number; y: number }> = []
  for (const d of depths) {
    const list = layers.get(d) || []
    const lw = layerWidth(list.length)
    const x0 = TREE_LEFT_PAD + Math.max(0, (usable - lw) / 2)
    list.forEach((t, i) => {
      const x = x0 + i * (TREE_NODE_W + TREE_GAP_X)
      const y = firstTaskY + d * (TREE_NODE_H + TREE_GAP_Y)
      busTicks.push({ x, y: y + TREE_NODE_H / 2 })
      nodes.push({
        key: `task:${graph.id}:${t.id}`,
        kind: 'task',
        graphId: graph.id,
        taskId: t.id,
        runId: t.run_id,
        agentId: t.agent_id,
        title: agentName(t.agent_id) || t.agent_name || t.agent_id,
        subtitle: t.id,
        goal: t.goal,
        status: t.status,
        meta: vizStatusMeta(t.status),
        durationMs: taskDurationMs(t, nowMs),
        nodeId: nodeLabel(t.assigned_node),
        access: t.access,
        error: t.error,
        result: t.result,
        deps: [...(t.dep_ids || [])],
        x,
        y,
        w: TREE_NODE_W,
        h: TREE_NODE_H,
      })
    })
  }

  const edges: TreeEdge[] = []
  for (const n of nodes) {
    for (const dep of n.deps) {
      if (byID.has(dep)) {
        edges.push({ fromKey: `task:${graph.id}:${dep}`, toKey: n.key, kind: 'dep' })
      }
    }
  }

  const busY = TREE_TOP + TREE_COORD_H + 10
  return { width, height, coord, nodes, edges, busTicks, busY }
}

/** svgText truncates to n code points for fixed-width SVG labels. */
export function svgText(s: string, n: number): string {
  const chars = [...(s || '')]
  return chars.length <= n ? s : chars.slice(0, Math.max(1, n - 1)).join('') + '…'
}

/** Advance-width estimate for SVG <text> (no DOM measurement available in
 *  SSR/tests): CJK/full-width glyphs ≈ 1em, latin/digits ≈ 0.56em,
 *  spaces and narrow punctuation ≈ 0.35em. Deliberately conservative. */
function estTextWidth(s: string, fontSize: number): number {
  let w = 0
  for (const ch of s) {
    const cp = ch.codePointAt(0) || 0
    if (cp >= 0x2e80 || ch === '…') w += fontSize
    else if (ch === ' ' || ch === '·') w += fontSize * 0.35
    else w += fontSize * 0.56
  }
  return w
}

/** Truncate s so its estimated rendered width fits maxPx at fontSize,
 *  appending '…' when cut. Use for fixed-width SVG boxes where a raw
 *  character budget would overflow on CJK text. */
export function svgTextPx(s: string, maxPx: number, fontSize: number): string {
  const str = s || ''
  if (estTextWidth(str, fontSize) <= maxPx) return str
  const chars = [...str]
  let lo = 0
  let hi = chars.length
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1
    if (estTextWidth(chars.slice(0, mid).join('') + '…', fontSize) <= maxPx) lo = mid
    else hi = mid - 1
  }
  return chars.slice(0, lo).join('') + '…'
}
