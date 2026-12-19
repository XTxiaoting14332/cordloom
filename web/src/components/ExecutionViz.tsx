import { useCallback, useEffect, useId, useMemo, useRef, useState } from 'react'
import { ChevronDown, ListTree, Workflow } from 'lucide-react'
import type { Agent, Run, TaskGraph, ThreadBatchWithStats } from '../types'
import { fmtDuration, fmtTime } from '../utils'
import {
  axisTicks,
  buildWaterfall,
  computeWaterfallDomain,
  extractIntegrationNote,
  graphStatusMeta,
  hasLiveDagTask,
  layoutTaskGraph,
  pctOf,
  svgTextPx,
  taskDurationMs,
  TREE_BUS_X,
  vizStatusMeta,
  type PendingTask,
  type TreeNode,
  type VizTone,
  type WaterfallEntry,
} from '../viz/executionModel'

// ExecutionViz — collapsible "执行可视化" panel for the Workbench runs tab.
// Two views over real Run/RunMetrics/TaskGraph data: a shared-axis duration
// waterfall and a DAG assignment tree. Pure transforms live in
// src/viz/executionModel.ts; this file only renders and holds view state.

export interface ExecutionVizProps {
  runs: Run[]
  batches: ThreadBatchWithStats[]
  graphs: TaskGraph[]
  agents: Agent[]
  nodeLabel: (id: string) => string
  /** Fetches a run's log tail for inline display in the detail panel.
   *  Works for runs that aren't in the loaded run list (e.g. older DAG
   *  task runs); resolves to the log text, empty string when none exists. */
  fetchRunLog?: (runId: string) => Promise<string>
  hasMoreRuns?: boolean
  loading?: boolean
  /** Initial view mode (defaults to the waterfall). */
  defaultView?: ViewMode
  /** Changes when the underlying thread changes — clears selection/filter. */
  resetKey?: string
}

type ViewMode = 'waterfall' | 'tree'

const DEFAULT_FILTER = 'recent:15'

const STAGE_LABEL: Record<string, string> = {
  queue: '排队',
  prepare: '准备',
  runtime: '执行',
  handoff: '交棒',
}

const TONE_TEXT: Record<VizTone, string> = {
  emerald: 'text-emerald-600 dark:text-emerald-400',
  sky: 'text-sky-600 dark:text-sky-400',
  indigo: 'text-indigo-600 dark:text-indigo-400',
  amber: 'text-amber-600 dark:text-amber-400',
  red: 'text-rose-600 dark:text-rose-400',
  neutral: 'text-slate-500 dark:text-[#A3ADB9]',
}

const TONE_DOT: Record<VizTone, string> = {
  emerald: 'bg-emerald-500',
  sky: 'bg-sky-500',
  indigo: 'bg-indigo-500',
  amber: 'bg-amber-500',
  red: 'bg-rose-500',
  neutral: 'bg-slate-400',
}

const TONE_BAR: Record<VizTone, string> = {
  emerald: 'bg-emerald-400/90 dark:bg-emerald-500/75',
  sky: 'bg-sky-400/90 dark:bg-sky-500/75',
  indigo: 'bg-indigo-400/90 dark:bg-indigo-500/75',
  amber: 'bg-amber-400/90 dark:bg-amber-500/75',
  red: 'bg-rose-400/90 dark:bg-rose-500/75',
  neutral: 'bg-slate-300/90 dark:bg-slate-500/75',
}

const STAGE_BAR: Record<string, string> = {
  queue: 'bg-[#B6C2D2] dark:bg-slate-500/70',
  prepare: 'bg-[#7DD3FC] dark:bg-sky-400/70',
  handoff: 'bg-[#C4B5FD] dark:bg-violet-400/60',
}

export function ExecutionViz({
  runs,
  batches,
  graphs,
  agents,
  nodeLabel,
  fetchRunLog,
  hasMoreRuns,
  loading,
  defaultView,
  resetKey,
}: ExecutionVizProps) {
  const [view, setView] = useState<ViewMode>(defaultView ?? 'waterfall')
  const [filter, setFilter] = useState(DEFAULT_FILTER)
  const [treeScope, setTreeScope] = useState('latest')
  const [collapsed, setCollapsed] = useState(false)
  const [selected, setSelected] = useState<string | null>(null)
  const [nowMs, setNowMs] = useState(() => Date.now())

  // Thread switch: drop selection and filter so no stale keys leak across
  // threads (view mode and collapse preference are kept intentionally).
  useEffect(() => {
    setSelected(null)
    setFilter(DEFAULT_FILTER)
    setTreeScope('latest')
  }, [resetKey])

  const agentMap = useMemo(() => new Map(agents.map((a) => [a.id, a])), [agents])
  const agentName = useCallback((id: string) => agentMap.get(id)?.name || '', [agentMap])

  const model = useMemo(
    () => buildWaterfall(runs, graphs, agentName, nowMs),
    [runs, graphs, agentName, nowMs],
  )

  const hasLive = useMemo(
    () =>
      model.entries.some((e) => e.live && e.startMs != null) ||
      hasLiveDagTask(graphs),
    [model, graphs],
  )
  useEffect(() => {
    if (!hasLive) return
    const t = setInterval(() => setNowMs(Date.now()), 1000)
    return () => clearInterval(t)
  }, [hasLive])

  // Filter: 'recent:N' = newest N entries; '' = all; 'batch:<id>'; 'graph:<id>'.
  const { entries, pending } = useMemo(() => {
    if (filter.startsWith('recent:')) {
      const limit = Number(filter.slice(7))
      const entries =
        limit > 0 && model.entries.length > limit
          ? model.entries.slice(-limit)
          : model.entries
      return { entries, pending: model.pending }
    }
    if (filter === '') return { entries: model.entries, pending: model.pending }
    if (filter.startsWith('batch:')) {
      const bid = filter.slice(6)
      return { entries: model.entries.filter((e) => e.batchId === bid), pending: [] as PendingTask[] }
    }
    if (filter.startsWith('graph:')) {
      const gid = filter.slice(6)
      return {
        entries: model.entries.filter((e) => e.graphId === gid),
        pending: model.pending.filter((p) => p.graphId === gid),
      }
    }
    return { entries: model.entries, pending: model.pending }
  }, [model, filter])

  // Tree view defaults to the active graph (or newest graph) instead of
  // stacking every historical DAG vertically.
  const treeGraphs = useMemo(() => {
    if (graphs.length === 0) return []
    const fallback = graphs.find((g) => g.status === 'active') ?? graphs[0]
    if (treeScope === 'all') return graphs
    if (treeScope.startsWith('graph:')) {
      const gid = treeScope.slice(6)
      const hit = graphs.find((g) => g.id === gid)
      return hit ? [hit] : [fallback]
    }
    if (filter.startsWith('graph:')) {
      const gid = filter.slice(6)
      const hit = graphs.find((g) => g.id === gid)
      if (hit) return [hit]
    }
    return [fallback]
  }, [graphs, treeScope, filter])

  const treeOptions = useMemo(() => {
    const opts: Array<{ value: string; label: string }> = [
      { value: 'latest', label: '最新任务图' },
      { value: 'all', label: `全部任务图（共 ${graphs.length} 张）` },
    ]
    for (const g of graphs) {
      opts.push({ value: `graph:${g.id}`, label: `${g.id} · ${graphStatusMeta(g).label}` })
    }
    return opts
  }, [graphs])

  const filterOptions = useMemo(() => {
    const opts: Array<{ value: string; label: string }> = [
      { value: 'recent:15', label: '最近 15 条' },
      { value: 'recent:30', label: '最近 30 条' },
      { value: '', label: '全部记录' },
    ]
    for (const b of batches) {
      opts.push({ value: `batch:${b.id}`, label: `批次 ${b.goal || b.id.slice(0, 8)}` })
    }
    for (const g of graphs) {
      opts.push({ value: `graph:${g.id}`, label: `任务图 ${g.id}` })
    }
    return opts
  }, [batches, graphs])

  const select = useCallback((key: string) => {
    setSelected((cur) => (cur === key ? null : key))
  }, [])

  return (
    <section className="stripe-card mb-4 overflow-hidden" data-testid="execution-viz">
      <header className="flex flex-wrap items-center gap-2 border-b border-[#E3E8EE] px-4 py-2.5 dark:border-[#323946]/60">
        <Workflow className="h-4 w-4 text-[#5469D4]" />
        <h3 className="text-sm font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">执行可视化</h3>
        <div className="ml-auto flex flex-wrap items-center justify-end gap-2">
          <div className="flex rounded-lg border border-[#E3E8EE] p-0.5 dark:border-[#323946]">
            {(
              [
                { id: 'waterfall' as ViewMode, label: '耗时瀑布', icon: Workflow },
                { id: 'tree' as ViewMode, label: '分配树', icon: ListTree },
              ] as const
            ).map((t) => (
              <button
                key={t.id}
                type="button"
                onClick={() => setView(t.id)}
                className={`flex items-center gap-1 rounded-md px-2.5 py-1 text-[11px] font-medium transition-colors ${
                  view === t.id
                    ? 'bg-[#5469D4] text-white'
                    : 'text-slate-500 hover:bg-slate-100 dark:text-[#A3ADB9] dark:hover:bg-[#1A1E25]'
                }`}
              >
                <t.icon className="h-3 w-3" />
                {t.label}
              </button>
            ))}
          </div>
          {view === 'waterfall' && (
            <select
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
              className="max-w-[9rem] truncate rounded-lg border border-[#E3E8EE] bg-white px-2 py-1 text-[11px] text-slate-600 outline-none dark:border-[#323946] dark:bg-[#1A1E25] dark:text-[#A3ADB9] sm:max-w-[18rem]"
              aria-label="可视化筛选"
            >
              {filterOptions.map((o) => (
                <option key={o.value} value={o.value}>
                  {o.label}
                </option>
              ))}
            </select>
          )}
          {view === 'tree' && graphs.length > 1 && (
            <select
              value={treeScope}
              onChange={(e) => setTreeScope(e.target.value)}
              className="max-w-[9rem] truncate rounded-lg border border-[#E3E8EE] bg-white px-2 py-1 text-[11px] text-slate-600 outline-none dark:border-[#323946] dark:bg-[#1A1E25] dark:text-[#A3ADB9] sm:max-w-[18rem]"
              aria-label="任务图筛选"
            >
              {treeOptions.map((o) => (
                <option key={o.value} value={o.value}>
                  {o.label}
                </option>
              ))}
            </select>
          )}
          <button
            type="button"
            onClick={() => setCollapsed((c) => !c)}
            className="rounded-lg p-1 text-slate-400 hover:bg-slate-100 hover:text-slate-600 dark:hover:bg-[#1A1E25]"
            aria-label={collapsed ? '展开执行可视化' : '折叠执行可视化'}
          >
            <ChevronDown className={`h-4 w-4 transition-transform ${collapsed ? '' : 'rotate-180'}`} />
          </button>
        </div>
      </header>
      {!collapsed && (
        <div className="p-4">
          {view === 'waterfall' ? (
            <WaterfallView
              model={model}
              entries={entries}
              pending={pending}
              filter={filter}
              selected={selected}
              onSelect={select}
              fetchRunLog={fetchRunLog}
              graphs={graphs}
              agentName={agentName}
              nodeLabel={nodeLabel}
              nowMs={nowMs}
              hasMoreRuns={hasMoreRuns}
              loading={loading}
            />
          ) : (
            <TreeView
              graphs={treeGraphs}
              agentName={agentName}
              nodeLabel={nodeLabel}
              selected={selected}
              onSelect={select}
              fetchRunLog={fetchRunLog}
              nowMs={nowMs}
            />
          )}
        </div>
      )}
    </section>
  )
}

// ---------------------------------------------------------------------------
// Waterfall view
// ---------------------------------------------------------------------------

function WaterfallView({
  model,
  entries,
  pending,
  filter,
  selected,
  onSelect,
  fetchRunLog,
  graphs,
  agentName,
  nodeLabel,
  nowMs,
  hasMoreRuns,
  loading,
}: {
  model: ReturnType<typeof buildWaterfall>
  entries: WaterfallEntry[]
  pending: PendingTask[]
  filter: string
  selected: string | null
  onSelect: (key: string) => void
  fetchRunLog?: (runId: string) => Promise<string>
  graphs: TaskGraph[]
  agentName: (id: string) => string
  nodeLabel: (id: string) => string
  nowMs: number
  hasMoreRuns?: boolean
  loading?: boolean
}) {
  // Axis domain is recomputed over the *filtered* entries so batch/graph
  // selection actually zooms the timeline instead of hiding rows only.
  const domain = useMemo(() => computeWaterfallDomain(entries, model.t1), [entries, model.t1])
  const { t0, t1 } = domain
  const span = domain.spanMs
  const ticks = axisTicks(t0, t1)
  const started = entries.filter((e) => e.startMs != null)
  const notStarted = entries.filter((e) => e.startMs == null)

  return (
    <div data-testid="waterfall-view">
      {/* Legend */}
      <div className="mb-2 flex flex-wrap items-center gap-x-3 gap-y-1 text-[10px] text-slate-500 dark:text-[#A3ADB9]">
        <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm bg-[#B6C2D2] dark:bg-slate-500/70" />排队</span>
        <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm bg-[#7DD3FC] dark:bg-sky-400/70" />会话准备</span>
        <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm bg-emerald-400 dark:bg-emerald-500/75" />执行(按状态着色)</span>
        <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 rounded-sm bg-[#C4B5FD] dark:bg-violet-400/60" />交棒</span>
        <span className="flex items-center gap-1"><i className="inline-block h-2 w-2 bg-sky-500" style={{ clipPath: 'polygon(50% 0,100% 100%,0 100%)' }} />首事件</span>
        <span className="text-slate-400">审批等待为执行子集，不重复累计</span>
      </div>

      {entries.length === 0 && pending.length === 0 ? (
        <div className="rounded-lg border border-dashed border-[#D4DBE3] px-4 py-8 text-center text-xs text-slate-400 dark:border-[#323946]">
          {loading ? '加载执行记录…' : '暂无可展示的执行记录'}
        </div>
      ) : (
        <div className="max-h-[360px] overflow-auto" data-testid="waterfall-scroll">
          <div className="min-w-[680px]">
            {/* Axis */}
            <div className="sticky top-0 z-10 bg-white pb-0.5 dark:bg-[#14171C]">
              <div className="mb-1 flex items-end">
                <div className="w-44 shrink-0" />
                <div className="relative mx-2 h-4 flex-1">
                  {ticks.map((tk) => (
                    <span
                      key={tk.pos}
                      className="absolute top-0 whitespace-nowrap text-[9px] text-slate-400"
                      style={{
                        left: `${tk.pct}%`,
                        transform:
                          tk.align === 'start' ? 'none' : tk.align === 'end' ? 'translateX(-100%)' : 'translateX(-50%)',
                      }}
                    >
                      {tk.label}
                    </span>
                  ))}
                </div>
                <div className="w-14 shrink-0" />
              </div>
              <div className="mb-1 flex items-center">
                <div className="w-44 shrink-0" />
                <div className="relative mx-2 h-3 flex-1">
                  {ticks.map((tk) => (
                    <i
                      key={tk.pos}
                      className="absolute top-0 h-full w-px bg-[#E3E8EE] dark:bg-slate-700"
                      style={{ left: `${tk.pct}%` }}
                    />
                  ))}
                </div>
                <div className="w-14 shrink-0" />
              </div>
            </div>

            {/* Rows */}
            {started.map((e) => (
              <WaterfallRow
                key={e.key}
                entry={e}
                t0={t0}
                span={span}
                selected={selected === e.key}
                onSelect={() => onSelect(e.key)}
              />
            ))}
            {notStarted.length > 0 && (
              <>
                <div className="mt-2 border-t border-dashed border-[#E3E8EE] pt-2 text-[10px] font-medium text-slate-400 dark:border-[#323946]">
                  未开始 / 时间未知（{notStarted.length}）
                </div>
                {notStarted.map((e) => (
                  <WaterfallRow
                    key={e.key}
                    entry={e}
                    t0={t0}
                    span={span}
                    selected={selected === e.key}
                    onSelect={() => onSelect(e.key)}
                  />
                ))}
              </>
            )}
          </div>
        </div>
      )}

      {/* Pending DAG tasks (no run yet) */}
      {pending.length > 0 && (
        <div className="mt-3">
          <div className="mb-1 text-[10px] font-medium text-slate-400">未派发执行的任务（{pending.length}）</div>
          <div className="flex flex-wrap gap-1.5">
            {pending.map((p) => (
              <button
                key={p.key}
                type="button"
                onClick={() => onSelect(p.key)}
                className={`flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-[10px] transition-colors ${
                  selected === p.key
                    ? 'border-[#5469D4] bg-[#5469D4]/10 text-[#4A44D6] dark:text-indigo-300'
                    : 'border-[#E3E8EE] bg-white text-slate-600 hover:border-[#5469D4]/40 dark:border-[#323946] dark:bg-[#1A1E25] dark:text-[#A3ADB9]'
                }`}
                title={p.goal}
              >
                <i className={`h-1.5 w-1.5 rounded-full ${TONE_DOT[p.meta.tone]}`} />
                <span className="font-medium">{p.agentName}</span>
                <span className="text-slate-400">{p.taskId}</span>
                <span className={TONE_TEXT[p.meta.tone]}>{p.meta.label}</span>
              </button>
            ))}
          </div>
        </div>
      )}

      <p className="mt-2 text-[10px] text-slate-400">
        {filter.startsWith('recent:') && entries.length < model.entries.length
          ? `展示最近 ${entries.length} 条（共已加载 ${model.entries.length} 条，可切换「全部记录」或按批次筛选）`
          : filter === '' || filter.startsWith('recent:')
            ? `时间轴覆盖已加载的 ${entries.length} 条执行记录`
            : `筛选范围内 ${entries.length} 条执行记录`}
        {(filter === '' || filter.startsWith('recent:')) && hasMoreRuns
          ? '（还有更早记录未加载，点「加载更早」可扩展范围）'
          : ''}
        ；排队/准备/交棒按指标重建，审批等待与首事件见详情。
      </p>

      <VizDetail
        selected={selected}
        entries={model.entries}
        graphs={graphs}
        pending={model.pending}
        agentName={agentName}
        nodeLabel={nodeLabel}
        fetchRunLog={fetchRunLog}
        nowMs={nowMs}
      />
    </div>
  )
}

function WaterfallRow({
  entry: e,
  t0,
  span,
  selected,
  onSelect,
}: {
  entry: WaterfallEntry
  t0: number
  span: number
  selected: boolean
  onSelect: () => void
}) {
  const started = e.startMs != null
  return (
    <div
      className={`flex items-center rounded-md transition-colors ${selected ? 'bg-[#5469D4]/10' : 'hover:bg-slate-50 dark:hover:bg-[#1A1E25]/50'}`}
      data-testid={`wf-row-${e.runId}`}
    >
      <button type="button" onClick={onSelect} className="w-44 shrink-0 px-1 py-1 text-left">
        <div className="flex items-center gap-1.5">
          <i className={`h-1.5 w-1.5 shrink-0 rounded-full ${TONE_DOT[e.meta.tone]}`} />
          <span className="truncate text-[11px] font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
            {e.agentName}
            {e.isRepair ? <span className="ml-1 rounded bg-amber-100 px-1 text-[9px] text-amber-700 dark:bg-amber-500/15 dark:text-amber-300">修复</span> : null}
          </span>
        </div>
        <div className="mt-0.5 truncate pl-3 text-[9px] text-slate-400">
          {e.taskId ? `${e.taskId} · ` : ''}
          {e.meta.label}
          {e.startedAtSec > 0 ? ` · ${fmtTime(e.startedAtSec)}` : ''}
        </div>
      </button>
      <div className="relative mx-2 h-7 min-w-0 flex-1">
        {!started ? (
          <span className="absolute inset-y-0 left-0 flex items-center text-[9px] text-slate-400">未开始</span>
        ) : (
          <>
            {e.segments.map((s, i) => {
              const left = pctOf(s.start, t0, span)
              const w = Math.max(pctOf(s.end, t0, span) - left, 0.35)
              const isRuntime = s.kind === 'runtime'
              const cls = isRuntime ? `${TONE_BAR[e.meta.tone]} ${e.live ? 'animate-pulse' : ''}` : STAGE_BAR[s.kind]
              const tip = `${STAGE_LABEL[s.kind]} ${fmtDuration(s.end - s.start)}`
              return (
                <i
                  key={i}
                  className={`absolute top-1 bottom-1 rounded-sm ${cls}`}
                  style={{ left: `${left}%`, width: `${w}%` }}
                  title={tip}
                />
              )
            })}
            {e.firstEventMs != null && e.startMs != null && (
              <i
                className="absolute top-0 h-full w-[2px] bg-sky-500"
                style={{ left: `${pctOf(e.startMs + e.firstEventMs, t0, span)}%` }}
                title={`首个文本事件 +${fmtOffsetMs(e.firstEventMs)}`}
              />
            )}
            {e.approvalWaitMs > 0 && (
              <i
                className="absolute -top-0.5 h-2 w-2 rounded-full border border-amber-500 bg-amber-300"
                style={{ left: `calc(${pctOf(e.startMs! + e.approvalWaitMs, t0, span)}% - 4px)` }}
                title={`审批等待 ${fmtDuration(e.approvalWaitMs)}（Runtime 子集）`}
              />
            )}
          </>
        )}
      </div>
      <div className="w-14 shrink-0 pr-1 text-right font-mono text-[10px] tabular-nums text-slate-500 dark:text-[#A3ADB9]">
        {started ? fmtDuration(e.durationMs || (e.endMs != null && e.startMs != null ? e.endMs - e.startMs : 0)) : '—'}
      </div>
    </div>
  )
}

// ---------------------------------------------------------------------------
// Tree view
// ---------------------------------------------------------------------------

function TreeView({
  graphs,
  agentName,
  nodeLabel,
  selected,
  onSelect,
  fetchRunLog,
  nowMs,
}: {
  graphs: TaskGraph[]
  agentName: (id: string) => string
  nodeLabel: (id: string) => string
  selected: string | null
  onSelect: (key: string) => void
  fetchRunLog?: (runId: string) => Promise<string>
  nowMs: number
}) {
  if (graphs.length === 0) {
    return (
      <div className="rounded-lg border border-dashed border-[#D4DBE3] px-4 py-8 text-center text-xs text-slate-400 dark:border-[#323946]">
        暂无任务图：该 Thread 未派发 DAG 任务。普通串行执行请查看「耗时瀑布」。
      </div>
    )
  }
  return (
    <div className="space-y-4" data-testid="tree-view">
      {graphs.map((g) => (
        <GraphTree
          key={g.id}
          graph={g}
          agentName={agentName}
          nodeLabel={nodeLabel}
          selected={selected}
          onSelect={onSelect}
          nowMs={nowMs}
        />
      ))}
      <VizDetail
        selected={selected}
        entries={[]}
        graphs={graphs}
        pending={[]}
        agentName={agentName}
        nodeLabel={nodeLabel}
        fetchRunLog={fetchRunLog}
        nowMs={nowMs}
      />
    </div>
  )
}

function GraphTree({
  graph,
  agentName,
  nodeLabel,
  selected,
  onSelect,
  nowMs,
}: {
  graph: TaskGraph
  agentName: (id: string) => string
  nodeLabel: (id: string) => string
  selected: string | null
  onSelect: (key: string) => void
  nowMs: number
}) {
  const layout = useMemo(
    () => layoutTaskGraph(graph, agentName, nodeLabel, nowMs),
    [graph, agentName, nodeLabel, nowMs],
  )
  const arrowId = `viz-arrow-${useId().replace(/[^a-zA-Z0-9]/g, '')}`
  const done = layout.nodes.filter((n) => n.status === 'succeeded').length
  const nodeByKey = useMemo(() => {
    const m = new Map<string, TreeNode>()
    m.set(layout.coord.key, layout.coord)
    for (const n of layout.nodes) m.set(n.key, n)
    return m
  }, [layout])

  const integrationNote = graph.status === 'failed' ? extractIntegrationNote(graph.summary) : ''
  return (
    <div className="rounded-lg border border-[#E3E8EE] dark:border-[#323946]/60">
      <div className="flex flex-wrap items-center gap-2 border-b border-[#E3E8EE] px-3 py-2 text-[11px] dark:border-[#323946]/60">
        <span className="font-mono font-medium text-[#1A1F36] dark:text-[#F1F3F6]">{graph.id}</span>
        <span className={TONE_TEXT[layout.coord.meta.tone]}>{layout.coord.meta.label}</span>
        <span className="inline-flex items-center gap-2 text-[#697386] dark:text-[#768191]">
          <span>协调 {layout.coord.title}</span>
          <span>{done}/{layout.nodes.length} 完成</span>
        </span>
        {integrationNote ? (
          <span className={`truncate ${TONE_TEXT[layout.coord.meta.tone]}`} title={integrationNote}>
            {integrationNote}
          </span>
        ) : graph.summary ? (
          <span className="truncate text-[#697386] dark:text-[#768191]">{graph.summary}</span>
        ) : null}
      </div>
      <div className="overflow-x-auto p-2">
        <svg
          width={layout.width}
          height={layout.height}
          viewBox={`0 0 ${layout.width} ${layout.height}`}
          className="block"
          data-testid={`graph-svg-${graph.id}`}
        >
          {/* Dispatch bus: dashed rail from coordinator to every task —
              visually distinct from solid dependency edges. */}
          <g className="viz-dispatch" stroke="#94A3B8" strokeWidth="1.2" strokeDasharray="3 3" fill="none">
            <path d={`M ${layout.coord.x + layout.coord.w / 2} ${layout.coord.y + layout.coord.h} V ${layout.busY}`} />
            <path d={`M ${layout.coord.x + layout.coord.w / 2} ${layout.busY} H ${TREE_BUS_X}`} />
            <path d={`M ${TREE_BUS_X} ${layout.busY} V ${Math.max(...layout.busTicks.map((t) => t.y), layout.busY)}`} />
            {layout.busTicks.map((tk, i) => (
              <path key={i} d={`M ${TREE_BUS_X} ${tk.y} H ${tk.x}`} />
            ))}
          </g>
          {/* Dependency edges (dep → dependent), drawn once per dep_ids pair. */}
          {layout.edges.map((ed) => {
            const from = nodeByKey.get(ed.fromKey)
            const to = nodeByKey.get(ed.toKey)
            if (!from || !to) return null
            const x1 = from.x + from.w / 2
            const y1 = from.y + from.h
            const x2 = to.x + to.w / 2
            const y2 = to.y
            const dy = Math.max(24, (y2 - y1) / 2)
            return (
              <path
                key={`${ed.fromKey}->${ed.toKey}`}
                d={`M ${x1} ${y1} C ${x1} ${y1 + dy} ${x2} ${y2 - dy} ${x2} ${y2}`}
                fill="none"
                stroke="#5469D4"
                strokeWidth="1.6"
                opacity="0.75"
                markerEnd={`url(#${arrowId})`}
                className="viz-dep-edge"
              />
            )
          })}
          <defs>
            <marker id={arrowId} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
              <path d="M0,0 L8,4 L0,8 z" fill="#5469D4" />
            </marker>
          </defs>

          <TreeNodeShape
            node={layout.coord}
            selected={selected === layout.coord.key}
            onSelect={onSelect}
          />
          {layout.nodes.map((n) => (
            <TreeNodeShape key={n.key} node={n} selected={selected === n.key} onSelect={onSelect} />
          ))}
        </svg>
      </div>
    </div>
  )
}

const SVG_TONE: Record<VizTone, string> = {
  emerald: '#10B981',
  sky: '#0EA5E9',
  indigo: '#6366F1',
  amber: '#F59E0B',
  red: '#F43F5E',
  neutral: '#94A3B8',
}

function TreeNodeShape({
  node,
  selected,
  onSelect,
}: {
  node: TreeNode
  selected: boolean
  onSelect: (key: string) => void
}) {
  const { x, y, w, h } = node
  const statusColor = SVG_TONE[node.meta.tone]
  // Pixel budgets: 14px side padding; the title also reserves ~46px on the
  // right for the end-anchored status label so the two never collide.
  const innerW = w - 28
  const titleW = innerW - 46
  return (
    <g
      onClick={() => onSelect(node.key)}
      className="cursor-pointer"
      data-testid={`tree-node-${node.taskId || 'coord'}`}
    >
      <rect
        x={x}
        y={y}
        width={w}
        height={h}
        rx={10}
        className={`fill-white dark:fill-slate-800 ${selected ? 'stroke-[#5469D4] stroke-[2.5]' : 'stroke-[#D4DBE3] dark:stroke-slate-700'}`}
      />
      <rect x={x} y={y} width={4} height={h} rx={2} fill={statusColor} />
      <circle cx={x + 14} cy={y + 16} r={3.5} fill={statusColor} />
      <text x={x + 22} y={y + 20} fontSize="12" fontWeight="600" fill="#1A1F36" className="fill-[#1A1F36] dark:fill-slate-100">
        {svgTextPx(node.title, titleW, 12)}
      </text>
      <text x={x + w - 10} y={y + 20} fontSize="9" fontWeight="600" textAnchor="end" fill={statusColor}>
        {node.meta.label}
      </text>
      <text x={x + 14} y={y + 36} fontSize="9.5" fill="#697386" fontFamily="monospace">
        {svgTextPx(node.subtitle, innerW, 9.5)}
      </text>
      <text x={x + 14} y={y + 52} fontSize="9.5" fill="#697386" className="fill-[#697386] dark:fill-slate-400">
        {svgTextPx(node.goal || '—', innerW, 9.5)}
      </text>
      <text x={x + 14} y={y + 68} fontSize="9" fill="#697386">
        {svgTextPx(
          `${node.durationMs != null && node.durationMs > 0 ? fmtDuration(node.durationMs) : node.status ? node.meta.label : ''}${node.nodeId ? ` · ${node.nodeId}` : ''}${node.access ? ` · ${node.access}` : ''}`,
          innerW,
          9,
        )}
      </text>
      {node.error ? (
        <text x={x + 14} y={y + 79} fontSize="8.5" fill="#F43F5E">
          {svgTextPx(node.error, innerW, 8.5)}
        </text>
      ) : null}
    </g>
  )
}

// ---------------------------------------------------------------------------
// Shared detail panel
// ---------------------------------------------------------------------------

type LogState =
  | { state: 'idle' }
  | { state: 'loading' }
  | { state: 'ok'; text: string }
  | { state: 'empty' }
  | { state: 'error' }

function VizDetail({
  selected,
  entries,
  graphs,
  pending,
  agentName,
  nodeLabel,
  fetchRunLog,
  nowMs,
}: {
  selected: string | null
  entries: WaterfallEntry[]
  graphs: TaskGraph[]
  pending: PendingTask[]
  agentName: (id: string) => string
  nodeLabel: (id: string) => string
  fetchRunLog?: (runId: string) => Promise<string>
  nowMs: number
}) {
  const detail = useMemo(
    () => resolveDetail(selected, entries, graphs, pending, agentName, nodeLabel, nowMs),
    [selected, entries, graphs, pending, agentName, nodeLabel, nowMs],
  )
  const [log, setLog] = useState<LogState>({ state: 'idle' })
  const logRunId = detail?.runId
  const logRunIdRef = useRef(logRunId)
  logRunIdRef.current = logRunId

  // Reset the inline log whenever the selection or its run changes.
  useEffect(() => {
    setLog({ state: 'idle' })
  }, [selected, logRunId])

  const toggleLog = useCallback(async () => {
    const rid = logRunIdRef.current
    if (!rid || !fetchRunLog) return
    if (log.state === 'ok' || log.state === 'empty') {
      setLog({ state: 'idle' })
      return
    }
    setLog({ state: 'loading' })
    try {
      const text = await fetchRunLog(rid)
      // Ignore late responses after the selection moved on.
      if (logRunIdRef.current !== rid) return
      setLog(text && text.trim() ? { state: 'ok', text } : { state: 'empty' })
    } catch {
      if (logRunIdRef.current === rid) setLog({ state: 'error' })
    }
  }, [log, fetchRunLog])

  if (!selected) return null
  if (!detail) {
    return (
      <div className="mt-3 rounded-lg border border-dashed border-[#D4DBE3] px-3 py-2 text-[11px] text-slate-400 dark:border-[#323946]">
        已选中的记录不在当前数据中（可能已被刷新移除）。
      </div>
    )
  }
  const logOpen = log.state !== 'idle'
  return (
    <div className="mt-3 rounded-lg border border-[#E3E8EE] bg-slate-50/60 px-3 py-2.5 dark:border-[#323946] dark:bg-[#1A1E25]/40" data-testid="viz-detail">
      <div className="flex flex-wrap items-center gap-2">
        <span className={`h-2 w-2 rounded-full ${TONE_DOT[detail.tone]}`} />
        <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">{detail.title}</span>
        <span className={`text-[10px] font-medium ${TONE_TEXT[detail.tone]}`}>{detail.statusLabel}</span>
        {detail.runId && fetchRunLog ? (
          <button
            type="button"
            onClick={() => void toggleLog()}
            className="ml-auto rounded-md bg-[#5469D4] px-2 py-0.5 text-[10px] font-medium text-white hover:bg-[#5449E0]"
          >
            {logOpen ? '收起日志' : '查看执行日志'}
          </button>
        ) : null}
      </div>
      {detail.subtitle ? <div className="mt-1 font-mono text-[10px] text-slate-400">{detail.subtitle}</div> : null}
      <dl className="mt-2 grid grid-cols-2 gap-x-4 gap-y-1 text-[11px] sm:grid-cols-3">
        {detail.fields.map(([k, v]) => (
          <div key={k} className="flex gap-1.5">
            <dt className="shrink-0 text-slate-400">{k}</dt>
            <dd className="truncate text-slate-600 dark:text-[#A3ADB9]" title={v}>{v || '—'}</dd>
          </div>
        ))}
      </dl>
      {detail.note ? <p className="mt-1.5 text-[10px] text-slate-400">{detail.note}</p> : null}
      {detail.error ? (
        <p className="mt-1.5 rounded bg-rose-50 px-2 py-1 text-[10px] text-rose-600 dark:bg-rose-500/10 dark:text-rose-300">
          {detail.error}
        </p>
      ) : null}
      {logOpen && (
        <div className="mt-2 rounded-md bg-[#1A1F36] p-2.5" data-testid="viz-log">
          {log.state === 'loading' && <div className="text-[11px] text-slate-400">加载日志中…</div>}
          {log.state === 'ok' && (
            <pre className="max-h-56 overflow-auto whitespace-pre-wrap break-all font-mono text-[10.5px] leading-relaxed text-slate-200">
              {log.text}
            </pre>
          )}
          {log.state === 'empty' && (
            <div className="text-[11px] text-slate-400">
              该执行暂无日志记录（DAG 子任务可能未采集独立日志）；以上保留任务结果与错误信息。
            </div>
          )}
          {log.state === 'error' && <div className="text-[11px] text-rose-300">日志加载失败，请稍后重试。</div>}
        </div>
      )}
    </div>
  )
}

interface DetailModel {
  title: string
  subtitle: string
  statusLabel: string
  tone: VizTone
  fields: Array<[string, string]>
  note?: string
  error?: string
  runId?: string
}

function resolveDetail(
  selected: string | null,
  entries: WaterfallEntry[],
  graphs: TaskGraph[],
  pending: PendingTask[],
  agentName: (id: string) => string,
  nodeLabel: (id: string) => string,
  nowMs: number,
): DetailModel | null {
  if (!selected) return null
  if (selected.startsWith('run:')) {
    const e = entries.find((x) => x.key === selected)
    if (!e) return null
    const fields: Array<[string, string]> = [
      ['Agent', e.agentName],
      ['状态', e.meta.label],
      ['开始', e.startedAtSec > 0 ? fmtTime(e.startedAtSec) : '—'],
      ['结束', e.endedAtSec > 0 ? fmtTime(e.endedAtSec) : e.live ? '进行中' : '—'],
      ['耗时', fmtDuration(runDurationMs(e))],
    ]
    if (e.action) fields.push(['类型', e.action === 'dag_task' ? 'DAG 任务' : e.action])
    if (e.batchId) fields.push(['批次', e.batchId.slice(0, 8)])
    if (e.taskId) fields.push(['任务', e.taskId])
    if (e.assignedNode) fields.push(['执行节点', nodeLabel(e.assignedNode) || e.assignedNode])
    if (e.access) fields.push(['权限', e.access])
    const notes: string[] = []
    if (e.hasMetrics) {
      notes.push(
        `分阶段：排队 ${fmtMs(e.queueMs)} · 准备 ${fmtMs(e.prepareMs)} · 交棒 ${fmtMs(e.handoffMs)} · 首事件 ${e.firstEventMs != null ? `+${fmtOffsetMs(e.firstEventMs)}` : '未出现'} · 审批等待 ${fmtDuration(e.approvalWaitMs)}（Runtime 子集，不重复累计）`,
      )
    } else {
      notes.push('该记录缺少分阶段指标，仅显示总耗时。')
    }
    return {
      title: e.agentName,
      subtitle: [e.taskId, e.taskGoal].filter(Boolean).join(' — ') || `run ${e.runId}`,
      statusLabel: e.meta.label,
      tone: e.meta.tone,
      fields,
      note: notes.join(' '),
      error: e.error,
      runId: e.runId,
    }
  }
  if (selected.startsWith('task:')) {
    const p = pending.find((x) => x.key === selected)
    for (const g of graphs) {
      const t = (g.tasks || []).find((x) => `task:${g.id}:${x.id}` === selected)
      if (t) {
        const dur = taskDurationMs(t, nowMs)
        const meta = vizStatusMeta(t.status)
        const tAgent = agentName(t.agent_id) || t.agent_name || t.agent_id
        const fields: Array<[string, string]> = [
          ['Agent', tAgent],
          ['状态', meta.label],
          ['耗时', dur != null ? fmtDuration(dur) : '—'],
          ['执行节点', nodeLabel(t.assigned_node) || t.assigned_node || '—'],
          ['权限', t.access || '—'],
          ['依赖', (t.dep_ids || []).join(', ') || '无'],
        ]
        if (t.goal) fields.push(['目标', t.goal])
        return {
          title: `${tAgent} · ${t.id}`,
          subtitle: `图 ${g.id} · 协调 ${g.coordinator_agent_id}`,
          statusLabel: meta.label,
          tone: meta.tone,
          fields,
          error: t.error || undefined,
          note: t.result ? `结果：${t.result.slice(0, 200)}` : undefined,
          runId: t.run_id || undefined,
        }
      }
    }
    if (p) {
      return {
        title: `${p.agentName} · ${p.taskId}`,
        subtitle: `图 ${p.graphId}`,
        statusLabel: p.meta.label,
        tone: p.meta.tone,
        fields: [
          ['Agent', p.agentName],
          ['状态', p.meta.label],
          ['目标', p.goal],
          ['执行节点', nodeLabel(p.nodeId) || p.nodeId || '—'],
        ],
        error: p.error || undefined,
      }
    }
    return null
  }
  if (selected.startsWith('coord:')) {
    const g = graphs.find((x) => `coord:${x.id}` === selected)
    if (!g) return null
    const tasks = g.tasks || []
    const done = tasks.filter((t) => t.status === 'succeeded').length
    const meta = graphStatusMeta(g)
    const integrationNote = g.status === 'failed' ? extractIntegrationNote(g.summary) : ''
    return {
      title: `任务图 ${g.id}`,
      subtitle: `协调 ${agentName(g.coordinator_agent_id) || g.coordinator_agent_id} · ${tasks.length} 个任务`,
      statusLabel: meta.label,
      tone: meta.tone,
      fields: [
        ['协调者', agentName(g.coordinator_agent_id) || g.coordinator_agent_id],
        ['任务数', String(tasks.length)],
        ['已完成', `${done}/${tasks.length}`],
        ['状态', meta.label],
      ],
      note: g.summary || undefined,
      error: integrationNote || undefined,
    }
  }
  return null
}

// helpers local to detail rendering (kept tiny to avoid model churn)
/** Live/metric-less runs report duration_ms=0 — fall back to the bar span,
 *  matching what the waterfall row already displays. */
function runDurationMs(e: WaterfallEntry): number {
  if (e.durationMs > 0) return e.durationMs
  if (e.endMs != null && e.startMs != null) return Math.max(0, e.endMs - e.startMs)
  return 0
}
function fmtMs(ms: number): string {
  return ms > 0 ? fmtDuration(ms) : '0ms'
}
/** Offset formatter that keeps a measured 0ms visible (fmtDuration(0) is '-'). */
function fmtOffsetMs(ms: number): string {
  return ms > 0 ? fmtDuration(ms) : '0ms'
}
