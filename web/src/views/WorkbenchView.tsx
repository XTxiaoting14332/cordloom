import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import * as Tabs from '@radix-ui/react-tabs'
import {
  Bot,
  ExternalLink,
  FileDiff,
  GitBranch,
  HardDriveDownload,
  MessageSquare,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  Server,
  ShieldAlert,
  Square,
  Trash2,
  Unlink,
  User,
} from 'lucide-react'
import { api } from '../api'
import { DiffViewer } from '../components/DiffViewer'
import { ExecutionViz } from '../components/ExecutionViz'
import { Badge, ConfirmDialog, type BadgeTone } from '../components/ui'
import { loadDraft, saveDraft } from '../updateView'
import { emptyPage, mergeById, mergeFirstPage, mergeNextPage, type PageState } from './pageState'
import type {
  Agent,
  Approval,
  Channel,
  NodeInfo,
  OverviewResponse,
  PendingCleanup,
  Run,
  Thread,
  ThreadBatchWithStats,
  ThreadDiffResponse,
  ThreadMessage,
  TaskGraph,
  ToastType,
  WorkflowRun,
} from '../types'
import {
  approvalStatusMeta,
  fmtDuration,
  fmtRelTime,
  fmtTime,
  runStatusMeta,
  threadStatusMeta,
  wfRunStatusMeta,
} from '../utils'

export type WorkbenchSubTab = 'messages' | 'runs' | 'diff' | 'approvals'
export type ThreadFilter = 'all' | 'running' | 'pending'

interface WorkbenchViewProps {
  threads: Thread[]
  channels: Channel[]
  agents: Agent[]
  overview: OverviewResponse | null
  pendingApprovals: Approval[]
  selectedThreadId: string
  activeSubTab: WorkbenchSubTab
  threadFilter: ThreadFilter
  threadsHasMore: boolean
  threadsLoadingMore: boolean
  onChangeFilter: (f: ThreadFilter) => void
  onSelectThread: (id: string, subTab?: WorkbenchSubTab) => void
  onChangeSubTab: (tab: WorkbenchSubTab) => void
  onRefresh: () => Promise<void>
  onLoadMoreThreads: () => void
  onThreadRemoved: (id: string) => void
  focusRunId?: string
  onFocusRunHandled?: () => void
  toast: (msg: string, type?: ToastType) => void
}

// useRequestGuard serializes requests for one entity: begin() aborts the
// previous in-flight request and returns a handle whose isCurrent() stays
// true only for the newest request while the component is mounted.
function useRequestGuard() {
  const seqRef = useRef(0)
  const abortRef = useRef<AbortController | null>(null)
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      abortRef.current?.abort()
    }
  }, [])
  const begin = useCallback(() => {
    abortRef.current?.abort()
    const ctrl = new AbortController()
    abortRef.current = ctrl
    const seq = ++seqRef.current
    return {
      signal: ctrl.signal,
      isCurrent: () => mountedRef.current && seqRef.current === seq && !ctrl.signal.aborted,
    }
  }, [])
  // Keep the returned handle referentially stable: callers list it in
  // useCallback/useEffect deps, and a fresh object each render would retrigger
  // those effects on every state update.
  return useMemo(() => ({ begin }), [begin])
}

const byRunOrder = (a: Run, b: Run) => b.started_at - a.started_at || b.id.localeCompare(a.id)
const byApprovalOrder = (a: Approval, b: Approval) => b.created_at - a.created_at || b.id.localeCompare(a.id)
const byMsgOrder = (a: ThreadMessage, b: ThreadMessage) => a.id - b.id

function batchStatusMeta(status: string): { label: string; tone: BadgeTone } {
  switch (status) {
    case 'active':
      return { label: '进行中', tone: 'sky' }
    case 'done':
      return { label: '已完成', tone: 'emerald' }
    case 'cancelled':
      return { label: '已取消', tone: 'neutral' }
    default:
      return { label: status || '未知', tone: 'neutral' }
  }
}

// fmtMetric renders a stage timing: undefined means the run predates metric
// collection (—), while a measured 0 is a real "no wait" reading (0ms).
function fmtMetric(ms?: number | null): string {
  if (ms === undefined || ms === null) return '—'
  if (ms <= 0) return '0ms'
  return fmtDuration(ms)
}

// fmtBatchStage renders a batch stage sum: hasSamples=false means no run in
// the batch persisted metrics (—), while a measured 0 sum is real (0ms).
function fmtBatchStage(ms: number, hasSamples: boolean): string {
  return hasSamples ? fmtMetric(ms) : '—'
}

const RUN_METRICS_TITLE =
  '分阶段耗时（墙钟毫秒）：排队=等待执行槽；会话准备=批次读取/Prompt 装配/Session 恢复或重建；首个文本=RunTurn 开始到首个 text 事件（「无文本」=运行未产出文本事件，0ms=实测亚毫秒）；审批等待=运行内人工审批（duration_ms 的子集，不重复累计）；交棒=动作解析/发言/批次持久化/Git 交接。总耗时 duration_ms = Runtime 执行时间。'

function RunStageMetrics({ run }: { run: Run }) {
  const m = run.metrics
  const isLive = run.status === 'running' || run.status === 'waiting_approval' || run.status === 'queued'
  if (m == null) {
    if (isLive) return null
    return <div className="px-4 pb-3 text-[11px] text-[#8792A2] dark:text-slate-500">分阶段耗时：无记录（该运行早于指标采集）</div>
  }
  const stages: Array<[string, string]> = [
    ['排队', fmtMetric(m.queue_ms)],
    ['会话准备', fmtMetric(m.prepare_ms)],
    ['首个文本', m.first_event_seen ? fmtMetric(m.first_event_ms) : '无文本'],
    ['审批等待', fmtMetric(m.approval_wait_ms)],
    ['交棒', fmtMetric(m.handoff_ms)],
  ]
  return (
    <div className="px-4 pb-3 flex flex-wrap items-center gap-x-3.5 gap-y-1 text-[11px] text-[#697386] dark:text-slate-400" title={RUN_METRICS_TITLE}>
      {stages.map(([label, v]) => (
        <span key={label} className="inline-flex items-baseline gap-1">
          <span className="text-[#8792A2] dark:text-slate-500">{label}</span>
          <span className="font-mono tabular-nums text-[#425466] dark:text-slate-300">{v}</span>
        </span>
      ))}
    </div>
  )
}

function BatchStatsCard({ batch, agentMap }: { batch: ThreadBatchWithStats; agentMap: Map<string, Agent> }) {
  const st = batch.stats
  const meta = batchStatusMeta(batch.status)
  const owner = agentMap.get(batch.owner_agent_id)
  const hasMetrics = st.metrics_count > 0
  const statusSummary = Object.entries(st.status_counts || {})
    .map(([k, v]) => `${runStatusMeta(k).label}×${v}`)
    .join(' · ')
  return (
    <div className="stripe-card px-4 py-3 space-y-2">
      <div className="flex items-center gap-2 min-w-0">
        <Badge tone={meta.tone} dot={batch.status === 'active'}>
          {meta.label}
        </Badge>
        <span className="text-[13px] font-semibold text-[#0A2540] dark:text-slate-100 truncate" title={batch.goal}>
          {batch.goal || batch.id}
        </span>
        {owner && <span className="text-[11px] text-[#697386] dark:text-slate-400 shrink-0">@{owner.name}</span>}
        <span className="ml-auto font-mono text-[11px] text-[#8792A2] dark:text-slate-500 shrink-0">{fmtTime(batch.created_at)}</span>
      </div>
      {batch.progress && (
        <div className="text-[11px] leading-relaxed text-[#697386] dark:text-slate-400 line-clamp-2">{batch.progress}</div>
      )}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] font-mono text-[#697386] dark:text-slate-400" title={RUN_METRICS_TITLE}>
        <span>
          运行 <span className="tabular-nums text-[#425466] dark:text-slate-300">{st.run_count}</span> 次
          {st.repair_count > 0 && <span className="text-amber-600 dark:text-amber-400">（修复 {st.repair_count}）</span>}
          {st.local_repairs > 0 && <span className="text-emerald-600 dark:text-emerald-400">（本地修复 {st.local_repairs}）</span>}
        </span>
        <span>
          累计执行 <span className="tabular-nums text-[#425466] dark:text-slate-300">{fmtDuration(st.runtime_ms)}</span>
        </span>
        <span title="已采集分阶段指标的运行数 / 批次总运行数；阶段合计仅覆盖已采集样本，历史运行显示为未知">
          指标样本 <span className="tabular-nums text-[#425466] dark:text-slate-300">{st.metrics_count}/{st.run_count}</span>
        </span>
        {st.wall_ms > 0 && (
          <span>
            墙钟 <span className="tabular-nums text-[#425466] dark:text-slate-300">{fmtDuration(st.wall_ms)}</span>
          </span>
        )}
        <span>排队 {fmtBatchStage(st.queue_ms, hasMetrics)}</span>
        <span>准备 {fmtBatchStage(st.prepare_ms, hasMetrics)}</span>
        <span>审批 {fmtBatchStage(st.approval_wait_ms, hasMetrics)}</span>
        <span>交棒 {fmtBatchStage(st.handoff_ms, hasMetrics)}</span>
        {st.first_event_count > 0 && (
          <span>
            首事件均值 <span className="tabular-nums text-[#425466] dark:text-slate-300">{fmtMetric(st.avg_first_event_ms)}</span>
            <span className="text-[#8792A2] dark:text-slate-500">（{st.first_event_count}）</span>
          </span>
        )}
      </div>
      {statusSummary && <div className="text-[10px] text-[#8792A2] dark:text-slate-500">{statusSummary}</div>}
    </div>
  )
}

const dagTaskStatusMeta: Record<string, { label: string; tone: BadgeTone }> = {
  pending: { label: '等待', tone: 'neutral' },
  ready: { label: '就绪', tone: 'sky' },
  assigned: { label: '已分配', tone: 'sky' },
  running: { label: '执行中', tone: 'indigo' },
  succeeded: { label: '成功', tone: 'emerald' },
  failed: { label: '失败', tone: 'red' },
  skipped: { label: '已跳过', tone: 'amber' },
  cancelled: { label: '已取消', tone: 'neutral' },
  outcome_unknown: { label: '结果未知', tone: 'amber' },
  awaiting_human: { label: '待人工', tone: 'amber' },
  interrupted: { label: '已中断', tone: 'neutral' },
}

const dagGraphStatusMeta: Record<string, { label: string; tone: BadgeTone }> = {
  active: { label: '执行中', tone: 'indigo' },
  done: { label: '已完成', tone: 'emerald' },
  failed: { label: '已失败', tone: 'red' },
  cancelled: { label: '已取消', tone: 'neutral' },
}

const dagIntegrationMeta: Record<string, { label: string; tone: BadgeTone }> = {
  pending: { label: '待集成', tone: 'sky' },
  integrated: { label: '已集成', tone: 'emerald' },
  conflict: { label: '冲突', tone: 'red' },
  verify_failed: { label: '验证失败', tone: 'red' },
  blocked_parent: { label: '父工作区阻塞', tone: 'amber' },
  commit_failed: { label: '提交失败', tone: 'red' },
  preserved: { label: '已保留', tone: 'amber' },
  not_integrated: { label: '未集成', tone: 'amber' },
  manual_required: { label: '需人工', tone: 'amber' },
  unsupported: { label: '不支持', tone: 'neutral' },
  failed: { label: '集成失败', tone: 'red' },
  none: { label: '', tone: 'neutral' },
}

function shortSha(sha: string) {
  return sha ? sha.slice(0, 10) : ''
}

function dagTaskStatus(task: { status: string }) {
  return dagTaskStatusMeta[task.status] || { label: task.status, tone: 'neutral' as BadgeTone }
}

function TaskGraphCard({ graph, agentMap, nodeLabel }: { graph: TaskGraph; agentMap: Map<string, Agent>; nodeLabel: (id: string) => string }) {
  const gm = dagGraphStatusMeta[graph.status] || { label: graph.status, tone: 'neutral' as BadgeTone }
  const coord = agentMap.get(graph.coordinator_agent_id)
  const done = graph.tasks.filter((t) => ['succeeded', 'failed', 'skipped', 'cancelled', 'outcome_unknown', 'awaiting_human', 'interrupted'].includes(t.status)).length
  return (
    <div className="stripe-card px-4 py-3 space-y-2">
      <div className="flex items-center gap-2 min-w-0">
        <Badge tone={gm.tone} dot={graph.status === 'active'}>
          {gm.label}
        </Badge>
        <span className="text-[13px] font-semibold text-[#0A2540] dark:text-slate-100 font-mono truncate" title={graph.id}>
          {graph.id}
        </span>
        {coord && <span className="text-[11px] text-[#697386] dark:text-slate-400 shrink-0">协调 @{coord.name}</span>}
        <span className="ml-auto font-mono text-[11px] text-[#8792A2] dark:text-slate-500 shrink-0">
          {done}/{graph.tasks.length} · {fmtTime(graph.created_at)}
        </span>
      </div>
      {graph.summary && (
        <div className="text-[11px] leading-relaxed text-[#697386] dark:text-slate-400 whitespace-pre-wrap">{graph.summary}</div>
      )}
      <div className="space-y-1">
        {graph.tasks.map((t) => {
          const tm = dagTaskStatus(t)
          const ag = agentMap.get(t.agent_id)
          return (
            <div key={t.id} className="rounded-lg border border-[#E3E8EE] dark:border-slate-800 px-2.5 py-1.5 text-[11px]">
              <div className="flex items-center gap-1.5 min-w-0 flex-wrap">
                <Badge tone={tm.tone} dot={t.status === 'running'}>
                  {tm.label}
                </Badge>
                <span className="font-mono font-semibold text-[#0A2540] dark:text-slate-200">{t.id}</span>
                <span className="text-[#697386] dark:text-slate-400">@{ag?.name || t.agent_name || t.agent_id}</span>
                <Badge tone={t.access === 'read' ? 'sky' : 'amber'}>{t.access === 'read' ? '只读' : '写'}</Badge>
                {t.dep_ids.length > 0 && (
                  <span className="text-[#8792A2] dark:text-slate-500">← {t.dep_ids.join(', ')}</span>
                )}
                {t.assigned_node && (
                  <span
                    className="text-[#697386] dark:text-slate-400 font-mono"
                    title={[
                      t.assign_reason ? `分配原因: ${t.assign_reason}` : '',
                      t.lease_owner ? `租约: ${t.lease_owner}${t.lease_expires_at ? ` 至 ${fmtTime(t.lease_expires_at)}` : ''}` : '',
                      t.node_snapshot ? `能力快照: ${t.node_snapshot}` : '',
                    ].filter(Boolean).join('\n') || undefined}
                  >
                    @{nodeLabel(t.assigned_node)}
                  </span>
                )}
                {t.migrate_attempts > 0 && (
                  <span className="text-amber-600 dark:text-amber-400" title="节点断线重排队次数">
                    迁移×{t.migrate_attempts}
                  </span>
                )}
                {t.duration_s > 0 && (
                  <span className="ml-auto font-mono tabular-nums text-[#8792A2] dark:text-slate-500">{fmtDuration(t.duration_s * 1000)}</span>
                )}
              </div>
              <div className="mt-0.5 text-[#425466] dark:text-slate-400 truncate" title={t.goal}>
                {t.goal}
              </div>
              {(t.task_branch || t.result_sha || t.integration_status) && (
                <div className="mt-0.5 flex items-center gap-1.5 min-w-0 flex-wrap font-mono text-[10px]">
                  {t.task_branch && (
                    <span className="text-[#697386] dark:text-slate-400 truncate" title={t.task_branch}>
                      ⎇ {t.task_branch}
                    </span>
                  )}
                  {t.base_sha && <span className="text-[#8792A2] dark:text-slate-500">base {shortSha(t.base_sha)}</span>}
                  {t.result_sha && <span className="text-[#8792A2] dark:text-slate-500">→ {shortSha(t.result_sha)}</span>}
                  {t.integration_status && dagIntegrationMeta[t.integration_status] && dagIntegrationMeta[t.integration_status].label && (
                    <Badge tone={dagIntegrationMeta[t.integration_status].tone}>
                      {dagIntegrationMeta[t.integration_status].label}
                    </Badge>
                  )}
                </div>
              )}
              {t.change_summary && (
                <div className="mt-0.5 text-[#8792A2] dark:text-slate-500 truncate" title={t.change_summary}>
                  {t.change_summary.split('\n')[0]}
                </div>
              )}
              {(t.status === 'failed' || t.status === 'outcome_unknown' || t.status === 'awaiting_human' || t.status === 'interrupted') && t.error && (
                <div className="mt-0.5 text-rose-600 dark:text-rose-400 font-mono truncate" title={t.error}>
                  {t.error}
                </div>
              )}
              {t.status === 'succeeded' && t.result && (
                <div className="mt-0.5 text-[#697386] dark:text-slate-400 truncate" title={t.result}>
                  {t.result}
                </div>
              )}
            </div>
          )
        })}
      </div>
    </div>
  )
}

function fmtTokenUsage(raw: string): { label: string; title: string } {
  const trimmed = raw.trim()
  if (!trimmed) return { label: '', title: '' }
  try {
    const parsed = JSON.parse(trimmed) as Record<string, unknown>
    const input = Number(parsed.input_tokens ?? parsed.inputTokens ?? 0)
    const output = Number(parsed.output_tokens ?? parsed.outputTokens ?? 0)
    const cached = Number(parsed.cached_input_tokens ?? parsed.cachedInputTokens ?? 0)
    if (Number.isFinite(input) && Number.isFinite(output) && (input > 0 || output > 0)) {
      const parts = [`in ${input.toLocaleString()}`, `out ${output.toLocaleString()}`]
      if (Number.isFinite(cached) && cached > 0) {
        parts.push(`cache ${cached.toLocaleString()}`)
      }
      return { label: parts.join(' · '), title: trimmed }
    }
  } catch {
    // fallback to raw string
  }
  return { label: trimmed, title: trimmed }
}

export function WorkbenchView({
  threads,
  channels,
  agents,
  overview,
  pendingApprovals,
  selectedThreadId,
  activeSubTab,
  threadFilter,
  threadsHasMore,
  threadsLoadingMore,
  onChangeFilter,
  onSelectThread,
  onChangeSubTab,
  onRefresh,
  onLoadMoreThreads,
  onThreadRemoved,
  focusRunId,
  onFocusRunHandled,
  toast,
}: WorkbenchViewProps) {
  const [search, setSearch] = useState('')

  const [messages, setMessages] = useState<ThreadMessage[]>([])
  const [messagesLoading, setMessagesLoading] = useState(false)
  const [msgsPage, setMsgsPage] = useState<PageState<ThreadMessage>>(emptyPage())
  const [composerText, setComposerText] = useState('')
  const [sendingMsg, setSendingMsg] = useState(false)
  // P2-2: composer drafts are per-thread in sessionStorage so an upgrade
  // restart restores exactly the text belonging to the visible thread.
  const draftThreadRef = useRef('')
  const composerTextRef = useRef('')
  const msgEndRef = useRef<HTMLDivElement | null>(null)
  const msgScrollRef = useRef<HTMLDivElement | null>(null)

  const [runsPage, setRunsPage] = useState<PageState<Run>>(emptyPage())
  const [runsLoading, setRunsLoading] = useState(false)
  const threadRuns = runsPage.items
  const [batches, setBatches] = useState<ThreadBatchWithStats[]>([])
  const [taskGraphs, setTaskGraphs] = useState<TaskGraph[]>([])
  const [wfRuns, setWfRuns] = useState<WorkflowRun[]>([])

  const [threadAppr, setThreadAppr] = useState<PageState<Approval>>(emptyPage())
  const [allAppr, setAllAppr] = useState<PageState<Approval>>(emptyPage())
  const [showAllApprovals, setShowAllApprovals] = useState(false)
  const showAllRef = useRef(showAllApprovals)
  useEffect(() => {
    showAllRef.current = showAllApprovals
  }, [showAllApprovals])

  const [diffData, setDiffData] = useState<ThreadDiffResponse | null>(null)
  const [diffLoading, setDiffLoading] = useState(false)
  const [diffError, setDiffError] = useState('')

  const [openLogRunId, setOpenLogRunId] = useState('')
  const [runLogText, setRunLogText] = useState('')
  const [runLogLoading, setRunLogLoading] = useState(false)

  const msgPageGuard = useRequestGuard()
  const msgEarlierGuard = useRequestGuard()
  const runPageGuard = useRequestGuard()
  const runMoreGuard = useRequestGuard()
  const batchGuard = useRequestGuard()
  const dagGuard = useRequestGuard()
  const wfGuard = useRequestGuard()
  const apprThreadGuard = useRequestGuard()
  const apprAllGuard = useRequestGuard()
  const diffGuard = useRequestGuard()
  const logGuard = useRequestGuard()
  const activeThreadRef = useRef('')
  const openLogRunIdRef = useRef('')
  useEffect(() => {
    openLogRunIdRef.current = openLogRunId
  }, [openLogRunId])

  const [resetConfirmOpen, setResetConfirmOpen] = useState(false)
  const [deleteConfirmOpen, setDeleteConfirmOpen] = useState(false)
  const [busyAction, setBusyAction] = useState(false)

  const [nodes, setNodes] = useState<NodeInfo[]>([])
  const [bindNodeId, setBindNodeId] = useState('')
  const [cleanups, setCleanups] = useState<PendingCleanup[]>([])
  const [cleanupsLoading, setCleanupsLoading] = useState(false)
  const [cleanupNodePick, setCleanupNodePick] = useState<Record<string, string>>({})

  const channelMap = useMemo(() => new Map(channels.map((c) => [c.id, c])), [channels])
  const agentMap = useMemo(() => new Map(agents.map((a) => [a.id, a])), [agents])
  const nodeMap = useMemo(() => new Map(nodes.map((n) => [n.id, n])), [nodes])

  const queueMap = useMemo(() => {
    const m = new Map<string, { running: boolean; waiting_approval: boolean; wait_reason: string; active_agent: string }>()
    for (const q of overview?.queue?.threads || []) {
      m.set(q.thread_id, q)
    }
    return m
  }, [overview])

  const filteredThreads = useMemo(() => {
    const q = search.trim().toLowerCase()
    return threads.filter((t) => {
      if (threadFilter === 'running') {
        const qi = queueMap.get(t.id)
        if (!qi?.running) return false
      } else if (threadFilter === 'pending') {
        if (!pendingApprovals.some((a) => a.thread_id === t.id)) return false
      }
      if (!q) return true
      const ch = channelMap.get(t.channel_id)
      return `${t.title} ${t.branch_name} ${ch?.name || ''}`.toLowerCase().includes(q)
    })
  }, [threads, threadFilter, queueMap, pendingApprovals, search, channelMap])

  const selectedThread = useMemo(
    () => threads.find((t) => t.id === selectedThreadId) || filteredThreads[0] || threads[0] || null,
    [threads, filteredThreads, selectedThreadId],
  )

  const selectedQueueInfo = selectedThread ? queueMap.get(selectedThread.id) : undefined
  const selectedPendingApproval = useMemo(
    () => (selectedThread ? pendingApprovals.find((a) => a.thread_id === selectedThread.id) : undefined),
    [pendingApprovals, selectedThread],
  )

  // P2-2 draft persistence: switching threads saves the outgoing text
  // under ITS id and loads the incoming thread's own draft — drafts can
  // never leak across threads or resurrect after a successful send.
  useEffect(() => {
    const tid = selectedThread?.id || ''
    if (tid === draftThreadRef.current) return
    const prev = draftThreadRef.current
    if (prev) saveDraft(prev, composerTextRef.current)
    draftThreadRef.current = tid
    setComposerText(tid ? loadDraft(tid) : '')
  }, [selectedThread?.id])

  useEffect(() => {
    composerTextRef.current = composerText
    if (draftThreadRef.current) saveDraft(draftThreadRef.current, composerText)
  }, [composerText])

  // beforeId > 0 loads an older page (prepended); otherwise refreshes the
  // newest page and merges so previously loaded history is preserved.
  const loadThreadMessages = useCallback(
    async (tid: string, opts?: { silent?: boolean; beforeId?: number }) => {
      const silent = opts?.silent === true
      const beforeId = opts?.beforeId ?? 0
      const req = beforeId > 0 ? msgEarlierGuard.begin() : msgPageGuard.begin()
      if (!silent && beforeId === 0) setMessagesLoading(true)
      if (beforeId > 0) setMsgsPage((prev) => ({ ...prev, loadingMore: true }))
      try {
        const page = await api.threadMessages(tid, { limit: 200, beforeId: beforeId || undefined, signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setMessages((prev) => mergeById(page.items, prev, (m) => m.id, byMsgOrder))
        setMsgsPage((prev) =>
          beforeId > 0
            ? mergeNextPage(prev, page, (m) => m.id, byMsgOrder)
            : mergeFirstPage(prev, page, (m) => m.id, byMsgOrder),
        )
      } catch (err) {
        if (req.signal.aborted || !req.isCurrent()) return
        if (!silent && beforeId === 0) setMessages([])
        if (beforeId > 0) toast(err instanceof Error ? err.message : '加载更早消息失败', 'err')
      } finally {
        if (req.isCurrent()) {
          if (beforeId > 0) setMsgsPage((prev) => ({ ...prev, loadingMore: false }))
          else setMessagesLoading(false)
        }
      }
    },
    [msgPageGuard, msgEarlierGuard, toast],
  )

  const pendingScrollRestore = useRef<{ height: number; top: number } | null>(null)
  useLayoutEffect(() => {
    const p = pendingScrollRestore.current
    const el = msgScrollRef.current
    if (p && el) {
      pendingScrollRestore.current = null
      el.scrollTop = el.scrollHeight - p.height + p.top
    }
  }, [messages])

  const loadEarlierMessages = useCallback(async () => {
    const tid = activeThreadRef.current
    const beforeId = Number(msgsPage.nextCursor)
    if (!tid || !beforeId || msgsPage.loadingMore) return
    const el = msgScrollRef.current
    if (el) pendingScrollRestore.current = { height: el.scrollHeight, top: el.scrollTop }
    await loadThreadMessages(tid, { beforeId })
  }, [msgsPage.nextCursor, msgsPage.loadingMore, loadThreadMessages])

  const loadThreadBatches = useCallback(
    async (tid: string) => {
      const req = batchGuard.begin()
      try {
        const list = await api.threadBatches(tid, { signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setBatches(Array.isArray(list) ? list : [])
      } catch {
        if (req.isCurrent() && activeThreadRef.current === tid) setBatches([])
      }
    },
    [batchGuard],
  )

  const loadThreadTaskGraphs = useCallback(
    async (tid: string) => {
      const req = dagGuard.begin()
      try {
        const list = await api.threadTaskGraphs(tid, { signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setTaskGraphs(Array.isArray(list) ? list : [])
      } catch {
        if (req.isCurrent() && activeThreadRef.current === tid) setTaskGraphs([])
      }
    },
    [dagGuard],
  )

  const loadThreadWorkflowRuns = useCallback(
    async (tid: string) => {
      const req = wfGuard.begin()
      try {
        const list = await api.threadWorkflowRuns(tid, { signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setWfRuns(Array.isArray(list) ? list : [])
      } catch {
        if (req.isCurrent() && activeThreadRef.current === tid) setWfRuns([])
      }
    },
    [wfGuard],
  )

  const loadThreadRuns = useCallback(
    async (tid: string, opts?: { silent?: boolean }) => {
      const silent = opts?.silent === true
      const req = runPageGuard.begin()
      if (!silent) setRunsLoading(true)
      try {
        const page = await api.runs(tid, { limit: 100, signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setRunsPage((prev) => mergeFirstPage(prev, page, (r) => r.id, byRunOrder))
        void loadThreadBatches(tid)
        void loadThreadTaskGraphs(tid)
        void loadThreadWorkflowRuns(tid)
      } catch {
        if (!silent && req.isCurrent() && activeThreadRef.current === tid) {
          setRunsPage((prev) => ({ ...prev, items: [] }))
        }
      } finally {
        if (req.isCurrent()) setRunsLoading(false)
      }
    },
    [runPageGuard, loadThreadBatches, loadThreadTaskGraphs, loadThreadWorkflowRuns],
  )

  const loadMoreRuns = useCallback(async () => {
    const tid = activeThreadRef.current
    const { nextCursor, hasMore, loadingMore } = runsPage
    if (!tid || !hasMore || !nextCursor || loadingMore) return
    const req = runMoreGuard.begin()
    setRunsPage((prev) => ({ ...prev, loadingMore: true }))
    try {
      const page = await api.runs(tid, { limit: 100, cursor: nextCursor, signal: req.signal })
      if (!req.isCurrent() || activeThreadRef.current !== tid) return
      setRunsPage((prev) => mergeNextPage(prev, page, (r) => r.id, byRunOrder))
    } catch {
      // keep current page; user can retry
    } finally {
      if (req.isCurrent()) setRunsPage((prev) => ({ ...prev, loadingMore: false }))
    }
  }, [runsPage, runMoreGuard])

  const loadApprovals = useCallback(
    async (tid: string, all: boolean, cursor = '') => {
      const guard = all ? apprAllGuard : apprThreadGuard
      const setPage = all ? setAllAppr : setThreadAppr
      const req = guard.begin()
      const isMore = cursor !== ''
      if (isMore) setPage((prev) => ({ ...prev, loadingMore: true }))
      try {
        const page = await api.approvals({
          ...(all ? {} : { threadId: tid }),
          limit: 100,
          cursor: cursor || undefined,
          signal: req.signal,
        })
        if (!req.isCurrent() || (!all && activeThreadRef.current !== tid)) return
        setPage((prev) =>
          isMore
            ? mergeNextPage(prev, page, (a) => a.id, byApprovalOrder)
            : mergeFirstPage(prev, page, (a) => a.id, byApprovalOrder),
        )
      } catch {
        // ignore transient errors; explicit load-more resets its spinner below
      } finally {
        if (req.isCurrent()) setPage((prev) => (prev.loadingMore ? { ...prev, loadingMore: false } : prev))
      }
    },
    [apprAllGuard, apprThreadGuard],
  )

  const loadMoreApprovals = useCallback(() => {
    const page = showAllApprovals ? allAppr : threadAppr
    if (!page.hasMore || !page.nextCursor || page.loadingMore) return
    void loadApprovals(activeThreadRef.current, showAllApprovals, page.nextCursor)
  }, [showAllApprovals, allAppr, threadAppr, loadApprovals])

  const loadDiff = useCallback(
    async (tid: string) => {
      const req = diffGuard.begin()
      setDiffLoading(true)
      setDiffError('')
      try {
        const res = await api.threadDiff(tid, { signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) return
        setDiffData(res)
      } catch (err) {
        if (!req.isCurrent()) return
        setDiffError(err instanceof Error ? err.message : '加载 Diff 失败')
        setDiffData(null)
      } finally {
        if (req.isCurrent()) setDiffLoading(false)
      }
    },
    [diffGuard],
  )

  const loadCleanups = useCallback(async () => {
    setCleanupsLoading(true)
    try {
      const list = await api.cleanups()
      setCleanups(list)
    } catch {
      // keep existing list on transient errors
    } finally {
      setCleanupsLoading(false)
    }
  }, [])

  // Node list (for thread binding) and deferred-cleanup queue load once on mount.
  useEffect(() => {
    let alive = true
    api
      .nodes()
      .then((list) => {
        if (alive) setNodes(list)
      })
      .catch(() => {})
    void loadCleanups()
    return () => {
      alive = false
    }
  }, [loadCleanups])

  const nodeOptions = useMemo(() => {
    const opts: Array<{ value: string; label: string; meta?: string; badge?: string }> = []
    const seen = new Set<string>()
    for (const n of nodes) {
      seen.add(n.id)
      opts.push({
        value: n.id,
        label: n.is_local ? n.name || '本机 (Hub)' : n.name || n.id,
        meta: n.is_local ? 'local' : `${n.id}${n.hostname ? ` · ${n.hostname}` : ''}`,
        badge: n.online ? '在线' : '离线',
      })
    }
    if (!seen.has('local')) {
      opts.unshift({ value: 'local', label: '本机 (Hub)', meta: 'local', badge: '在线' })
    }
    const cur = (bindNodeId || '').trim()
    if (cur && !seen.has(cur)) {
      opts.push({ value: cur, label: cur, meta: cur, badge: '离线' })
    }
    return opts
  }, [nodes, bindNodeId])

  const nodeLabel = useCallback(
    (nodeID: string) => {
      const id = (nodeID || '').trim()
      if (!id) return '未知'
      const n = nodeMap.get(id)
      return n ? (n.is_local ? n.name || '本机 (Hub)' : n.name || n.id) : id
    },
    [nodeMap],
  )

  // Reset per-thread transient state when switching thread
  useEffect(() => {
    activeThreadRef.current = selectedThread?.id || ''
    setOpenLogRunId('')
    setRunLogText('')
    setDiffData(null)
    setDiffError('')
    setMessages([])
    setMsgsPage(emptyPage())
    setRunsPage(emptyPage())
    setRunsLoading(false)
    setBatches([])
    setWfRuns([])
    setTaskGraphs([])
    setThreadAppr(emptyPage())
    if (!selectedThread) return
    void loadThreadMessages(selectedThread.id)
    void loadThreadRuns(selectedThread.id)
    void loadApprovals(selectedThread.id, showAllRef.current)
  }, [selectedThread?.id, loadThreadMessages, loadThreadRuns, loadApprovals])

  useEffect(() => {
    if (!selectedThread) return
    if (activeSubTab === 'diff') {
      void loadDiff(selectedThread.id)
    } else if (activeSubTab === 'approvals') {
      void loadApprovals(selectedThread.id, showAllApprovals)
    }
  }, [selectedThread?.id, activeSubTab, showAllApprovals, loadDiff, loadApprovals])

  // Sync active thread messages/runs silently when overview updates or thread is running
  useEffect(() => {
    if (!selectedThread) return
    const timer = setInterval(() => {
      if (document.hidden) return
      if (activeSubTab === 'messages') {
        void loadThreadMessages(selectedThread.id, { silent: true })
      } else if (activeSubTab === 'runs') {
        void loadThreadRuns(selectedThread.id, { silent: true })
      }
    }, selectedQueueInfo?.running ? 3000 : 10000)
    return () => clearInterval(timer)
  }, [selectedThread?.id, activeSubTab, selectedQueueInfo?.running, loadThreadMessages, loadThreadRuns])

  // Live tail refresh when a run log is expanded
  useEffect(() => {
    if (!openLogRunId) return
    const run = threadRuns.find((r) => r.id === openLogRunId)
    const isLive = run && (run.status === 'running' || run.status === 'waiting_approval' || run.status === 'queued')
    if (!isLive) return
    const timer = setInterval(() => {
      if (document.hidden) return
      const req = logGuard.begin()
      api
        .runLog(openLogRunId, 300, { signal: req.signal })
        .then((res) => {
          if (req.isCurrent() && openLogRunIdRef.current === openLogRunId) {
            setRunLogText(res.log || '(暂无日志输出)')
            // A tail tick supersedes any in-flight initial fetch whose finally
            // can no longer clear the spinner — the newest request owns it.
            setRunLogLoading(false)
          }
        })
        .catch(() => {
          if (req.isCurrent() && openLogRunIdRef.current === openLogRunId) {
            setRunLogLoading(false)
          }
        })
    }, 2500)
    return () => clearInterval(timer)
  }, [openLogRunId, threadRuns, logGuard])

  const openRunLog = useCallback(
    async (runId: string) => {
      setOpenLogRunId(runId)
      setRunLogLoading(true)
      const req = logGuard.begin()
      try {
        const res = await api.runLog(runId, 300, { signal: req.signal })
        if (req.isCurrent() && openLogRunIdRef.current === runId) {
          setRunLogText(res.log || '(暂无日志输出)')
        }
      } catch (err) {
        if (req.isCurrent() && openLogRunIdRef.current === runId) {
          setRunLogText(err instanceof Error ? `读取日志失败: ${err.message}` : '读取日志失败')
        }
      } finally {
        if (req.isCurrent()) setRunLogLoading(false)
      }
    },
    [logGuard],
  )

  async function toggleRunLog(runId: string) {
    if (openLogRunId === runId) {
      setOpenLogRunId('')
      setRunLogText('')
      return
    }
    await openRunLog(runId)
  }

  useEffect(() => {
    if (!focusRunId || activeSubTab !== 'runs') return
    if (!selectedThread || selectedThread.id !== selectedThreadId) return
    void openRunLog(focusRunId)
    onFocusRunHandled?.()
  }, [focusRunId, activeSubTab, selectedThread?.id, selectedThreadId, onFocusRunHandled, openRunLog])

  async function handleSendMessage(e: FormEvent) {
    e.preventDefault()
    if (!selectedThread || !composerText.trim()) return
    setSendingMsg(true)
    // Snapshot the send context: the draft clear below must only touch the
    // composer state that actually produced this request.
    const sentThreadId = selectedThread.id
    const sentRaw = composerText
    const text = sentRaw.trim()
    try {
      await api.sendThreadMessage(sentThreadId, text)
      // The sent text left the draft on ITS thread — clear that key even
      // if the user switched threads mid-flight (the switch effect
      // re-saved the outgoing text under the original thread id).
      saveDraft(sentThreadId, '')
      // Only touch the composer while it still belongs to the sent
      // thread; strip exactly the sent prefix so text typed during the
      // flight survives, and never wipe another thread's draft.
      if (draftThreadRef.current === sentThreadId) {
        const cur = composerTextRef.current
        if (cur === sentRaw) {
          setComposerText('')
        } else if (cur.startsWith(sentRaw)) {
          setComposerText(cur.slice(sentRaw.length))
        }
      }
      toast('指令已发送', 'ok')
      await Promise.all([
        loadThreadMessages(selectedThread.id, { silent: true }),
        loadThreadRuns(selectedThread.id, { silent: true }),
        onRefresh(),
      ])
      msgEndRef.current?.scrollIntoView({ behavior: 'smooth' })
    } catch (err) {
      toast(err instanceof Error ? err.message : '发送失败', 'err')
    } finally {
      setSendingMsg(false)
    }
  }

  async function decideApproval(id: string, decision: 'approve' | 'reject') {
    setBusyAction(true)
    try {
      await api.decideApproval(id, decision)
      toast(decision === 'approve' ? '已批准执行' : '已拒绝请求', 'ok')
      await onRefresh()
      if (selectedThread) {
        await Promise.all([
          loadApprovals(selectedThread.id, showAllApprovals),
          loadThreadRuns(selectedThread.id, { silent: true }),
        ])
      }
    } catch (err) {
      toast(err instanceof Error ? err.message : '操作失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  async function handleStopThread() {
    if (!selectedThread) return
    setBusyAction(true)
    try {
      const res = await api.stopThread(selectedThread.id)
      toast(res.stopped ? '已发送停止信号' : '当前无活跃运行任务', 'ok')
      await Promise.all([onRefresh(), loadThreadRuns(selectedThread.id, { silent: true })])
    } catch (err) {
      toast(err instanceof Error ? err.message : '停止失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  async function handleResetThread() {
    if (!selectedThread) return
    setBusyAction(true)
    try {
      await api.resetThread(selectedThread.id)
      toast('已重置该 Thread 会话', 'ok')
      setResetConfirmOpen(false)
      await Promise.all([
        onRefresh(),
        loadThreadMessages(selectedThread.id, { silent: true }),
        loadThreadRuns(selectedThread.id, { silent: true }),
      ])
    } catch (err) {
      toast(err instanceof Error ? err.message : '重置失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  async function handleDeleteThread() {
    if (!selectedThread) return
    const deletedId = selectedThread.id
    setBusyAction(true)
    try {
      const res = await api.deleteThread(deletedId)
      toast(
        res.cleanup_deferred
          ? '已删除 Thread；执行节点离线，清理记录已保留，节点上线后将自动补清理'
          : '已归档删除 Thread 并清理工作区',
        'ok',
      )
      setDeleteConfirmOpen(false)
      onThreadRemoved(deletedId)
      onSelectThread('')
      await Promise.all([onRefresh(), loadCleanups()])
    } catch (err) {
      toast(err instanceof Error ? err.message : '删除失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  async function handleBindNode() {
    if (!selectedThread || !bindNodeId.trim()) return
    setBusyAction(true)
    try {
      await api.updateThreadNode(selectedThread.id, bindNodeId.trim())
      toast(`已将执行节点绑定为 ${nodeLabel(bindNodeId.trim())}`, 'ok')
      setBindNodeId('')
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '绑定节点失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  async function handleRetryUnknown() {
    if (!selectedThread) return
    setBusyAction(true)
    try {
      await api.retryUnknownThread(selectedThread.id)
      toast('已确认重新执行上一次中断回合', 'ok')
      await Promise.all([
        onRefresh(),
        loadThreadMessages(selectedThread.id, { silent: true }),
        loadThreadRuns(selectedThread.id, { silent: true }),
      ])
    } catch (err) {
      toast(err instanceof Error ? err.message : '重试失败', 'err')
      await onRefresh()
    } finally {
      setBusyAction(false)
    }
  }

  async function handleResolveUnknown() {
    if (!selectedThread) return
    setBusyAction(true)
    try {
      await api.resolveUnknownThread(selectedThread.id)
      toast('已将未知回合标记为已生效，可继续发送新指令', 'ok')
      await Promise.all([
        onRefresh(),
        loadThreadMessages(selectedThread.id, { silent: true }),
        loadThreadRuns(selectedThread.id, { silent: true }),
      ])
    } catch (err) {
      toast(err instanceof Error ? err.message : '确认失败', 'err')
      await onRefresh()
    } finally {
      setBusyAction(false)
    }
  }

  async function handleRetryCleanup(c: PendingCleanup) {
    const picked = (cleanupNodePick[c.id] || c.node_id || '').trim()
    if (!picked) {
      toast('请先为该清理记录指定执行节点', 'err')
      return
    }
    setBusyAction(true)
    try {
      await api.retryCleanup(c.id, picked)
      toast('清理已执行', 'ok')
      await loadCleanups()
    } catch (err) {
      toast(err instanceof Error ? err.message : '清理重试失败', 'err')
      await loadCleanups()
    } finally {
      setBusyAction(false)
    }
  }

  async function handleDeleteCleanupItem(c: PendingCleanup) {
    setBusyAction(true)
    try {
      await api.deleteCleanup(c.id)
      toast('已移除清理记录', 'ok')
      await loadCleanups()
    } catch (err) {
      toast(err instanceof Error ? err.message : '移除失败', 'err')
    } finally {
      setBusyAction(false)
    }
  }

  const displayedApprovalsPage = showAllApprovals ? allAppr : threadAppr
  const displayedApprovals = displayedApprovalsPage.items
  const runningCount = overview?.queue?.threads?.filter((t) => t.running).length || 0

  return (
    <div className="flex-1 min-h-0 flex flex-col md:flex-row">
      {/* Left rail: Thread list */}
      <aside className="w-full md:w-76 lg:w-80 shrink-0 border-b md:border-b-0 md:border-r border-[#E3E8EE] dark:border-slate-800 flex flex-col min-h-0 max-h-[38vh] md:max-h-none bg-white/80 dark:bg-[#0F172A]/80">
        <div className="p-3.5 border-b border-[#E3E8EE] dark:border-slate-800 space-y-2.5">
          <div className="relative">
            <Search className="w-3.5 h-3.5 text-[#8792A2] absolute left-3 top-2.5 pointer-events-none" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="筛选任务 / 分支 / 频道..."
              className="w-full h-8.5 pl-8.5 pr-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-[#F6F9FC] dark:bg-[#0B1120] text-xs text-[#0A2540] dark:text-slate-100 focus:outline-none focus:bg-white dark:focus:bg-[#0F172A] focus:border-[#635BFF] focus:ring-3 focus:ring-[#635BFF]/15 transition-all"
            />
          </div>

          <div className="grid grid-cols-3 gap-1 rounded-xl border border-[#E3E8EE] dark:border-slate-800 bg-[#F6F9FC] dark:bg-[#0B1120] p-1 text-[11px]">
            {(
              [
                { id: 'all', label: `全部 (${threads.length})` },
                { id: 'running', label: `运行 (${runningCount})` },
                { id: 'pending', label: `审批 (${pendingApprovals.length})` },
              ] as const
            ).map((f) => (
              <button
                key={f.id}
                type="button"
                onClick={() => onChangeFilter(f.id)}
                className={`h-6.5 rounded-lg font-medium transition-all cursor-pointer tabular-nums ${
                  threadFilter === f.id
                    ? 'bg-white dark:bg-[#111827] text-[#5851DF] dark:text-[#A5A0FF] shadow-xs'
                    : 'text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white'
                }`}
              >
                {f.label}
              </button>
            ))}
          </div>
        </div>

        <div className="flex-1 overflow-y-auto p-2 space-y-1">
          {filteredThreads.length === 0 ? (
            <div className="p-8 text-center text-xs text-[#697386] dark:text-slate-400">
              {threads.length === 0 ? '暂无 Thread，在 Discord 频道发消息后将自动创建' : '当前筛选条件下无匹配任务'}
            </div>
          ) : (
            filteredThreads.map((t) => {
              const active = selectedThread?.id === t.id
              const ch = channelMap.get(t.channel_id)
              const qi = queueMap.get(t.id)
              const hasPending = pendingApprovals.some((a) => a.thread_id === t.id)
              const isRunning = Boolean(qi?.running)
              const st = threadStatusMeta(t.status, isRunning)
              const badgeTone = hasPending ? 'amber' : isRunning ? 'indigo' : st.tone
              const badgeLabel = hasPending ? '待审批' : isRunning ? (qi?.wait_reason ? '排队中' : '运行中') : st.label

              return (
                <button
                  key={t.id}
                  type="button"
                  onClick={() => onSelectThread(t.id)}
                  className={`w-full text-left px-3 py-2.5 rounded-xl transition-all cursor-pointer ${
                    active
                      ? 'bg-[#635BFF]/[0.09] dark:bg-[#635BFF]/18 shadow-[inset_0_0_0_1px_rgba(99,91,255,0.22)]'
                      : 'hover:bg-[#F6F9FC] dark:hover:bg-slate-800/60'
                  }`}
                >
                  <div className="flex items-start justify-between gap-2">
                    <span
                      className={`text-[13px] font-medium line-clamp-1 ${
                        active ? 'text-[#5851DF] dark:text-[#A5A0FF]' : 'text-[#0A2540] dark:text-slate-100'
                      }`}
                    >
                      {t.title || t.discord_thread_id}
                    </span>
                    <Badge tone={badgeTone} dot pulse={isRunning && !hasPending}>
                      {badgeLabel}
                    </Badge>
                  </div>
                  <div className="mt-1.5 flex items-center justify-between gap-2 text-[11px] leading-none text-[#697386] dark:text-slate-400">
                    <span className="truncate font-mono inline-flex items-center gap-1.5 min-w-0">
                      <span
                        className={`inline-flex items-center gap-1 shrink-0 px-1.5 py-0.5 rounded text-[10px] leading-none ${
                          t.node_id
                            ? 'bg-[#EEF2F6] dark:bg-slate-800 text-[#425466] dark:text-slate-300'
                            : 'bg-amber-100 dark:bg-amber-500/20 text-amber-700 dark:text-amber-300'
                        }`}
                        title={t.node_id ? `执行节点: ${t.node_id}` : '执行节点归属不明'}
                      >
                        <Server className="w-2.5 h-2.5 shrink-0" />
                        {t.node_id || '未知节点'}
                      </span>
                      <span className="truncate leading-normal">
                        #{ch?.name || t.channel_id}
                        {t.branch_name ? ` · ${t.branch_name}` : ''}
                      </span>
                    </span>
                    <span className="shrink-0 font-mono tabular-nums">
                      {t.turns_used}/{t.turn_budget || '-'} · {fmtRelTime(t.updated_at)}
                    </span>
                  </div>
                </button>
              )
            })
          )}
          {threadsHasMore && (
            <button
              type="button"
              disabled={threadsLoadingMore}
              onClick={() => void onLoadMoreThreads()}
              className="w-full mt-1 px-3 py-2 rounded-xl border border-dashed border-[#D8DEE6] dark:border-slate-700 text-[11px] font-medium text-[#697386] dark:text-slate-400 hover:text-[#5851DF] dark:hover:text-[#A5A0FF] hover:border-[#635BFF]/40 cursor-pointer transition-colors disabled:opacity-50"
            >
              {threadsLoadingMore ? '加载中…' : '加载更早的 Thread'}
            </button>
          )}
        </div>

        {cleanups.length > 0 && (
          <div className="border-t border-[#E3E8EE] dark:border-slate-800 p-2 space-y-1.5 max-h-56 overflow-y-auto">
            <div className="px-2 pt-1.5 pb-1 flex items-center justify-between">
              <span className="text-[10px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500 inline-flex items-center gap-1">
                <HardDriveDownload className="w-3 h-3" />
                待清理工作区 ({cleanups.length})
              </span>
              <button
                type="button"
                onClick={() => void loadCleanups()}
                disabled={cleanupsLoading}
                title="刷新清理队列"
                className="text-[#8792A2] hover:text-[#635BFF] dark:hover:text-[#A5A0FF] cursor-pointer disabled:opacity-50"
              >
                <RefreshCw className={`w-3 h-3 ${cleanupsLoading ? 'animate-spin' : ''}`} />
              </button>
            </div>
            {cleanups.map((c) => {
              const picked = cleanupNodePick[c.id] ?? c.node_id
              const needsPick = !c.node_id
              return (
                <div
                  key={c.id}
                  className="rounded-xl border border-amber-200/80 dark:border-amber-500/25 bg-amber-50/60 dark:bg-amber-500/[0.07] px-2.5 py-2"
                >
                  <div className="flex items-center gap-1.5 text-[11px] font-medium text-[#0A2540] dark:text-slate-200">
                    <Server className="w-3 h-3 text-amber-600 dark:text-amber-400 shrink-0" />
                    <span className="font-mono truncate">{c.node_id || '未知节点'}</span>
                    <span className="text-[#8792A2] dark:text-slate-500">·</span>
                    <span className="font-mono text-[10px] text-[#697386] dark:text-slate-400 truncate" title={c.workspace_path}>
                      {c.workspace_path}
                    </span>
                  </div>
                  {c.last_error && (
                    <div className="mt-1 text-[10px] font-mono text-rose-600 dark:text-rose-400 truncate" title={c.last_error}>
                      {c.last_error}
                    </div>
                  )}
                  <div className="mt-1.5 flex items-center gap-1.5">
                    {needsPick ? (
                      <select
                        value={picked}
                        onChange={(e) => setCleanupNodePick((prev) => ({ ...prev, [c.id]: e.target.value }))}
                        className="flex-1 h-6.5 min-w-0 rounded-md border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-[#0B1120] px-1.5 text-[10px] text-[#0A2540] dark:text-slate-100"
                      >
                        <option value="">选择节点…</option>
                        {nodeOptions.map((o) => (
                          <option key={o.value} value={o.value}>
                            {o.label}
                          </option>
                        ))}
                      </select>
                    ) : (
                      <span className="flex-1" />
                    )}
                    <button
                      type="button"
                      disabled={busyAction || (needsPick && !picked)}
                      onClick={() => void handleRetryCleanup(c)}
                      className="h-6.5 px-2 rounded-md border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-[10px] font-medium text-[#425466] dark:text-slate-200 hover:border-emerald-400 hover:text-emerald-600 dark:hover:text-emerald-400 cursor-pointer disabled:opacity-40 transition-colors"
                    >
                      重试
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleDeleteCleanupItem(c)}
                      title="忽略并移除该清理记录"
                      className="h-6.5 px-2 rounded-md border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-[10px] font-medium text-[#697386] dark:text-slate-400 hover:text-rose-600 dark:hover:text-rose-400 cursor-pointer disabled:opacity-40 transition-colors"
                    >
                      忽略
                    </button>
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </aside>

      {/* Right pane: Selected thread detail */}
      <section className="flex-1 min-w-0 flex flex-col min-h-0 bg-[#F6F9FC] dark:bg-[#0B1120]">
        {!selectedThread ? (
          <div className="flex-1 flex flex-col items-center justify-center p-8 text-center">
            <div className="text-sm font-semibold text-[#0A2540] dark:text-slate-200">未选择任务 Thread</div>
            <p className="mt-1.5 text-xs text-[#697386] dark:text-slate-400 max-w-md">
              在左侧选择一条 Thread 后，可实时查看对话流、执行日志、按文件折叠的 Diff 审阅以及审批记录。
            </p>
          </div>
        ) : (
          <Tabs.Root
            value={activeSubTab}
            onValueChange={(v) => onChangeSubTab(v as WorkbenchSubTab)}
            className="flex-1 min-h-0 flex flex-col"
          >
            {/* Thread Header */}
            <div className="px-6 py-4 border-b border-[#E3E8EE] dark:border-slate-800 bg-white dark:bg-[#0F172A]">
              <div className="max-w-5xl mx-auto w-full flex flex-wrap items-center justify-between gap-3">
                <div className="min-w-0">
                  <div className="flex items-center gap-2.5">
                    <h2 className="text-base font-semibold tracking-tight text-[#0A2540] dark:text-white truncate">
                      {selectedThread.title || selectedThread.discord_thread_id}
                    </h2>
                    <Badge
                      tone={selectedQueueInfo?.running ? 'indigo' : threadStatusMeta(selectedThread.status, false).tone}
                      dot
                      pulse={Boolean(selectedQueueInfo?.running)}
                    >
                      {selectedQueueInfo?.running
                        ? selectedQueueInfo.wait_reason
                          ? `排队: ${selectedQueueInfo.wait_reason}`
                          : `运行中 (${selectedQueueInfo.active_agent || 'agent'})`
                        : threadStatusMeta(selectedThread.status, false).label}
                    </Badge>
                  </div>
                  <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-[#697386] dark:text-slate-400 font-mono">
                    <span>#{channelMap.get(selectedThread.channel_id)?.name || selectedThread.channel_id}</span>
                    {selectedThread.branch_name && (
                      <span className="inline-flex items-center gap-1">
                        <GitBranch className="w-3 h-3 text-[#635BFF] dark:text-[#8B85FF]" />
                        {selectedThread.branch_name}
                        {selectedThread.base_ref ? ` ← ${selectedThread.base_ref}` : ''}
                      </span>
                    )}
                    <span className="tabular-nums">
                      轮次 {selectedThread.turns_used}/{selectedThread.turn_budget || '-'}
                    </span>
                    <span
                      className={`inline-flex items-center gap-1 ${selectedThread.node_id ? '' : 'text-amber-600 dark:text-amber-400 font-medium'}`}
                      title={
                        selectedThread.workspace_path
                          ? `${selectedThread.node_id || '未知节点'}:${selectedThread.workspace_path}`
                          : selectedThread.node_id
                            ? `执行节点: ${selectedThread.node_id}`
                            : '执行节点归属不明'
                      }
                    >
                      <Server className="w-3 h-3" />
                      节点 {nodeLabel(selectedThread.node_id)}
                      {selectedThread.workspace_path && (
                        <span className="max-w-[220px] truncate text-[#8792A2] dark:text-slate-500">
                          ({selectedThread.workspace_path})
                        </span>
                      )}
                    </span>
                  </div>
                </div>

                <div className="flex items-center gap-2">
                  {diffData?.compare_url && activeSubTab === 'diff' && (
                    <a
                      href={diffData.compare_url}
                      target="_blank"
                      rel="noreferrer"
                      className="h-8 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-[#F6F9FC] dark:hover:bg-slate-800 inline-flex items-center gap-1.5 shadow-[0_1px_1px_rgba(10,37,64,0.03)] transition-colors"
                    >
                      Compare
                      <ExternalLink className="w-3 h-3" />
                    </a>
                  )}
                  <button
                    type="button"
                    disabled={busyAction}
                    onClick={handleStopThread}
                    className="h-8 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-[#F6F9FC] dark:hover:bg-slate-800 inline-flex items-center gap-1.5 shadow-[0_1px_1px_rgba(10,37,64,0.03)] cursor-pointer transition-colors"
                  >
                    <Square className="w-3 h-3" />
                    停止
                  </button>
                  <button
                    type="button"
                    disabled={busyAction}
                    onClick={() => setResetConfirmOpen(true)}
                    className="h-8 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-[#F6F9FC] dark:hover:bg-slate-800 inline-flex items-center gap-1.5 shadow-[0_1px_1px_rgba(10,37,64,0.03)] cursor-pointer transition-colors"
                  >
                    <RotateCcw className="w-3 h-3" />
                    重置
                  </button>
                  <button
                    type="button"
                    disabled={busyAction}
                    onClick={() => setDeleteConfirmOpen(true)}
                    title="归档删除并清理 Worktree"
                    className="h-8 w-8 rounded-lg border border-rose-200 dark:border-rose-500/30 text-rose-600 dark:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 inline-flex items-center justify-center cursor-pointer transition-colors"
                  >
                    <Trash2 className="w-3.5 h-3.5" />
                  </button>
                </div>
              </div>
            </div>

            {/* Inline pending approval banner (only for current thread) */}
            {selectedPendingApproval && (
              <div className="px-6 py-3 border-b border-amber-200 dark:border-amber-500/25 bg-amber-50/90 dark:bg-amber-500/10 flex flex-wrap items-center justify-between gap-3">
                <div className="flex items-center gap-2 min-w-0">
                  <ShieldAlert className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0" />
                  <span className="text-xs text-[#0A2540] dark:text-slate-100 font-mono truncate">
                    {selectedPendingApproval.action_desc}
                  </span>
                </div>
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={busyAction}
                    onClick={() => decideApproval(selectedPendingApproval.id, 'approve')}
                    className="h-7.5 px-3 rounded-lg bg-emerald-600 text-white text-xs font-medium hover:bg-emerald-500 shadow-xs cursor-pointer transition-colors"
                  >
                    批准执行
                  </button>
                  <button
                    type="button"
                    disabled={busyAction}
                    onClick={() => decideApproval(selectedPendingApproval.id, 'reject')}
                    className="h-7.5 px-3 rounded-lg border border-amber-300/80 dark:border-white/15 bg-white dark:bg-slate-800 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-amber-50 dark:hover:bg-slate-700 cursor-pointer transition-colors"
                  >
                    拒绝
                  </button>
                </div>
              </div>
            )}

            {/* Unknown execution node banner (legacy threads with empty node_id) */}
            {selectedThread.node_id === '' && (
              <div className="px-6 py-3 border-b border-sky-200 dark:border-sky-500/25 bg-sky-50/90 dark:bg-sky-500/10">
                <div className="max-w-5xl mx-auto w-full flex flex-wrap items-center justify-between gap-3">
                  <div className="flex items-center gap-2 min-w-0">
                    <Unlink className="w-4 h-4 text-sky-600 dark:text-sky-400 shrink-0" />
                    <span className="text-xs text-[#0A2540] dark:text-slate-100">
                      该存量 Thread 的执行节点归属不明，已暂停执行。请绑定节点后继续。
                    </span>
                  </div>
                  <div className="flex items-center gap-2">
                    <select
                      value={bindNodeId}
                      onChange={(e) => setBindNodeId(e.target.value)}
                      className="h-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-[#0B1120] px-2.5 text-xs text-[#0A2540] dark:text-slate-100"
                    >
                      <option value="">选择执行节点…</option>
                      {nodeOptions.map((o) => (
                        <option key={o.value} value={o.value}>
                          {o.label}{o.badge ? ` (${o.badge})` : ''}
                        </option>
                      ))}
                    </select>
                    <button
                      type="button"
                      disabled={busyAction || !bindNodeId}
                      onClick={() => void handleBindNode()}
                      className="h-8 px-3 rounded-lg bg-[#5851DF] text-white text-xs font-medium hover:bg-[#4B44D4] shadow-xs cursor-pointer transition-colors disabled:opacity-50"
                    >
                      绑定并继续
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Outcome-unknown banner: last turn's result is uncertain after node disconnect */}
            {selectedThread.status === 'outcome_unknown' && (
              <div className="px-6 py-3 border-b border-amber-300 dark:border-amber-500/30 bg-amber-100/80 dark:bg-amber-500/15">
                <div className="max-w-5xl mx-auto w-full flex flex-wrap items-center justify-between gap-3">
                  <div className="flex items-center gap-2 min-w-0">
                    <ShieldAlert className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0" />
                    <span className="text-xs text-[#0A2540] dark:text-slate-100">
                      上一回合在执行节点断线时结果未知，已阻止自动重跑。请确认后再继续。
                    </span>
                  </div>
                  <div className="flex items-center gap-2">
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleRetryUnknown()}
                      className="h-8 px-3 rounded-lg bg-amber-600 text-white text-xs font-medium hover:bg-amber-500 shadow-xs cursor-pointer transition-colors disabled:opacity-50"
                    >
                      确认重试
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleResolveUnknown()}
                      className="h-8 px-3 rounded-lg border border-amber-400/80 dark:border-white/15 bg-white dark:bg-slate-800 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-amber-50 dark:hover:bg-slate-700 cursor-pointer transition-colors disabled:opacity-50"
                    >
                      标记已处理
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Sub-navigation tabs */}
            <div className="px-6 py-2.5 border-b border-[#E3E8EE] dark:border-slate-800 bg-white/80 dark:bg-[#0F172A]/80">
              <div className="max-w-5xl mx-auto w-full flex items-center justify-between gap-3">
                <Tabs.List className="inline-flex items-center gap-1 p-1 rounded-xl bg-[#F6F9FC] dark:bg-[#0B1120] border border-[#E3E8EE] dark:border-slate-800">
                  <Tabs.Trigger
                    value="messages"
                    className="px-3 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#5851DF] dark:data-[state=active]:text-[#A5A0FF] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1.5 transition-all"
                  >
                    <MessageSquare className="w-3.5 h-3.5" />
                    对话流 ({messages.length})
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="runs"
                    className="px-3 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#5851DF] dark:data-[state=active]:text-[#A5A0FF] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1.5 transition-all"
                  >
                    <Play className="w-3.5 h-3.5" />
                    执行记录 ({threadRuns.length})
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="diff"
                    className="px-3 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#5851DF] dark:data-[state=active]:text-[#A5A0FF] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1.5 transition-all"
                  >
                    <FileDiff className="w-3.5 h-3.5" />
                    Diff 审阅
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="approvals"
                    className="px-3 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#5851DF] dark:data-[state=active]:text-[#A5A0FF] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1.5 transition-all"
                  >
                    <ShieldAlert className="w-3.5 h-3.5" />
                    审批 ({threadAppr.items.length})
                  </Tabs.Trigger>
                </Tabs.List>

                {activeSubTab === 'diff' && (
                  <button
                    type="button"
                    onClick={() => void loadDiff(selectedThread.id)}
                    className="text-xs font-medium text-[#635BFF] dark:text-[#A5A0FF] hover:underline inline-flex items-center gap-1 cursor-pointer"
                  >
                    <RefreshCw className={`w-3 h-3 ${diffLoading ? 'animate-spin' : ''}`} />
                    刷新 Diff
                  </button>
                )}
              </div>
            </div>

            {/* Messages tab */}
            <Tabs.Content value="messages" className="flex-1 min-h-0 flex flex-col focus:outline-none">
              <div ref={msgScrollRef} className="flex-1 overflow-y-auto p-6">
                <div className="max-w-5xl mx-auto w-full space-y-3.5">
                  {msgsPage.hasMore && (
                    <div className="flex justify-center pb-1">
                      <button
                        type="button"
                        disabled={msgsPage.loadingMore}
                        onClick={() => void loadEarlierMessages()}
                        className="px-3 py-1.5 rounded-lg border border-dashed border-[#D8DEE6] dark:border-slate-700 text-[11px] font-medium text-[#697386] dark:text-slate-400 hover:text-[#5851DF] dark:hover:text-[#A5A0FF] hover:border-[#635BFF]/40 cursor-pointer transition-colors disabled:opacity-50"
                      >
                        {msgsPage.loadingMore ? '加载中…' : '加载更早的消息'}
                      </button>
                    </div>
                  )}
                  {messagesLoading ? (
                    <div className="py-12 text-center text-xs text-[#697386]">正在加载对话流...</div>
                  ) : messages.length === 0 ? (
                    <div className="py-12 text-center text-xs text-[#697386]">暂无对话消息</div>
                  ) : (
                    messages.map((m) => {
                      const isHuman = m.author_type === 'human'
                      const isSystem = m.author_type === 'system'
                      const ag = !isHuman && !isSystem ? agentMap.get(m.author_id) : undefined
                      return (
                        <div
                          key={m.id}
                          className={`rounded-2xl border p-4 ${
                            isHuman
                              ? 'border-[#635BFF]/20 bg-[#635BFF]/[0.04] dark:bg-[#635BFF]/10'
                              : isSystem
                                ? 'border-[#E3E8EE] dark:border-slate-800 bg-[#F6F9FC] dark:bg-slate-900/60'
                                : 'stripe-card'
                          }`}
                        >
                          <div className="flex items-center justify-between gap-2 mb-2">
                            <div className="flex items-baseline gap-2 text-xs">
                              <span className="inline-flex items-center gap-1.5">
                                {isHuman ? (
                                  <User className="w-3.5 h-3.5 text-[#635BFF] dark:text-[#A5A0FF]" />
                                ) : (
                                  <Bot className="w-3.5 h-3.5 text-[#697386] dark:text-slate-400" />
                                )}
                                <span className="font-semibold text-[#0A2540] dark:text-slate-100">
                                  {isHuman ? 'Human' : isSystem ? 'System' : ag?.name || m.author_id}
                                </span>
                              </span>
                              {!isHuman && !isSystem && (
                                <span className="font-mono text-xs text-[#697386] dark:text-slate-400">@{m.author_id}</span>
                              )}
                            </div>
                            <span className="font-mono text-[11px] text-[#8792A2] dark:text-slate-500">{fmtTime(m.created_at)}</span>
                          </div>
                          <div className="text-[13px] leading-relaxed text-[#425466] dark:text-slate-200 whitespace-pre-wrap break-words">
                            {m.content}
                          </div>
                        </div>
                      )
                    })
                  )}
                  <div ref={msgEndRef} />
                </div>
              </div>

              <form
                onSubmit={handleSendMessage}
                className="shrink-0 border-t border-[#E3E8EE] dark:border-slate-800 bg-white dark:bg-[#0F172A] px-6 py-3.5"
              >
                <div className="max-w-5xl mx-auto w-full flex items-center gap-2.5">
                  <input
                    type="text"
                    value={composerText}
                    onChange={(e) => setComposerText(e.target.value)}
                    placeholder="发送消息追问 Agent，或输入 !status / !stop / !remember ..."
                    className="flex-1 h-10 px-3.5 rounded-xl border border-[#D8DEE6] dark:border-slate-700 bg-[#F6F9FC] dark:bg-[#0B1120] text-xs text-[#0A2540] dark:text-slate-100 focus:outline-none focus:bg-white dark:focus:bg-[#0F172A] focus:border-[#635BFF] focus:ring-3 focus:ring-[#635BFF]/15 transition-all"
                  />
                  <button
                    type="submit"
                    disabled={sendingMsg || !composerText.trim()}
                    className="h-10 px-4 rounded-xl bg-[#635BFF] hover:bg-[#5851DF] text-white text-xs font-medium shadow-[0_1px_2px_rgba(99,91,255,0.3)] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                  >
                    <Send className="w-3.5 h-3.5" />
                    发送
                  </button>
                </div>
              </form>
            </Tabs.Content>

            {/* Runs tab */}
            <Tabs.Content value="runs" className="flex-1 overflow-y-auto p-6 focus:outline-none">
              <div className="max-w-5xl mx-auto w-full space-y-3.5">
                <ExecutionViz
                  runs={threadRuns}
                  batches={batches}
                  graphs={taskGraphs}
                  agents={agents}
                  nodeLabel={nodeLabel}
                  fetchRunLog={async (id) => (await api.runLog(id, 300)).log}
                  hasMoreRuns={runsPage.hasMore}
                  loading={runsLoading}
                  resetKey={selectedThread?.id}
                />
                {wfRuns.length > 0 && (
                  <div className="space-y-2">
                    <div className="text-[11px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500">
                      自动化验证
                    </div>
                    {wfRuns.map((wr) => {
                      const st = wfRunStatusMeta(wr.status)
                      const live = wr.status === 'queued' || wr.status === 'running'
                      return (
                        <div key={wr.id} className="stripe-card px-4 py-3">
                          <div className="flex flex-wrap items-center justify-between gap-2">
                            <div className="flex items-center gap-2.5 min-w-0">
                              <Badge tone={st.tone} dot pulse={live}>
                                {st.label}
                              </Badge>
                              <span className="text-[13px] font-semibold text-[#0A2540] dark:text-slate-100 font-mono">
                                {wr.task_name}
                              </span>
                              {wr.exit_code !== 0 && wr.status !== 'queued' && wr.status !== 'running' && (
                                <span className="font-mono text-[11px] text-rose-500">exit {wr.exit_code}</span>
                              )}
                            </div>
                            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-[#697386] dark:text-slate-400">
                              <span className="font-mono tabular-nums">{fmtDuration(wr.duration_ms)}</span>
                              <span className="font-mono text-[11px]">{nodeLabel(wr.node_id)}</span>
                              <span className="font-mono text-[11px]">{fmtTime(wr.started_at || wr.created_at)}</span>
                            </div>
                          </div>
                          {wr.output_tail && (
                            <pre className="mt-2 text-[11px] leading-relaxed font-mono text-[#425466] dark:text-slate-400 bg-[#F6F9FC] dark:bg-slate-900/60 rounded-lg px-3 py-2 overflow-x-auto max-h-40 overflow-y-auto whitespace-pre-wrap break-all">
                              {wr.output_tail}
                            </pre>
                          )}
                        </div>
                      )
                    })}
                  </div>
                )}
                {batches.length > 0 && (
                  <div className="space-y-2">
                    <div className="text-[11px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500">
                      批次统计
                    </div>
                    {batches.map((b) => (
                      <BatchStatsCard key={b.id} batch={b} agentMap={agentMap} />
                    ))}
                  </div>
                )}
                {taskGraphs.length > 0 && (
                  <div className="space-y-2">
                    <div className="text-[11px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500">
                      任务图
                    </div>
                    {taskGraphs.map((g) => (
                      <TaskGraphCard key={g.id} graph={g} agentMap={agentMap} nodeLabel={nodeLabel} />
                    ))}
                  </div>
                )}
                {runsLoading ? (
                  <div className="py-12 text-center text-xs text-[#697386]">正在加载执行记录...</div>
                ) : threadRuns.length === 0 ? (
                  <div className="py-12 text-center text-xs text-[#697386]">该 Thread 暂无执行记录</div>
                ) : (
                  threadRuns.map((run) => {
                    const st = runStatusMeta(run.status)
                    const ag = agentMap.get(run.agent_id)
                    const isLogOpen = openLogRunId === run.id
                    const isLive = run.status === 'running' || run.status === 'waiting_approval'
                    return (
                      <div key={run.id} className="stripe-card overflow-hidden" data-testid={`run-card-${run.id}`}>
                        <div className="px-4 py-3.5 flex flex-wrap items-center justify-between gap-2">
                          <div className="flex items-center gap-2.5 min-w-0">
                            <Badge tone={st.tone} dot pulse={isLive}>
                              {st.label}
                            </Badge>
                            <span className="text-[13px] font-semibold text-[#0A2540] dark:text-slate-100">
                              {ag?.name || run.agent_id}
                            </span>
                            {run.is_repair && <Badge tone="amber">修复轮</Badge>}
                            {run.batch_id && <Badge tone="sky" title={run.batch_id}>批次</Badge>}
                            {run.metrics?.action_parse === 'local' && <Badge tone="emerald" title="动作块经本地确定性修复，未额外调用模型">本地修复</Badge>}
                            {run.action && <span className="font-mono text-xs text-[#697386] dark:text-slate-400">{run.action}</span>}
                          </div>

                          <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5 text-xs text-[#697386] dark:text-slate-400 min-w-0">
                            <span className="font-mono tabular-nums shrink-0 whitespace-nowrap">{fmtDuration(run.duration_ms)}</span>
                            {run.token_usage && (() => {
                              const tu = fmtTokenUsage(run.token_usage)
                              return (
                                <span title={tu.title} className="font-mono tabular-nums truncate max-w-[260px]">
                                  {tu.label}
                                </span>
                              )
                            })()}
                            <span className="font-mono text-[11px] shrink-0 whitespace-nowrap">{fmtTime(run.started_at)}</span>
                            <button
                              type="button"
                              onClick={() => void toggleRunLog(run.id)}
                              className="h-7.5 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-xs font-medium text-[#425466] dark:text-slate-200 hover:border-[#635BFF]/40 hover:text-[#635BFF] dark:hover:text-[#A5A0FF] inline-flex items-center shrink-0 whitespace-nowrap cursor-pointer transition-colors"
                            >
                              {isLogOpen ? '收起日志' : isLive ? '实时日志' : '查看日志'}
                            </button>
                          </div>
                        </div>

                        <RunStageMetrics run={run} />

                        {run.error_msg && (
                          <div className="px-4 pb-3.5 text-xs text-rose-600 dark:text-rose-400 font-mono whitespace-pre-wrap">{run.error_msg}</div>
                        )}

                        {isLogOpen && (
                          <div className="border-t border-[#E3E8EE] dark:border-slate-800 bg-[#0A2540] text-slate-200 p-4">
                            {runLogLoading ? (
                              <div className="text-xs text-slate-400">加载日志中...</div>
                            ) : (
                              <pre className="text-[11.5px] leading-relaxed font-mono overflow-x-auto max-h-96 overflow-y-auto whitespace-pre-wrap break-all">
                                {runLogText}
                              </pre>
                            )}
                          </div>
                        )}
                      </div>
                    )
                  })
                )}
                {runsPage.hasMore && (
                  <div className="flex justify-center pt-1">
                    <button
                      type="button"
                      disabled={runsPage.loadingMore}
                      onClick={() => void loadMoreRuns()}
                      className="px-3 py-1.5 rounded-lg border border-dashed border-[#D8DEE6] dark:border-slate-700 text-[11px] font-medium text-[#697386] dark:text-slate-400 hover:text-[#5851DF] dark:hover:text-[#A5A0FF] hover:border-[#635BFF]/40 cursor-pointer transition-colors disabled:opacity-50"
                    >
                      {runsPage.loadingMore ? '加载中…' : '加载更早的执行记录'}
                    </button>
                  </div>
                )}
              </div>
            </Tabs.Content>

            {/* Diff tab */}
            <Tabs.Content value="diff" className="flex-1 overflow-y-auto p-6 focus:outline-none">
              <div className="max-w-5xl mx-auto w-full space-y-4">
                {diffLoading ? (
                  <div className="py-12 text-center text-xs text-[#697386]">正在读取工作区变更...</div>
                ) : diffError ? (
                  <div className="rounded-2xl border border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-500/10 p-4 text-xs text-rose-700 dark:text-rose-300">{diffError}</div>
                ) : !diffData || selectedThread.workspace_type !== 'worktree' ? (
                  <div className="py-12 text-center text-xs text-[#697386]">该 Thread 未关联 Git 工作区</div>
                ) : (
                  <>
                    {diffData.node_error && (
                      <div className="rounded-2xl border border-amber-200 dark:border-amber-500/30 bg-amber-50 dark:bg-amber-500/10 p-4 text-xs text-amber-800 dark:text-amber-300">
                        <div className="font-semibold mb-1">无法采集 Diff</div>
                        <div className="font-mono text-[11px] whitespace-pre-wrap opacity-90">{diffData.node_error}</div>
                      </div>
                    )}

                    {diffData.diff.dirty && (
                      <div className="rounded-2xl border border-amber-200 dark:border-amber-500/30 bg-amber-50 dark:bg-amber-500/10 p-4 text-xs text-amber-800 dark:text-amber-300">
                        <div className="font-semibold mb-1">工作区存在未提交变更</div>
                        {diffData.diff.dirty_status && (
                          <pre className="font-mono text-[11px] whitespace-pre-wrap opacity-90">{diffData.diff.dirty_status}</pre>
                        )}
                      </div>
                    )}

                    {diffData.diff.commits && (
                      <div>
                        <div className="text-xs font-semibold text-[#425466] dark:text-slate-300 mb-2">提交记录</div>
                        <pre className="stripe-card p-4 text-xs font-mono text-[#0A2540] dark:text-slate-200 overflow-x-auto">
                          {diffData.diff.commits}
                        </pre>
                      </div>
                    )}

                    {diffData.diff.patch ? (
                      <DiffViewer patch={diffData.diff.patch} truncated={diffData.diff.truncated} />
                    ) : (
                      !diffData.diff.dirty && !diffData.node_error && (
                        <div className="py-8 text-center text-xs text-[#697386]">当前分支相对基线无代码差异</div>
                      )
                    )}
                  </>
                )}
              </div>
            </Tabs.Content>

            {/* Approvals tab */}
            <Tabs.Content value="approvals" className="flex-1 overflow-y-auto p-6 focus:outline-none">
              <div className="max-w-5xl mx-auto w-full space-y-3.5">
                <div className="flex items-center justify-between">
                  <span className="text-xs text-[#697386] dark:text-slate-400">
                    {showAllApprovals ? '显示全局审批记录' : '仅显示当前 Thread 审批记录'}
                  </span>
                  <button
                    type="button"
                    onClick={() => setShowAllApprovals((v) => !v)}
                    className="text-xs font-medium text-[#635BFF] dark:text-[#A5A0FF] hover:underline cursor-pointer"
                  >
                    {showAllApprovals ? '仅看当前 Thread' : '查看全局记录'}
                  </button>
                </div>

                {displayedApprovals.length === 0 ? (
                  <div className="py-12 text-center text-xs text-[#697386]">暂无审批记录</div>
                ) : (
                  displayedApprovals.map((ap) => {
                    const st = approvalStatusMeta(ap.status)
                    return (
                      <div
                        key={ap.id}
                        className="stripe-card p-4 flex flex-wrap items-center justify-between gap-3"
                      >
                        <div className="min-w-0 flex-1 space-y-1.5">
                          <div className="flex items-center gap-2">
                            <Badge tone={st.tone} dot>
                              {st.label}
                            </Badge>
                            <span className="font-mono text-[11px] text-[#8792A2] dark:text-slate-400">{fmtTime(ap.created_at)}</span>
                          </div>
                          <div className="text-xs font-mono text-[#0A2540] dark:text-slate-200 break-all">
                            {ap.action_desc}
                          </div>
                        </div>
                        {ap.status === 'pending' && (
                          <div className="flex items-center gap-2">
                            <button
                              type="button"
                              disabled={busyAction}
                              onClick={() => decideApproval(ap.id, 'approve')}
                              className="h-8 px-3.5 rounded-lg bg-emerald-600 text-white text-xs font-medium hover:bg-emerald-500 shadow-xs cursor-pointer transition-colors"
                            >
                              批准
                            </button>
                            <button
                              type="button"
                              disabled={busyAction}
                              onClick={() => decideApproval(ap.id, 'reject')}
                              className="h-8 px-3.5 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-[#F6F9FC] dark:hover:bg-slate-700 cursor-pointer transition-colors"
                            >
                              拒绝
                            </button>
                          </div>
                        )}
                      </div>
                    )
                  })
                )}
                {displayedApprovalsPage.hasMore && (
                  <div className="flex justify-center pt-1">
                    <button
                      type="button"
                      disabled={displayedApprovalsPage.loadingMore}
                      onClick={loadMoreApprovals}
                      className="px-3 py-1.5 rounded-lg border border-dashed border-[#D8DEE6] dark:border-slate-700 text-[11px] font-medium text-[#697386] dark:text-slate-400 hover:text-[#5851DF] dark:hover:text-[#A5A0FF] hover:border-[#635BFF]/40 cursor-pointer transition-colors disabled:opacity-50"
                    >
                      {displayedApprovalsPage.loadingMore ? '加载中…' : '加载更多审批记录'}
                    </button>
                  </div>
                )}
              </div>
            </Tabs.Content>
          </Tabs.Root>
        )}
      </section>

      <ConfirmDialog
        open={resetConfirmOpen}
        onOpenChange={setResetConfirmOpen}
        title="重置 Thread 会话"
        description="将清空该 Thread 下所有 Agent 的会话上下文并重置轮次计数，后续消息会开启全新上下文。此操作不可撤销。"
        confirmText="确认重置"
        danger
        busy={busyAction}
        onConfirm={handleResetThread}
      />

      <ConfirmDialog
        open={deleteConfirmOpen}
        onOpenChange={setDeleteConfirmOpen}
        title="归档删除 Thread"
        description={`将删除「${selectedThread?.title}」的运行/审批记录，并自动执行 git worktree remove 清理对应的工作区目录。此操作不可撤销。`}
        confirmText="确认删除"
        danger
        busy={busyAction}
        onConfirm={handleDeleteThread}
      />
    </div>
  )
}
