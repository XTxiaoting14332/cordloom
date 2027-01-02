import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import * as Tabs from '@radix-ui/react-tabs'
import {
  ArrowLeft,
  Bot,
  ChevronDown,
  ClipboardCheck,
  ExternalLink,
  FileDiff,
  GitBranch,
  HardDriveDownload,
  Kanban,
  MessageSquare,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  Server,
  ShieldAlert,
  Square,
  Terminal,
  Trash2,
  Unlink,
  User,
  Workflow,
} from 'lucide-react'
import { api } from '../api'
import { DiffViewer } from '../components/DiffViewer'
import { ExecutionViz } from '../components/ExecutionViz'
import { TaskBoard } from '../components/TaskBoard'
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
export type RunsSection = 'logs' | 'viz' | 'board' | 'verify'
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
    return <div className="px-4 pb-3 text-[11px] text-[#697386] dark:text-[#768191]">分阶段耗时：无记录（该运行早于指标采集）</div>
  }
  const stages: Array<[string, string]> = [
    ['排队', fmtMetric(m.queue_ms)],
    ['会话准备', fmtMetric(m.prepare_ms)],
    ['首个文本', m.first_event_seen ? fmtMetric(m.first_event_ms) : '无文本'],
    ['审批等待', fmtMetric(m.approval_wait_ms)],
    ['交棒', fmtMetric(m.handoff_ms)],
  ]
  return (
    <div className="px-3.5 pb-3 md:px-4 flex flex-wrap items-center gap-x-3.5 gap-y-1 text-[11px] text-[#697386] dark:text-[#A3ADB9]" title={RUN_METRICS_TITLE}>
      {stages.map(([label, v]) => (
        <span key={label} className="inline-flex items-baseline gap-1">
          <span className="text-[#697386] dark:text-[#768191]">{label}</span>
          <span className="font-mono tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{v}</span>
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
    <div className="stripe-card px-3.5 py-3 md:px-4 space-y-2 min-w-0">
      <div className="flex flex-wrap items-center gap-x-2 gap-y-1 min-w-0">
        <Badge tone={meta.tone} dot={batch.status === 'active'}>
          {meta.label}
        </Badge>
        <span className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0 flex-1" title={batch.goal}>
          {batch.goal || batch.id}
        </span>
        {owner && <span className="text-[11px] text-[#697386] dark:text-[#A3ADB9] shrink-0">@{owner.name}</span>}
        <span className="ml-auto font-mono text-[11px] text-[#697386] dark:text-[#768191] shrink-0">{fmtTime(batch.created_at)}</span>
      </div>
      {batch.progress && (
        <div className="text-[11px] leading-relaxed text-[#697386] dark:text-[#A3ADB9] line-clamp-2">{batch.progress}</div>
      )}
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] font-mono text-[#697386] dark:text-[#A3ADB9]" title={RUN_METRICS_TITLE}>
        <span>
          运行 <span className="tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{st.run_count}</span> 次
          {st.repair_count > 0 && <span className="text-amber-600 dark:text-amber-400">（修复 {st.repair_count}）</span>}
          {st.local_repairs > 0 && <span className="text-emerald-600 dark:text-emerald-400">（本地修复 {st.local_repairs}）</span>}
        </span>
        <span>
          累计执行 <span className="tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{fmtDuration(st.runtime_ms)}</span>
        </span>
        <span title="已采集分阶段指标的运行数 / 批次总运行数；阶段合计仅覆盖已采集样本，历史运行显示为未知">
          指标样本 <span className="tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{st.metrics_count}/{st.run_count}</span>
        </span>
        {st.wall_ms > 0 && (
          <span>
            墙钟 <span className="tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{fmtDuration(st.wall_ms)}</span>
          </span>
        )}
        <span>排队 {fmtBatchStage(st.queue_ms, hasMetrics)}</span>
        <span>准备 {fmtBatchStage(st.prepare_ms, hasMetrics)}</span>
        <span>审批 {fmtBatchStage(st.approval_wait_ms, hasMetrics)}</span>
        <span>交棒 {fmtBatchStage(st.handoff_ms, hasMetrics)}</span>
        {st.first_event_count > 0 && (
          <span>
            首事件均值 <span className="tabular-nums text-[#4F5B76] dark:text-[#A3ADB9]">{fmtMetric(st.avg_first_event_ms)}</span>
            <span className="text-[#697386] dark:text-[#768191]">（{st.first_event_count}）</span>
          </span>
        )}
      </div>
      {statusSummary && <div className="text-[10px] text-[#697386] dark:text-[#768191]">{statusSummary}</div>}
    </div>
  )
}

// Kept in sync with web/src/index.css breakpoints:
// - MOBILE_MEDIA_QUERY: single-pane mobile layout + document scroll
// - SHORT_LANDSCAPE_MEDIA_QUERY: dual-pane layout + document scroll
const MOBILE_MEDIA_QUERY = '(max-width: 767px)'
const SHORT_LANDSCAPE_MEDIA_QUERY = '(min-width: 768px) and (max-width: 1023px) and (max-height: 500px)'

type ScrollMode = 'doc' | 'el'

interface MessageAnchor {
  msgId: number
  offset: number
}

interface ScrollSnapshot {
  mode: ScrollMode
  height: number
  top: number
  threadId: string
  requestId: number
  ready: boolean
  anchor: MessageAnchor | null
}

function readMediaQuery(query: string): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return false
  return window.matchMedia(query).matches
}

interface ViewportMode {
  isMobile: boolean
  isShortLandscape: boolean
}

function readViewportMode(): ViewportMode {
  const isMobile = readMediaQuery(MOBILE_MEDIA_QUERY)
  // Guard against query-agnostic matchMedia mocks in <768px mobile tests.
  const isShortLandscape = !isMobile && readMediaQuery(SHORT_LANDSCAPE_MEDIA_QUERY)
  return { isMobile, isShortLandscape }
}

// Read both breakpoints atomically so rotating between <768px portrait and
// 768..1023px short landscape never passes through a phantom desktop/el frame.
function useViewportMode(): ViewportMode {
  const [mode, setMode] = useState<ViewportMode>(readViewportMode)
  useEffect(() => {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') return
    const mqMobile = window.matchMedia(MOBILE_MEDIA_QUERY)
    const mqShort = window.matchMedia(SHORT_LANDSCAPE_MEDIA_QUERY)
    const update = () => {
      const next = readViewportMode()
      setMode((prev) =>
        prev.isMobile === next.isMobile && prev.isShortLandscape === next.isShortLandscape ? prev : next,
      )
    }
    update()
    const bind = (mq: MediaQueryList) => {
      if (typeof mq.addEventListener === 'function') {
        mq.addEventListener('change', update)
        return () => mq.removeEventListener('change', update)
      }
      mq.addListener(update)
      return () => mq.removeListener(update)
    }
    const offMobile = bind(mqMobile)
    const offShort = bind(mqShort)
    window.addEventListener('resize', update)
    window.addEventListener('orientationchange', update)
    return () => {
      offMobile()
      offShort()
      window.removeEventListener('resize', update)
      window.removeEventListener('orientationchange', update)
    }
  }, [])
  return mode
}

function useKeyboardInset(enabled: boolean): number {
  const [inset, setInset] = useState(0)
  useEffect(() => {
    if (!enabled || typeof window === 'undefined' || !window.visualViewport) {
      setInset(0)
      return
    }
    const vv = window.visualViewport
    const update = () => {
      const next = Math.max(0, Math.round(window.innerHeight - vv.height - vv.offsetTop))
      setInset(next > 20 ? next : 0)
    }
    update()
    vv.addEventListener('resize', update)
    vv.addEventListener('scroll', update)
    return () => {
      vv.removeEventListener('resize', update)
      vv.removeEventListener('scroll', update)
    }
  }, [enabled])
  return inset
}

const BOTTOM_FOLLOW_THRESHOLD = 64

function getDocumentScroller(): HTMLElement | null {
  if (typeof document === 'undefined') return null
  return (document.scrollingElement || document.documentElement) as HTMLElement | null
}

function getDocumentScrollTop(): number {
  const docEl = getDocumentScroller()
  if (docEl && docEl.scrollTop > 0) return docEl.scrollTop
  if (typeof window !== 'undefined' && window.scrollY > 0) return window.scrollY
  return docEl ? docEl.scrollTop : 0
}

function setDocumentScrollTop(top: number): void {
  const docEl = getDocumentScroller()
  if (docEl) docEl.scrollTop = Math.max(0, top)
}

function isElementNearBottom(el: HTMLElement): boolean {
  return el.scrollHeight - el.scrollTop - el.clientHeight <= BOTTOM_FOLLOW_THRESHOLD
}

function isDocumentNearBottom(docEl: HTMLElement): boolean {
  const viewportHeight =
    docEl.clientHeight > 0 ? docEl.clientHeight : typeof window !== 'undefined' && window.innerHeight > 0 ? window.innerHeight : 0
  return docEl.scrollHeight - getDocumentScrollTop() - viewportHeight <= BOTTOM_FOLLOW_THRESHOLD
}

function getConversationScroller(mode: ScrollMode, el: HTMLElement | null): HTMLElement | null {
  return mode === 'doc' ? getDocumentScroller() : el
}

function getConversationScrollTop(mode: ScrollMode, el: HTMLElement | null): number {
  if (mode === 'doc') return getDocumentScrollTop()
  return el ? el.scrollTop : 0
}

function isConversationNearBottom(mode: ScrollMode, el: HTMLElement | null): boolean {
  const scroller = getConversationScroller(mode, el)
  if (!scroller) return true
  return mode === 'doc' ? isDocumentNearBottom(scroller) : isElementNearBottom(scroller)
}

function scrollConversationToBottom(mode: ScrollMode, el: HTMLElement | null): void {
  const scroller = getConversationScroller(mode, el)
  if (!scroller) return
  scroller.scrollTop = scroller.scrollHeight
}

function getConversationViewportBounds(mode: ScrollMode, el: HTMLElement | null): { top: number; bottom: number } {
  const vh = typeof window !== 'undefined' && window.innerHeight > 0 ? window.innerHeight : 0
  if (mode === 'el' && el) {
    const r = el.getBoundingClientRect()
    return { top: r.top, bottom: r.bottom }
  }
  const pane = el?.closest?.('[data-testid="workbench-detail-pane"]')
  const subtabs = pane?.querySelector?.('[data-testid="workbench-subtabs-bar"]')
  const actionBar = pane?.querySelector?.('[data-testid="workbench-detail-action-bar"]')
  const composer = pane?.querySelector?.('[data-testid="workbench-composer"]')
  const mobileHeader = typeof document !== 'undefined' ? document.querySelector<HTMLElement>('[data-testid="app-mobile-header"]') : null
  // Compute the *stuck* top bound from actual bar heights so restoring an
  // anchor when scrollY is still 0 (before the subtabs bar sticks below the
  // non-sticky thread header) lands at the exact final reading position.
  const hdrH = mobileHeader ? mobileHeader.getBoundingClientRect().height : 0
  const actH = actionBar ? actionBar.getBoundingClientRect().height : 0
  const tabH = subtabs ? subtabs.getBoundingClientRect().height : 0
  const stuckTop = hdrH + actH + tabH
  const rawSubBottom = subtabs ? Math.max(0, subtabs.getBoundingClientRect().bottom) : 0
  const top = stuckTop > 0 ? stuckTop : rawSubBottom
  const bottom = composer ? Math.min(vh || composer.getBoundingClientRect().top, composer.getBoundingClientRect().top) : vh
  return { top, bottom }
}

function captureVisibleMessageAnchor(mode: ScrollMode, el: HTMLElement | null): MessageAnchor | null {
  if (!el) return null
  const bounds = getConversationViewportBounds(mode, el)
  if (bounds.bottom <= bounds.top) return null
  const nodes = el.querySelectorAll<HTMLElement>('[data-msg-id]')
  for (let i = 0; i < nodes.length; i++) {
    const node = nodes[i]
    const rect = node.getBoundingClientRect()
    if (rect.height <= 0) continue
    if (rect.bottom > bounds.top + 4 && rect.top < bounds.bottom) {
      const msgId = Number(node.getAttribute('data-msg-id'))
      if (Number.isFinite(msgId) && msgId > 0) {
        return { msgId, offset: rect.top - bounds.top }
      }
    }
  }
  return null
}

function restoreVisibleMessageAnchor(anchor: MessageAnchor, mode: ScrollMode, el: HTMLElement | null): boolean {
  if (!el) return false
  const scroller = getConversationScroller(mode, el)
  if (!scroller) return false
  const target = el.querySelector<HTMLElement>(`[data-msg-id="${anchor.msgId}"]`)
  if (!target) return false
  const rect = target.getBoundingClientRect()
  if (rect.height <= 0) return false
  const bounds = getConversationViewportBounds(mode, el)
  const delta = (rect.top - bounds.top) - anchor.offset
  if (Math.abs(delta) > 0.5) {
    scroller.scrollTop = Math.max(0, getConversationScrollTop(mode, el) + delta)
  }
  return true
}

function captureConversationScroll(
  mode: ScrollMode,
  el: HTMLElement | null,
  threadId: string,
  requestId: number,
): ScrollSnapshot | null {
  const scroller = getConversationScroller(mode, el)
  if (!scroller) return null
  return {
    mode,
    height: scroller.scrollHeight,
    top: getConversationScrollTop(mode, el),
    threadId,
    requestId,
    ready: false,
    anchor: captureVisibleMessageAnchor(mode, el),
  }
}

function restoreConversationScroll(snapshot: ScrollSnapshot, activeMode: ScrollMode, el: HTMLElement | null): boolean {
  if (snapshot.anchor && restoreVisibleMessageAnchor(snapshot.anchor, activeMode, el)) {
    return true
  }
  if (snapshot.mode !== activeMode) return false
  const scroller = getConversationScroller(activeMode, el)
  if (!scroller) return false
  scroller.scrollTop = Math.max(0, scroller.scrollHeight - snapshot.height + snapshot.top)
  return true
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
  const { isMobile, isShortLandscape } = useViewportMode()
  const showStickyActionBar = isMobile || isShortLandscape
  const usesDocumentScroll = isMobile || isShortLandscape
  const scrollMode: ScrollMode = usesDocumentScroll ? 'doc' : 'el'
  const [mobilePane, setMobilePane] = useState<'list' | 'detail'>(() => {
    if (focusRunId) return 'detail'
    if (selectedThreadId && threads.some((t) => t.id === selectedThreadId)) return 'detail'
    return 'list'
  })
  const [metaExpanded, setMetaExpanded] = useState(false)
  const listScrollTopRef = useRef(0)
  const pendingPaneScrollRef = useRef<{ target: 'top' } | { target: 'restoreList'; top: number } | null>(null)
  const pendingInitialTargetRef = useRef(
    selectedThreadId && !threads.some((t) => t.id === selectedThreadId) ? selectedThreadId : '',
  )
  const prevSelectionRef = useRef({ threadId: selectedThreadId, focusRunId: focusRunId || '' })
  const scrollModeRef = useRef<ScrollMode>(scrollMode)
  const isConversationVisibleRef = useRef(false)
  const [prevIsMobile, setPrevIsMobile] = useState(isMobile)
  const [mobileRetainedThreadId, setMobileRetainedThreadId] = useState('')
  const lastDualPaneThreadIdRef = useRef('')
  const suppressNextThreadPaneScrollRef = useRef('')
  const visibleAnchorRef = useRef<{ threadId: string; anchor: MessageAnchor } | null>(null)
  const scrollRestoreSeqRef = useRef(0)

  // Synchronously retain the currently displayed auto-selected thread when
  // rotating from dual-pane (e.g. short landscape) to single-pane mobile so
  // the user stays inside that conversation instead of bouncing back to list.
  if (prevIsMobile !== isMobile) {
    setPrevIsMobile(isMobile)
    if (isMobile && !selectedThreadId && lastDualPaneThreadIdRef.current && threads.some((t) => t.id === lastDualPaneThreadIdRef.current)) {
      const retained = lastDualPaneThreadIdRef.current
      setMobileRetainedThreadId(retained)
      setMobilePane('detail')
      suppressNextThreadPaneScrollRef.current = retained
    } else if (!isMobile && mobileRetainedThreadId) {
      setMobileRetainedThreadId('')
    }
  }

  const [search, setSearch] = useState('')

  const [messages, setMessages] = useState<ThreadMessage[]>([])
  const [messagesLoading, setMessagesLoading] = useState(false)
  const [loadedMessagesThreadId, setLoadedMessagesThreadId] = useState('')
  const [msgsPage, setMsgsPage] = useState<PageState<ThreadMessage>>(emptyPage())
  const [composerText, setComposerText] = useState('')
  const [sendingMsg, setSendingMsg] = useState(false)
  // P2-2: composer drafts are per-thread in sessionStorage so an upgrade
  // restart restores exactly the text belonging to the visible thread.
  const draftThreadRef = useRef('')
  const composerTextRef = useRef('')
  const composerFormRef = useRef<HTMLFormElement | null>(null)
  const detailPaneRef = useRef<HTMLElement | null>(null)
  const [mobileActionBarEl, setMobileActionBarEl] = useState<HTMLDivElement | null>(null)
  const msgEndRef = useRef<HTMLDivElement | null>(null)
  const msgScrollRef = useRef<HTMLDivElement | null>(null)
  const [msgScrollEl, setMsgScrollEl] = useState<HTMLDivElement | null>(null)
  const bindMsgScrollRef = useCallback((node: HTMLDivElement | null) => {
    msgScrollRef.current = node
    setMsgScrollEl(node)
  }, [])
  const pendingBottomScrollRef = useRef<{ threadId: string; emptyToTop: boolean } | null>(null)
  const stickToBottomRef = useRef(true)
  const prevMsgContextRef = useRef<{ threadId: string; visible: boolean; scrollMode: ScrollMode; isMobile: boolean } | null>(null)
  const layoutModeRef = useRef<ViewportMode>({ isMobile, isShortLandscape })
  const latestMessagesMetaRef = useRef<{ threadId: string; count: number; lastId: number; lastContent: string }>({
    threadId: '',
    count: 0,
    lastId: 0,
    lastContent: '',
  })

  const [runsPage, setRunsPage] = useState<PageState<Run>>(emptyPage())
  const [runsLoading, setRunsLoading] = useState(false)
  const threadRuns = runsPage.items
  const [batches, setBatches] = useState<ThreadBatchWithStats[]>([])
  const [taskGraphs, setTaskGraphs] = useState<TaskGraph[]>([])
  const [wfRuns, setWfRuns] = useState<WorkflowRun[]>([])
  const [runsSection, setRunsSection] = useState<RunsSection>('logs')

  const hasLiveRun = threadRuns.some((r) => r.status === 'running' || r.status === 'waiting_approval')
  const taskBoardCount = taskGraphs.reduce((sum, g) => sum + g.tasks.length, 0)
  const hasActiveGraph = taskGraphs.some((g) => g.status === 'active')
  const wfHasFailed = wfRuns.some((w) => w.status === 'failed')
  const wfHasLive = wfRuns.some((w) => w.status === 'running' || w.status === 'queued')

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

  const selectedThread = useMemo(() => {
    const matched = threads.find((t) => t.id === selectedThreadId) || null
    if (isMobile) {
      if (matched) return matched
      return mobileRetainedThreadId ? threads.find((t) => t.id === mobileRetainedThreadId) || null : null
    }
    return matched || filteredThreads[0] || threads[0] || null
  }, [isMobile, threads, filteredThreads, selectedThreadId, mobileRetainedThreadId])

  useEffect(() => {
    if (!isMobile) {
      lastDualPaneThreadIdRef.current = selectedThread?.id || ''
    } else if (mobileRetainedThreadId && !selectedThreadId && threads.some((t) => t.id === mobileRetainedThreadId)) {
      onSelectThread(mobileRetainedThreadId)
    }
  }, [isMobile, selectedThread?.id, mobileRetainedThreadId, selectedThreadId, threads, onSelectThread])

  // Sync mobile single-page pane transitions for explicit jumps, deletions,
  // and late-arriving thread lists — without hijacking manual "back to list".
  useEffect(() => {
    const nextFocus = focusRunId || ''
    const prev = prevSelectionRef.current
    const threadChanged = selectedThreadId !== prev.threadId
    const focusChanged = nextFocus !== prev.focusRunId
    prevSelectionRef.current = { threadId: selectedThreadId, focusRunId: nextFocus }

    if (threadChanged || focusChanged) {
      pendingInitialTargetRef.current = ''
      if (nextFocus && focusChanged) {
        if (selectedThreadId && threads.some((t) => t.id === selectedThreadId)) {
          setMobilePane('detail')
          pendingPaneScrollRef.current = { target: 'top' }
        }
        return
      }
      if (threadChanged) {
        if (selectedThreadId && threads.some((t) => t.id === selectedThreadId)) {
          if (suppressNextThreadPaneScrollRef.current === selectedThreadId) {
            suppressNextThreadPaneScrollRef.current = ''
            setMobilePane('detail')
          } else {
            setMobilePane('detail')
            pendingPaneScrollRef.current = { target: 'top' }
          }
        } else if (!selectedThreadId) {
          setMobilePane('list')
          pendingPaneScrollRef.current = { target: 'restoreList', top: listScrollTopRef.current }
        } else {
          pendingInitialTargetRef.current = selectedThreadId
          setMobilePane('list')
        }
        return
      }
    }

    if (pendingInitialTargetRef.current && threads.length > 0) {
      const targetId = pendingInitialTargetRef.current
      pendingInitialTargetRef.current = ''
      if (threads.some((t) => t.id === targetId)) {
        setMobilePane('detail')
        pendingPaneScrollRef.current = { target: 'top' }
      }
      return
    }

    // If the currently viewed thread disappears (e.g., deleted remotely),
    // return cleanly to the list instead of showing an unrelated task.
    if (selectedThreadId && !threads.some((t) => t.id === selectedThreadId)) {
      setMobilePane((cur) => {
        if (cur === 'detail') {
          pendingPaneScrollRef.current = { target: 'restoreList', top: listScrollTopRef.current }
        }
        return 'list'
      })
    }
  }, [selectedThreadId, focusRunId, threads])

  useLayoutEffect(() => {
    if (!isMobile) return
    const pending = pendingPaneScrollRef.current
    if (!pending) return
    pendingPaneScrollRef.current = null
    if (pending.target === 'top') {
      const willJumpToBottom =
        activeSubTab === 'messages' &&
        Boolean(selectedThread) &&
        loadedMessagesThreadId === selectedThread?.id &&
        messages.length > 0
      if (!willJumpToBottom) {
        setDocumentScrollTop(0)
      }
    } else {
      setDocumentScrollTop(pending.top)
    }
  }, [mobilePane, isMobile, activeSubTab, selectedThread?.id, loadedMessagesThreadId, messages.length])

  const showMobileDetail = isMobile && mobilePane === 'detail' && Boolean(selectedThread)
  const isConversationVisible = activeSubTab === 'messages' && Boolean(selectedThread) && (!isMobile || showMobileDetail)
  const keyboardInset = useKeyboardInset(usesDocumentScroll && isConversationVisible)

  useLayoutEffect(() => {
    scrollModeRef.current = scrollMode
    isConversationVisibleRef.current = isConversationVisible
  }, [scrollMode, isConversationVisible])

  const handleOpenThread = useCallback(
    (id: string) => {
      if (isMobile) {
        listScrollTopRef.current = getDocumentScrollTop()
        pendingPaneScrollRef.current = { target: 'top' }
        setMobilePane('detail')
      }
      onSelectThread(id)
    },
    [isMobile, onSelectThread],
  )

  const handleBackToList = useCallback(() => {
    setMobileRetainedThreadId('')
    suppressNextThreadPaneScrollRef.current = ''
    pendingPaneScrollRef.current = { target: 'restoreList', top: listScrollTopRef.current }
    setMobilePane('list')
  }, [])

  // Sync --wb-action-bar-h synchronously before paint so sticky sub-tabs sit
  // flush beneath the action bar immediately across orientation switches.
  useLayoutEffect(() => {
    const pane = detailPaneRef.current
    if (!pane) return
    const clearVar = () => pane.style.removeProperty('--wb-action-bar-h')
    if (!showStickyActionBar || !mobileActionBarEl) {
      clearVar()
      return
    }
    const syncHeight = () => {
      const h = Math.ceil(mobileActionBarEl.getBoundingClientRect().height)
      if (h > 0) {
        pane.style.setProperty('--wb-action-bar-h', `${h}px`)
      } else {
        clearVar()
      }
    }
    syncHeight()
    let observer: ResizeObserver | null = null
    if (typeof ResizeObserver !== 'undefined') {
      observer = new ResizeObserver(syncHeight)
      observer.observe(mobileActionBarEl)
    }
    window.addEventListener('resize', syncHeight)
    window.addEventListener('orientationchange', syncHeight)
    return () => {
      observer?.disconnect()
      window.removeEventListener('resize', syncHeight)
      window.removeEventListener('orientationchange', syncHeight)
      clearVar()
    }
  }, [showStickyActionBar, mobileActionBarEl])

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
    async (tid: string, opts?: { silent?: boolean; beforeId?: number; restoreRequestId?: number }) => {
      const silent = opts?.silent === true
      const beforeId = opts?.beforeId ?? 0
      const restoreRequestId = opts?.restoreRequestId
      const req = beforeId > 0 ? msgEarlierGuard.begin() : msgPageGuard.begin()
      if (!silent && beforeId === 0) setMessagesLoading(true)
      if (beforeId > 0) setMsgsPage((prev) => ({ ...prev, loadingMore: true }))
      try {
        const page = await api.threadMessages(tid, { limit: 200, beforeId: beforeId || undefined, signal: req.signal })
        if (!req.isCurrent() || activeThreadRef.current !== tid) {
          if (restoreRequestId && pendingScrollRestore.current?.requestId === restoreRequestId) {
            pendingScrollRestore.current = null
          }
          return
        }
        // Bind snapshot readiness strictly to this beforeId request succeeding
        // so an intervening silent refresh cannot consume it prematurely.
        if (beforeId > 0 && restoreRequestId && pendingScrollRestore.current?.requestId === restoreRequestId) {
          if (page.items.length > 0) {
            pendingScrollRestore.current = { ...pendingScrollRestore.current, ready: true }
          } else {
            pendingScrollRestore.current = null
          }
        }
        setMessages((prev) => mergeById(page.items, prev, (m) => m.id, byMsgOrder))
        setMsgsPage((prev) =>
          beforeId > 0
            ? mergeNextPage(prev, page, (m) => m.id, byMsgOrder)
            : mergeFirstPage(prev, page, (m) => m.id, byMsgOrder),
        )
        if (beforeId === 0) setLoadedMessagesThreadId(tid)
      } catch (err) {
        if (restoreRequestId && pendingScrollRestore.current?.requestId === restoreRequestId) {
          pendingScrollRestore.current = null
        }
        if (req.signal.aborted || !req.isCurrent()) return
        if (!silent && beforeId === 0) {
          setMessages([])
          setLoadedMessagesThreadId(tid)
        }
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

  const pendingScrollRestore = useRef<ScrollSnapshot | null>(null)
  const curThreadId = selectedThread?.id || ''

  const isBreakpointTransitionPending = useCallback(() => {
    const live = readViewportMode()
    return live.isMobile !== layoutModeRef.current.isMobile || live.isShortLandscape !== layoutModeRef.current.isShortLandscape
  }, [])

  const handleDesktopMsgScroll = useCallback(() => {
    if (scrollMode !== 'el') return
    if (isBreakpointTransitionPending()) return
    stickToBottomRef.current = isConversationNearBottom('el', msgScrollRef.current)
    const anchor = captureVisibleMessageAnchor('el', msgScrollRef.current)
    if (anchor && activeThreadRef.current) {
      visibleAnchorRef.current = { threadId: activeThreadRef.current, anchor }
    }
  }, [scrollMode, isBreakpointTransitionPending])

  useEffect(() => {
    if (scrollMode !== 'doc' || !isConversationVisible) return
    const handleWindowScroll = () => {
      // Ignore synthetic scroll events fired by browser reflow during a real
      // cross-breakpoint switch before React commits the new mode and restores
      // the saved message anchor; never block same-breakpoint resizes.
      if (isBreakpointTransitionPending()) return
      stickToBottomRef.current = isConversationNearBottom('doc', msgScrollRef.current)
      const anchor = captureVisibleMessageAnchor('doc', msgScrollRef.current)
      if (anchor && activeThreadRef.current) {
        visibleAnchorRef.current = { threadId: activeThreadRef.current, anchor }
      }
    }
    window.addEventListener('scroll', handleWindowScroll, { passive: true })
    return () => window.removeEventListener('scroll', handleWindowScroll)
  }, [scrollMode, isConversationVisible, isBreakpointTransitionPending])

  useLayoutEffect(() => {
    const prevCtx = prevMsgContextRef.current
    const threadChanged = !prevCtx || prevCtx.threadId !== curThreadId
    const becameVisible = !prevCtx ? isConversationVisible : !prevCtx.visible && isConversationVisible
    const scrollModeChanged = Boolean(prevCtx && prevCtx.scrollMode !== scrollMode)
    const layoutModeChanged = Boolean(prevCtx && prevCtx.isMobile !== isMobile)
    const viewportModeChanged = scrollModeChanged || layoutModeChanged
    prevMsgContextRef.current = { threadId: curThreadId, visible: isConversationVisible, scrollMode, isMobile }
    layoutModeRef.current = { isMobile, isShortLandscape }

    if (!isConversationVisible || !curThreadId) {
      pendingBottomScrollRef.current = null
      pendingScrollRestore.current = null
      visibleAnchorRef.current = null
      return
    }

    if (threadChanged || becameVisible) {
      pendingBottomScrollRef.current = { threadId: curThreadId, emptyToTop: scrollMode === 'doc' }
      stickToBottomRef.current = true
      visibleAnchorRef.current = null
    }

    const lastMsg = messages[messages.length - 1]
    const curMeta = {
      threadId: curThreadId,
      count: messages.length,
      lastId: lastMsg?.id ?? 0,
      lastContent: lastMsg?.content ?? '',
    }

    const p = pendingScrollRestore.current
    if (p && p.threadId === curThreadId) {
      if (p.ready) {
        pendingScrollRestore.current = null
        restoreConversationScroll(p, scrollMode, msgScrollRef.current)
        const updatedAnchor = captureVisibleMessageAnchor(scrollMode, msgScrollRef.current)
        if (updatedAnchor) visibleAnchorRef.current = { threadId: curThreadId, anchor: updatedAnchor }
        latestMessagesMetaRef.current = curMeta
        return
      }
      // Earlier-page request is still in flight; preserve snapshot across
      // intervening silent refreshes without disturbing the reader.
      if (!viewportModeChanged) {
        latestMessagesMetaRef.current = curMeta
        return
      }
    }

    const pendingBottom = pendingBottomScrollRef.current
    if (pendingBottom) {
      if (pendingBottom.threadId !== curThreadId) {
        pendingBottomScrollRef.current = null
        return
      }
      if (loadedMessagesThreadId !== curThreadId) return
      if (scrollMode === 'el' && !msgScrollRef.current) return
      pendingBottomScrollRef.current = null
      if (messages.length > 0 || scrollMode === 'el') {
        scrollConversationToBottom(scrollMode, msgScrollRef.current)
      } else if (pendingBottom.emptyToTop || scrollMode === 'doc') {
        setDocumentScrollTop(0)
      }
      stickToBottomRef.current = true
      const updatedAnchor = captureVisibleMessageAnchor(scrollMode, msgScrollRef.current)
      if (updatedAnchor) visibleAnchorRef.current = { threadId: curThreadId, anchor: updatedAnchor }
      latestMessagesMetaRef.current = curMeta
      return
    }

    if (loadedMessagesThreadId !== curThreadId) return
    if (viewportModeChanged) {
      if (stickToBottomRef.current && (messages.length > 0 || scrollMode === 'el')) {
        scrollConversationToBottom(scrollMode, msgScrollRef.current)
      } else if (visibleAnchorRef.current?.threadId === curThreadId) {
        // Keep the same visible message anchored across orientation and
        // scroll-container switches (even if the browser reset scrollY to 0).
        restoreVisibleMessageAnchor(visibleAnchorRef.current.anchor, scrollMode, msgScrollRef.current)
      }
      const updatedAnchor = captureVisibleMessageAnchor(scrollMode, msgScrollRef.current)
      if (updatedAnchor) visibleAnchorRef.current = { threadId: curThreadId, anchor: updatedAnchor }
      latestMessagesMetaRef.current = curMeta
      return
    }
    const prevMeta = latestMessagesMetaRef.current
    const hasNewTail =
      prevMeta.threadId === curThreadId &&
      (curMeta.lastId > prevMeta.lastId || curMeta.lastContent !== prevMeta.lastContent || curMeta.count > prevMeta.count)
    latestMessagesMetaRef.current = curMeta
    if (hasNewTail && stickToBottomRef.current) {
      scrollConversationToBottom(scrollMode, msgScrollRef.current)
      const updatedAnchor = captureVisibleMessageAnchor(scrollMode, msgScrollRef.current)
      if (updatedAnchor) visibleAnchorRef.current = { threadId: curThreadId, anchor: updatedAnchor }
    }
  }, [messages, loadedMessagesThreadId, curThreadId, isConversationVisible, scrollMode, isMobile, isShortLandscape, msgScrollEl])

  const loadEarlierMessages = useCallback(async () => {
    const tid = activeThreadRef.current
    const beforeId = Number(msgsPage.nextCursor)
    if (!tid || !beforeId || msgsPage.loadingMore) return
    stickToBottomRef.current = false
    pendingBottomScrollRef.current = null
    const requestId = ++scrollRestoreSeqRef.current
    pendingScrollRestore.current = captureConversationScroll(scrollModeRef.current, msgScrollRef.current, tid, requestId)
    await loadThreadMessages(tid, { beforeId, restoreRequestId: requestId })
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
    pendingScrollRestore.current = null
    setMetaExpanded(false)
    setOpenLogRunId('')
    setRunLogText('')
    setDiffData(null)
    setDiffError('')
    setMessages([])
    setLoadedMessagesThreadId('')
    setMsgsPage(emptyPage())
    latestMessagesMetaRef.current = { threadId: '', count: 0, lastId: 0, lastContent: '' }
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
    setRunsSection('logs')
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
      if (activeThreadRef.current === sentThreadId) {
        stickToBottomRef.current = true
      }
      await Promise.all([
        loadThreadMessages(sentThreadId, { silent: true }),
        loadThreadRuns(sentThreadId, { silent: true }),
        onRefresh(),
      ])
      if (activeThreadRef.current === sentThreadId && isConversationVisibleRef.current) {
        stickToBottomRef.current = true
        if (scrollModeRef.current === 'doc') {
          scrollConversationToBottom('doc', msgScrollRef.current)
        } else {
          msgEndRef.current?.scrollIntoView?.({ behavior: 'smooth', block: 'end' })
        }
      }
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
      saveDraft(deletedId, '')
      if (draftThreadRef.current === deletedId) {
        draftThreadRef.current = ''
        composerTextRef.current = ''
        setComposerText('')
      }
      setMobilePane('list')
      pendingPaneScrollRef.current = { target: 'restoreList', top: listScrollTopRef.current }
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
    <div className="flex flex-col md:flex-1 md:min-h-0 md:flex-row">
      {/* Left rail: Thread list */}
      <aside
        data-testid="workbench-list-pane"
        className={`wb-list-pane ${showMobileDetail ? 'hidden md:flex' : 'flex'} w-full md:w-76 lg:w-80 shrink-0 md:border-r border-[#E3E8EE] dark:border-[#262B34] flex-col md:min-h-0 bg-white/80 dark:bg-[#14171C]/80`}
      >
        <div
          data-testid="workbench-list-header"
          className="wb-list-header app-sticky-bar md:static md:shrink-0 md:z-auto p-2.5 sm:p-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] space-y-2 sm:space-y-2.5"
        >
          <div className="relative">
            <Search className="w-3.5 h-3.5 text-[#697386] absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="筛选任务 / 分支 / 频道..."
              className="w-full h-9 md:h-8.5 pl-8.5 pr-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#0D0F12] text-base md:text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:bg-white dark:focus:bg-[#0F172A] focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
            />
          </div>

          <div className="grid grid-cols-3 gap-1 rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#0D0F12] p-1 text-[11px]">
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
                className={`h-8 md:h-6.5 px-1 rounded-lg font-medium transition-all cursor-pointer tabular-nums truncate ${
                  threadFilter === f.id
                    ? 'bg-white dark:bg-[#14171C] text-[#4356B8] dark:text-[#A6B3F7] shadow-xs'
                    : 'text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
                }`}
              >
                {f.label}
              </button>
            ))}
          </div>
        </div>

        <div className={`p-2 ${cleanups.length === 0 ? 'pb-[calc(1rem+env(safe-area-inset-bottom,0px))]' : ''} md:pb-2 space-y-1 md:flex-1 md:min-h-0 md:overflow-y-auto`}>
          {filteredThreads.length === 0 ? (
            <div className="p-8 text-center text-xs text-[#697386] dark:text-[#A3ADB9] space-y-2">
              <div>{threads.length === 0 ? '暂无 Thread，在 Discord 频道发消息后将自动创建' : '当前筛选条件下无匹配任务'}</div>
              {threads.length > 0 && (search.trim() !== '' || threadFilter !== 'all') && (
                <button
                  type="button"
                  onClick={() => {
                    setSearch('')
                    onChangeFilter('all')
                  }}
                  className="text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline cursor-pointer"
                >
                  清除筛选条件
                </button>
              )}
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
                  onClick={() => handleOpenThread(t.id)}
                  className={`w-full text-left px-3 py-3 md:py-2.5 rounded-xl transition-all cursor-pointer ${
                    active
                      ? 'bg-[#5469D4]/[0.09] dark:bg-[#5469D4]/18 shadow-[inset_0_0_0_1px_rgba(99,91,255,0.22)]'
                      : 'hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25]/60'
                  }`}
                >
                  <div className="flex items-start justify-between gap-2">
                    <span
                      className={`text-[13px] font-medium line-clamp-1 min-w-0 ${
                        active ? 'text-[#4356B8] dark:text-[#A6B3F7]' : 'text-[#1A1F36] dark:text-[#F1F3F6]'
                      }`}
                    >
                      {t.title || t.discord_thread_id}
                    </span>
                    <Badge tone={badgeTone} pulse={isRunning && !hasPending}>
                      {badgeLabel}
                    </Badge>
                  </div>
                  <div className="mt-1.5 flex flex-wrap md:flex-nowrap items-center justify-between gap-x-2 gap-y-1 text-[11px] leading-none text-[#697386] dark:text-[#768191]">
                    <span className="truncate font-mono inline-flex items-center gap-1.5 min-w-0 max-w-full">
                      <span
                        className={`inline-flex items-center gap-1 shrink-0 px-1.5 h-4.5 rounded-[4px] text-[10px] leading-none ${
                          t.node_id
                            ? 'bg-[#F3F5F8] dark:bg-[#1A1E25] text-[#4F5B76] dark:text-[#A3ADB9]'
                            : 'bg-amber-100 dark:bg-amber-500/20 text-amber-800 dark:text-amber-300'
                        }`}
                        title={t.node_id ? `执行节点: ${t.node_id}` : '执行节点归属不明'}
                      >
                        <Server className="w-2.5 h-2.5 shrink-0" />
                        {t.node_id || '未知节点'}
                      </span>
                      <span className="inline-flex items-center gap-1.5 truncate min-w-0">
                        <span className="shrink-0">#{ch?.name || t.channel_id}</span>
                        {t.branch_name ? <span className="truncate">{t.branch_name}</span> : null}
                      </span>
                    </span>
                    <span className="shrink-0 inline-flex items-center gap-2 font-mono tabular-nums">
                      <span>{t.turns_used}/{t.turn_budget || '-'}</span>
                      <span>{fmtRelTime(t.updated_at)}</span>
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
              className="w-full mt-1 px-3 py-2.5 md:py-2 rounded-xl border border-dashed border-[#D4DBE3] dark:border-[#323946] text-[11px] font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#4356B8] dark:hover:text-[#A6B3F7] hover:border-[#5469D4]/40 cursor-pointer transition-colors disabled:opacity-50"
            >
              {threadsLoadingMore ? '加载中…' : '加载更早的 Thread'}
            </button>
          )}
        </div>

        {cleanups.length > 0 && (
          <div className="wb-cleanups shrink-0 border-t border-[#E3E8EE] dark:border-[#262B34] p-2 pb-[calc(0.75rem+env(safe-area-inset-bottom,0px))] md:pb-2 space-y-1.5 md:max-h-56 md:overflow-y-auto">
            <div className="px-2 pt-1.5 pb-1 flex items-center justify-between">
              <span className="text-[11px] font-medium text-[#697386] dark:text-[#768191] inline-flex items-center gap-1">
                <HardDriveDownload className="w-3 h-3" />
                待清理工作区 ({cleanups.length})
              </span>
              <button
                type="button"
                onClick={() => void loadCleanups()}
                disabled={cleanupsLoading}
                title="刷新清理队列"
                className="text-[#697386] hover:text-[#5469D4] dark:hover:text-[#A6B3F7] cursor-pointer disabled:opacity-50"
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
                  <div className="flex items-center gap-2 text-[11px] font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
                    <Server className="w-3 h-3 text-amber-600 dark:text-amber-400 shrink-0" />
                    <span className="font-mono truncate">{c.node_id || '未知节点'}</span>
                    <span className="font-mono text-[10px] text-[#697386] dark:text-[#768191] truncate" title={c.workspace_path}>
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
                        className="flex-1 h-6.5 min-w-0 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] px-1.5 text-[10px] text-[#1A1F36] dark:text-[#F1F3F6]"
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
                      className="h-6.5 px-2 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-[10px] font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:border-emerald-400 hover:text-emerald-600 dark:hover:text-emerald-400 cursor-pointer disabled:opacity-40 transition-colors"
                    >
                      重试
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleDeleteCleanupItem(c)}
                      title="忽略并移除该清理记录"
                      className="h-6.5 px-2 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-[10px] font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-rose-600 dark:hover:text-rose-400 cursor-pointer disabled:opacity-40 transition-colors"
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
      <section
        ref={detailPaneRef}
        data-testid="workbench-detail-pane"
        className={`wb-detail-pane ${showMobileDetail ? 'flex' : 'hidden md:flex'} min-w-0 flex-col md:flex-1 md:min-h-0 bg-[#F7F8FA] dark:bg-[#0D0F12]`}
      >
        {!selectedThread ? (
          <div className="flex-1 flex flex-col items-center justify-center p-8 text-center">
            <div className="text-xs text-[#697386] dark:text-[#768191]">选择左侧 Thread 查看详情</div>
          </div>
        ) : (
          <Tabs.Root
            value={activeSubTab}
            onValueChange={(v) => onChangeSubTab(v as WorkbenchSubTab)}
            className="min-w-0 flex flex-col md:flex-1 md:min-h-0"
          >
            {/* Mobile / short-landscape sticky action bar (compact, excludes wrapping metadata) */}
            {showStickyActionBar && (
              <div
                ref={setMobileActionBarEl}
                data-testid="workbench-detail-action-bar"
                className={`wb-detail-action-bar app-sticky-bar ${isMobile ? 'md:hidden' : '[@media(min-width:1024px)]:hidden [@media(min-height:501px)]:hidden'} px-3.5 py-2 border-b border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C]`}
              >
                <div className="flex items-center justify-between gap-2 min-w-0">
                  {isMobile ? (
                    <button
                      type="button"
                      onClick={handleBackToList}
                      className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center gap-1 shrink-0 cursor-pointer transition-colors"
                    >
                      <ArrowLeft className="w-3.5 h-3.5" />
                      返回
                    </button>
                  ) : (
                    <span className="text-xs font-semibold text-[#1A1F36] dark:text-white truncate min-w-0">
                      {selectedThread.title || selectedThread.discord_thread_id}
                    </span>
                  )}
                  <div className="flex items-center gap-1.5 shrink-0">
                    {isMobile ? (
                      <button
                        type="button"
                        aria-expanded={metaExpanded}
                        onClick={() => {
                          const next = !metaExpanded
                          setMetaExpanded(next)
                          if (next && getDocumentScrollTop() > 0) {
                            setDocumentScrollTop(0)
                          }
                        }}
                        className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center gap-1 cursor-pointer transition-colors"
                      >
                        详情
                        <ChevronDown className={`w-3.5 h-3.5 transition-transform ${metaExpanded ? 'rotate-180' : ''}`} />
                      </button>
                    ) : (
                      diffData?.compare_url && activeSubTab === 'diff' && (
                        <a
                          href={diffData.compare_url}
                          target="_blank"
                          rel="noreferrer"
                          className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center gap-1 transition-colors"
                        >
                          Compare
                          <ExternalLink className="w-3 h-3" />
                        </a>
                      )
                    )}
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={handleStopThread}
                      className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center gap-1 cursor-pointer transition-colors disabled:opacity-50"
                    >
                      <Square className="w-3 h-3" />
                      停止
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => setResetConfirmOpen(true)}
                      aria-label="重置"
                      title="重置会话"
                      className="h-8 w-8 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center justify-center cursor-pointer transition-colors disabled:opacity-50"
                    >
                      <RotateCcw className="w-3.5 h-3.5" />
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => setDeleteConfirmOpen(true)}
                      aria-label="删除"
                      title="归档删除并清理 Worktree"
                      className="h-8 w-8 rounded-lg border border-rose-200 dark:border-rose-500/30 text-rose-600 dark:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 inline-flex items-center justify-center cursor-pointer transition-colors disabled:opacity-50"
                    >
                      <Trash2 className="w-3.5 h-3.5" />
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Thread Header (scrolls with document on mobile & short landscape) */}
            <div className="px-3.5 py-3 md:px-6 md:py-4 border-b border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C]">
              <div className="max-w-5xl mx-auto w-full min-w-0">
                <div className="flex flex-wrap items-center justify-between gap-3">
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap md:flex-nowrap items-center gap-2 md:gap-2.5 min-w-0">
                      <h2 className="text-[15px] md:text-base font-semibold tracking-tight text-[#1A1F36] dark:text-white break-words md:truncate min-w-0">
                        {selectedThread.title || selectedThread.discord_thread_id}
                      </h2>
                      <Badge
                        tone={selectedQueueInfo?.running ? 'indigo' : threadStatusMeta(selectedThread.status, false).tone}
                        pulse={Boolean(selectedQueueInfo?.running)}
                      >
                        {selectedQueueInfo?.running
                          ? selectedQueueInfo.wait_reason
                            ? `排队: ${selectedQueueInfo.wait_reason}`
                            : `运行中 (${selectedQueueInfo.active_agent || 'agent'})`
                          : threadStatusMeta(selectedThread.status, false).label}
                      </Badge>
                    </div>
                    <div
                      data-testid="thread-meta-panel"
                      className={`${metaExpanded ? 'flex' : 'hidden md:flex'} mt-2 md:mt-1 flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-[#697386] dark:text-[#768191] font-mono min-w-0`}
                    >
                      <span className="break-all">#{channelMap.get(selectedThread.channel_id)?.name || selectedThread.channel_id}</span>
                      {selectedThread.branch_name && (
                        <span className="inline-flex items-center gap-1 break-all">
                          <GitBranch className="w-3 h-3 text-[#5469D4] dark:text-[#7A8CF0] shrink-0" />
                          {selectedThread.branch_name}
                          {selectedThread.base_ref ? <span className="opacity-70">({selectedThread.base_ref})</span> : null}
                        </span>
                      )}
                      <span className="tabular-nums shrink-0">
                        轮次 {selectedThread.turns_used}/{selectedThread.turn_budget || '-'}
                      </span>
                      <span
                        className={`inline-flex flex-wrap items-center gap-1 min-w-0 ${selectedThread.node_id ? '' : 'text-amber-600 dark:text-amber-400 font-medium'}`}
                        title={
                          selectedThread.workspace_path
                            ? `${selectedThread.node_id || '未知节点'}:${selectedThread.workspace_path}`
                            : selectedThread.node_id
                              ? `执行节点: ${selectedThread.node_id}`
                              : '执行节点归属不明'
                        }
                      >
                        <Server className="w-3 h-3 shrink-0" />
                        <span>节点 {nodeLabel(selectedThread.node_id)}</span>
                        {selectedThread.workspace_path && (
                          <span className="break-all md:max-w-[220px] md:truncate text-[#697386] dark:text-[#768191]">
                            ({selectedThread.workspace_path})
                          </span>
                        )}
                      </span>
                    </div>
                  </div>

                  {/* Desktop actions (hidden when sticky action bar owns core actions) */}
                  {!showStickyActionBar && (
                    <div className="hidden md:flex items-center gap-2 shrink-0">
                      {diffData?.compare_url && activeSubTab === 'diff' && (
                        <a
                          href={diffData.compare_url}
                          target="_blank"
                          rel="noreferrer"
                          className="h-8 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] inline-flex items-center gap-1.5 transition-colors"
                        >
                          Compare
                          <ExternalLink className="w-3 h-3" />
                        </a>
                      )}
                      <button
                        type="button"
                        disabled={busyAction}
                        onClick={handleStopThread}
                        className="h-8 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] inline-flex items-center gap-1.5 cursor-pointer transition-colors"
                      >
                        <Square className="w-3 h-3" />
                        停止
                      </button>
                      <button
                        type="button"
                        disabled={busyAction}
                        onClick={() => setResetConfirmOpen(true)}
                        className="h-8 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] inline-flex items-center gap-1.5 cursor-pointer transition-colors"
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
                  )}
                </div>
              </div>
            </div>

            {/* Inline pending approval banner (only for current thread) */}
            {selectedPendingApproval && (
              <div className="px-3.5 py-2.5 md:px-6 md:py-3 border-b border-amber-200 dark:border-amber-500/25 bg-amber-50/90 dark:bg-amber-500/10">
                <div className="max-w-5xl mx-auto w-full flex flex-col sm:flex-row sm:flex-wrap sm:items-center sm:justify-between gap-2.5">
                  <div className="flex items-start sm:items-center gap-2 min-w-0 flex-1">
                    <ShieldAlert className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0 mt-0.5 sm:mt-0" />
                    <span className="text-xs text-[#1A1F36] dark:text-[#F1F3F6] font-mono break-all whitespace-pre-wrap md:truncate md:whitespace-nowrap">
                      {selectedPendingApproval.action_desc}
                    </span>
                  </div>
                  <div className="flex items-center gap-2 w-full sm:w-auto shrink-0">
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => decideApproval(selectedPendingApproval.id, 'approve')}
                      className="flex-1 sm:flex-none h-8 md:h-7.5 px-3 rounded-lg bg-emerald-600 text-white text-xs font-medium hover:bg-emerald-500 shadow-xs cursor-pointer transition-colors"
                    >
                      批准执行
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => decideApproval(selectedPendingApproval.id, 'reject')}
                      className="flex-1 sm:flex-none h-8 md:h-7.5 px-3 rounded-lg border border-amber-300/80 dark:border-white/15 bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-amber-50 dark:hover:bg-slate-700 cursor-pointer transition-colors"
                    >
                      拒绝
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Unknown execution node banner (legacy threads with empty node_id) */}
            {selectedThread.node_id === '' && (
              <div className="px-3.5 py-2.5 md:px-6 md:py-3 border-b border-sky-200 dark:border-sky-500/25 bg-sky-50/90 dark:bg-sky-500/10">
                <div className="max-w-5xl mx-auto w-full flex flex-col sm:flex-row sm:flex-wrap sm:items-center sm:justify-between gap-2.5">
                  <div className="flex items-start sm:items-center gap-2 min-w-0">
                    <Unlink className="w-4 h-4 text-sky-600 dark:text-sky-400 shrink-0 mt-0.5 sm:mt-0" />
                    <span className="text-xs text-[#1A1F36] dark:text-[#F1F3F6]">
                      该存量 Thread 的执行节点归属不明，已暂停执行。请绑定节点后继续。
                    </span>
                  </div>
                  <div className="flex items-center gap-2 w-full sm:w-auto">
                    <select
                      value={bindNodeId}
                      onChange={(e) => setBindNodeId(e.target.value)}
                      className="flex-1 sm:flex-none min-w-0 h-8 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] px-2.5 text-xs text-[#1A1F36] dark:text-[#F1F3F6]"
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
                      className="shrink-0 h-8 px-3 rounded-lg bg-[#4356B8] text-white text-xs font-medium hover:bg-[#4B44D4] shadow-xs cursor-pointer transition-colors disabled:opacity-50"
                    >
                      绑定并继续
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Outcome-unknown banner: last turn's result is uncertain after node disconnect */}
            {selectedThread.status === 'outcome_unknown' && (
              <div className="px-3.5 py-2.5 md:px-6 md:py-3 border-b border-amber-300 dark:border-amber-500/30 bg-amber-100/80 dark:bg-amber-500/15">
                <div className="max-w-5xl mx-auto w-full flex flex-col sm:flex-row sm:flex-wrap sm:items-center sm:justify-between gap-2.5">
                  <div className="flex items-start sm:items-center gap-2 min-w-0">
                    <ShieldAlert className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0 mt-0.5 sm:mt-0" />
                    <span className="text-xs text-[#1A1F36] dark:text-[#F1F3F6]">
                      上一回合在执行节点断线时结果未知，已阻止自动重跑。请确认后再继续。
                    </span>
                  </div>
                  <div className="flex items-center gap-2 w-full sm:w-auto shrink-0">
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleRetryUnknown()}
                      className="flex-1 sm:flex-none h-8 px-3 rounded-lg bg-amber-600 text-white text-xs font-medium hover:bg-amber-500 shadow-xs cursor-pointer transition-colors disabled:opacity-50"
                    >
                      确认重试
                    </button>
                    <button
                      type="button"
                      disabled={busyAction}
                      onClick={() => void handleResolveUnknown()}
                      className="flex-1 sm:flex-none h-8 px-3 rounded-lg border border-amber-400/80 dark:border-white/15 bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-amber-50 dark:hover:bg-slate-700 cursor-pointer transition-colors disabled:opacity-50"
                    >
                      标记已处理
                    </button>
                  </div>
                </div>
              </div>
            )}

            {/* Sub-navigation tabs */}
            <div
              data-testid="workbench-subtabs-bar"
              style={{ top: 'calc(var(--app-sticky-top, 0px) + var(--wb-action-bar-h, 0px))' }}
              className="wb-subtabs-bar sticky z-[var(--app-z-sticky-bar)] md:static md:z-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:sticky [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:z-[var(--app-z-sticky-bar)] px-3 py-2 md:px-6 md:py-2.5 [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:py-1.5 border-b border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C]"
            >
              <div className="max-w-5xl mx-auto w-full min-w-0 flex items-center justify-between gap-3">
                <Tabs.List className="flex w-full md:w-auto md:inline-flex items-center gap-0.5 md:gap-1 p-1 rounded-xl bg-[#F7F8FA] dark:bg-[#0D0F12] border border-[#E3E8EE] dark:border-[#262B34] overflow-x-auto max-w-full">
                  <Tabs.Trigger
                    value="messages"
                    className="flex-1 md:flex-none justify-center whitespace-nowrap shrink-0 px-2 md:px-3 py-1.5 rounded-lg text-[11px] md:text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1 md:gap-1.5 transition-all"
                  >
                    <MessageSquare className="w-3.5 h-3.5 shrink-0" />
                    <span>对话<span className="hidden sm:inline">流</span> ({messages.length})</span>
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="runs"
                    className="flex-1 md:flex-none justify-center whitespace-nowrap shrink-0 px-2 md:px-3 py-1.5 rounded-lg text-[11px] md:text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1 md:gap-1.5 transition-all"
                  >
                    <Play className="w-3.5 h-3.5 shrink-0" />
                    <span><span className="hidden sm:inline">执行</span>记录 ({threadRuns.length})</span>
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="diff"
                    className="flex-1 md:flex-none justify-center whitespace-nowrap shrink-0 px-2 md:px-3 py-1.5 rounded-lg text-[11px] md:text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1 md:gap-1.5 transition-all"
                  >
                    <FileDiff className="w-3.5 h-3.5 shrink-0" />
                    <span>Diff<span className="hidden sm:inline"> 审阅</span></span>
                  </Tabs.Trigger>
                  <Tabs.Trigger
                    value="approvals"
                    className="flex-1 md:flex-none justify-center whitespace-nowrap shrink-0 px-2 md:px-3 py-1.5 rounded-lg text-[11px] md:text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer inline-flex items-center gap-1 md:gap-1.5 transition-all"
                  >
                    <ShieldAlert className="w-3.5 h-3.5 shrink-0" />
                    <span>审批 ({threadAppr.items.length})</span>
                  </Tabs.Trigger>
                </Tabs.List>

                {!isMobile && activeSubTab === 'diff' && (
                  <button
                    type="button"
                    onClick={() => void loadDiff(selectedThread.id)}
                    className="hidden md:inline-flex text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline items-center gap-1 cursor-pointer shrink-0"
                  >
                    <RefreshCw className={`w-3 h-3 ${diffLoading ? 'animate-spin' : ''}`} />
                    刷新 Diff
                  </button>
                )}
              </div>
            </div>

            {/* Messages tab */}
            <Tabs.Content value="messages" className="min-w-0 flex flex-col md:flex-1 md:min-h-0 focus:outline-none">
              <div
                ref={bindMsgScrollRef}
                data-testid="workbench-msg-scroll"
                onScroll={handleDesktopMsgScroll}
                className="wb-msg-scroll px-3.5 py-4 md:p-6 md:flex-1 md:overflow-y-auto min-w-0"
              >
                <div className="max-w-5xl mx-auto w-full min-w-0 space-y-3 md:space-y-3.5">
                  {msgsPage.hasMore && (
                    <div className="flex justify-center pb-1">
                      <button
                        type="button"
                        disabled={msgsPage.loadingMore}
                        onClick={() => void loadEarlierMessages()}
                        className="px-3 py-1.5 rounded-lg border border-dashed border-[#D4DBE3] dark:border-[#323946] text-[11px] font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#4356B8] dark:hover:text-[#A6B3F7] hover:border-[#5469D4]/40 cursor-pointer transition-colors disabled:opacity-50"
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
                          data-msg-id={m.id}
                          className={`rounded-2xl border p-3.5 md:p-4 min-w-0 ${
                            isHuman
                              ? 'border-[#5469D4]/20 bg-[#5469D4]/[0.04] dark:bg-[#5469D4]/10'
                              : isSystem
                                ? 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25]/60'
                                : 'stripe-card'
                          }`}
                        >
                          <div className="flex items-center justify-between gap-2 mb-2 min-w-0">
                            <div className="flex items-baseline gap-1.5 md:gap-2 text-xs min-w-0">
                              <span className="inline-flex items-center gap-1.5 min-w-0">
                                {isHuman ? (
                                  <User className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#A6B3F7] shrink-0" />
                                ) : (
                                  <Bot className="w-3.5 h-3.5 text-[#697386] dark:text-[#A3ADB9] shrink-0" />
                                )}
                                <span className="font-semibold text-[#1A1F36] dark:text-[#F1F3F6] truncate">
                                  {isHuman ? 'Human' : isSystem ? 'System' : ag?.name || m.author_id}
                                </span>
                              </span>
                              {!isHuman && !isSystem && (
                                <span className="font-mono text-[11px] md:text-xs text-[#697386] dark:text-[#A3ADB9] truncate hidden sm:inline">@{m.author_id}</span>
                              )}
                            </div>
                            <span className="font-mono text-[11px] text-[#697386] dark:text-[#768191] shrink-0">{fmtTime(m.created_at)}</span>
                          </div>
                          <div className="text-[13px] leading-relaxed text-[#4F5B76] dark:text-[#F1F3F6] whitespace-pre-wrap break-words [overflow-wrap:anywhere]">
                            {m.content}
                          </div>
                        </div>
                      )
                    })
                  )}
                  <div ref={msgEndRef} className="scroll-mb-24 md:scroll-mb-0" />
                </div>
              </div>

              <form
                ref={composerFormRef}
                data-testid="workbench-composer"
                onSubmit={handleSendMessage}
                style={keyboardInset > 0 ? { bottom: `${keyboardInset}px` } : undefined}
                className={`wb-composer sticky bottom-0 z-[var(--app-z-in-page-sticky)] md:static shrink-0 border-t border-[#E3E8EE] dark:border-[#262B34] bg-white/95 dark:bg-[#14171C]/95 backdrop-blur md:bg-white md:dark:bg-[#14171C] px-3.5 pt-2.5 md:px-6 md:py-3.5 md:pb-3.5 ${
                  keyboardInset > 0 ? 'pb-2.5' : 'pb-[calc(0.625rem+env(safe-area-inset-bottom,0px))]'
                }`}
              >
                <div className="max-w-5xl mx-auto w-full flex items-center gap-2 md:gap-2.5">
                  <input
                    type="text"
                    enterKeyHint="send"
                    value={composerText}
                    onChange={(e) => setComposerText(e.target.value)}
                    onFocus={() => {
                      if (usesDocumentScroll) {
                        composerFormRef.current?.scrollIntoView?.({ block: 'nearest' })
                      }
                    }}
                    placeholder="发送消息追问 Agent，或输入 !status / !stop / !remember ..."
                    className="flex-1 min-w-0 h-10 px-3.5 rounded-xl border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#0D0F12] text-base md:text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:bg-white dark:focus:bg-[#0F172A] focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                  <button
                    type="submit"
                    disabled={sendingMsg || !composerText.trim()}
                    className="shrink-0 h-10 px-3.5 md:px-4 rounded-xl bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                  >
                    <Send className="w-3.5 h-3.5" />
                    发送
                  </button>
                </div>
              </form>
            </Tabs.Content>

            {/* Runs tab */}
            <Tabs.Content value="runs" className="min-w-0 flex flex-col md:flex-1 md:min-h-0 focus:outline-none">
              <div
                data-testid="runs-section-bar"
                className="shrink-0 border-b border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/60 dark:bg-[#0D0F12]/60 px-3.5 md:px-6"
              >
                <div
                  role="tablist"
                  aria-label="执行记录分区"
                  className="max-w-5xl mx-auto w-full flex items-center gap-1 overflow-x-auto"
                >
                  {(
                    [
                      {
                        id: 'logs' as RunsSection,
                        label: '执行日志',
                        icon: Terminal,
                        count: threadRuns.length,
                        countClass: 'text-[#697386] dark:text-[#768191]',
                        livePulse: hasLiveRun,
                      },
                      {
                        id: 'viz' as RunsSection,
                        label: '执行可视化',
                        icon: Workflow,
                        count: undefined,
                        countClass: '',
                        livePulse: false,
                      },
                      {
                        id: 'board' as RunsSection,
                        label: '任务板',
                        icon: Kanban,
                        count: taskBoardCount,
                        countClass: hasActiveGraph
                          ? 'text-[#5469D4] dark:text-[#A6B3F7]'
                          : 'text-[#697386] dark:text-[#768191]',
                        livePulse: false,
                      },
                      {
                        id: 'verify' as RunsSection,
                        label: '自动化验证',
                        icon: ClipboardCheck,
                        count: wfRuns.length,
                        countClass: wfHasFailed
                          ? 'text-rose-500 dark:text-rose-400'
                          : wfHasLive
                            ? 'text-[#5469D4] dark:text-[#A6B3F7]'
                            : 'text-[#697386] dark:text-[#768191]',
                        livePulse: false,
                      },
                    ] as const
                  ).map((sec) => {
                    const active = runsSection === sec.id
                    const Icon = sec.icon
                    return (
                      <button
                        key={sec.id}
                        type="button"
                        role="tab"
                        aria-selected={active}
                        data-testid={`runs-section-tab-${sec.id}`}
                        onClick={() => setRunsSection(sec.id)}
                        className={`shrink-0 whitespace-nowrap inline-flex items-center gap-1.5 px-2.5 py-2.5 text-xs font-medium border-b-2 -mb-px cursor-pointer transition-colors ${
                          active
                            ? 'border-[#5469D4] text-[#4356B8] dark:border-[#A6B3F7] dark:text-[#A6B3F7]'
                            : 'border-transparent text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
                        }`}
                      >
                        <Icon className="w-3.5 h-3.5 shrink-0" />
                        <span>{sec.label}</span>
                        {sec.livePulse && (
                          <span
                            aria-hidden="true"
                            className="w-1.5 h-1.5 rounded-full bg-[#5469D4] dark:bg-[#A6B3F7] animate-pulse shrink-0"
                          />
                        )}
                        {sec.count !== undefined && (
                          <span className={`font-mono text-[11px] tabular-nums ${active ? '' : sec.countClass}`}>
                            {sec.count}
                          </span>
                        )}
                      </button>
                    )
                  })}
                </div>
              </div>

              <div
                role="tabpanel"
                data-testid={`runs-section-panel-${runsSection}`}
                className="wb-tab-scroll min-w-0 px-3.5 py-4 pb-[calc(1.25rem+env(safe-area-inset-bottom,0px))] md:p-6 md:pb-6 md:flex-1 md:overflow-y-auto"
              >
                <div className="max-w-5xl mx-auto w-full min-w-0 space-y-3.5">
                  {runsSection === 'viz' && (
                    <>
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
                      {batches.length > 0 && (
                        <div className="space-y-2">
                          <div className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                            批次统计
                          </div>
                          {batches.map((b) => (
                            <BatchStatsCard key={b.id} batch={b} agentMap={agentMap} />
                          ))}
                        </div>
                      )}
                    </>
                  )}

                  {runsSection === 'board' && selectedThread && (
                    <TaskBoard
                      threadId={selectedThread.id}
                      graphs={taskGraphs}
                      agents={agents}
                      agentMap={agentMap}
                      nodeLabel={nodeLabel}
                      disabled={selectedThread.status === 'outcome_unknown'}
                      onToast={toast}
                      onSubmitted={() => {
                        void loadThreadTaskGraphs(selectedThread.id)
                        void loadThreadRuns(selectedThread.id)
                      }}
                    />
                  )}

                  {runsSection === 'verify' && (
                    wfRuns.length === 0 ? (
                      <div className="py-12 text-center text-xs text-[#697386]">该 Thread 暂无自动化验证记录</div>
                    ) : (
                      <div className="space-y-2">
                        {wfRuns.map((wr) => {
                          const st = wfRunStatusMeta(wr.status)
                          const live = wr.status === 'queued' || wr.status === 'running'
                          return (
                            <div key={wr.id} className="stripe-card px-3.5 py-3 md:px-4 min-w-0">
                              <div className="flex flex-wrap items-center justify-between gap-2">
                                <div className="flex flex-wrap items-center gap-2 min-w-0">
                                  <Badge tone={st.tone} dot pulse={live}>
                                    {st.label}
                                  </Badge>
                                  <span className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] font-mono break-all">
                                    {wr.task_name}
                                  </span>
                                  {wr.exit_code !== 0 && wr.status !== 'queued' && wr.status !== 'running' && (
                                    <span className="font-mono text-[11px] text-rose-500">exit {wr.exit_code}</span>
                                  )}
                                </div>
                                <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-[#697386] dark:text-[#A3ADB9]">
                                  <span className="font-mono tabular-nums">{fmtDuration(wr.duration_ms)}</span>
                                  <span className="font-mono text-[11px]">{nodeLabel(wr.node_id)}</span>
                                  <span className="font-mono text-[11px]">{fmtTime(wr.started_at || wr.created_at)}</span>
                                </div>
                              </div>
                              {wr.output_tail && (
                                <pre className="mt-2 max-w-full text-[11px] leading-relaxed font-mono text-[#4F5B76] dark:text-[#A3ADB9] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 rounded-lg px-3 py-2 overflow-x-auto md:max-h-40 md:overflow-y-auto whitespace-pre-wrap break-all">
                                  {wr.output_tail}
                                </pre>
                              )}
                            </div>
                          )
                        })}
                      </div>
                    )
                  )}

                  {runsSection === 'logs' && (
                    <>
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
                            <div key={run.id} className="stripe-card overflow-hidden min-w-0" data-testid={`run-card-${run.id}`}>
                              <div className="px-3.5 py-3 md:px-4 md:py-3.5 flex flex-wrap items-center justify-between gap-2">
                                <div className="flex flex-wrap items-center gap-2 md:gap-2.5 min-w-0">
                                  <Badge tone={st.tone} dot pulse={isLive}>
                                    {st.label}
                                  </Badge>
                                  <span className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] break-words">
                                    {ag?.name || run.agent_id}
                                  </span>
                                  {run.is_repair && <Badge tone="amber">修复轮</Badge>}
                                  {run.batch_id && <Badge tone="sky" title={run.batch_id}>批次</Badge>}
                                  {run.metrics?.action_parse === 'local' && <Badge tone="emerald" title="动作块经本地确定性修复，未额外调用模型">本地修复</Badge>}
                                  {run.action && <span className="font-mono text-xs text-[#697386] dark:text-[#A3ADB9] break-all min-w-0">{run.action}</span>}
                                </div>

                                <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5 text-xs text-[#697386] dark:text-[#A3ADB9] min-w-0 w-full sm:w-auto justify-between sm:justify-end">
                                  <span className="inline-flex flex-wrap items-center gap-x-3 gap-y-1 min-w-0">
                                    <span className="font-mono tabular-nums shrink-0 whitespace-nowrap">{fmtDuration(run.duration_ms)}</span>
                                    {run.token_usage && (() => {
                                      const tu = fmtTokenUsage(run.token_usage)
                                      return (
                                        <span title={tu.title} className="font-mono tabular-nums truncate max-w-full sm:max-w-[260px]">
                                          {tu.label}
                                        </span>
                                      )
                                    })()}
                                    <span className="font-mono text-[11px] shrink-0 whitespace-nowrap">{fmtTime(run.started_at)}</span>
                                  </span>
                                  <button
                                    type="button"
                                    onClick={() => void toggleRunLog(run.id)}
                                    className="h-7.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:border-[#5469D4]/40 hover:text-[#5469D4] dark:hover:text-[#A6B3F7] inline-flex items-center shrink-0 whitespace-nowrap cursor-pointer transition-colors"
                                  >
                                    {isLogOpen ? '收起日志' : isLive ? '实时日志' : '查看日志'}
                                  </button>
                                </div>
                              </div>

                              <RunStageMetrics run={run} />

                              {run.error_msg && (
                                <div className="px-3.5 pb-3 md:px-4 md:pb-3.5 text-xs text-rose-600 dark:text-rose-400 font-mono whitespace-pre-wrap break-words [overflow-wrap:anywhere]">{run.error_msg}</div>
                              )}

                              {isLogOpen && (
                                <div className="border-t border-[#E3E8EE] dark:border-[#262B34] bg-[#1A1F36] text-slate-200 p-3.5 md:p-4">
                                  {runLogLoading ? (
                                    <div className="text-xs text-slate-400">加载日志中...</div>
                                  ) : (
                                    <pre className="max-w-full text-[11.5px] leading-relaxed font-mono overflow-x-auto md:max-h-96 md:overflow-y-auto whitespace-pre-wrap break-all">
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
                            className="px-3 py-1.5 rounded-lg border border-dashed border-[#D4DBE3] dark:border-[#323946] text-[11px] font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#4356B8] dark:hover:text-[#A6B3F7] hover:border-[#5469D4]/40 cursor-pointer transition-colors disabled:opacity-50"
                          >
                            {runsPage.loadingMore ? '加载中…' : '加载更早的执行记录'}
                          </button>
                        </div>
                      )}
                    </>
                  )}
                </div>
              </div>
            </Tabs.Content>

            {/* Diff tab */}
            <Tabs.Content value="diff" className="wb-tab-scroll min-w-0 px-3.5 py-4 pb-[calc(1.25rem+env(safe-area-inset-bottom,0px))] md:p-6 md:pb-6 md:flex-1 md:overflow-y-auto focus:outline-none">
              <div className="max-w-5xl mx-auto w-full min-w-0 space-y-3.5 md:space-y-4">
                {isMobile && (
                  <div className="flex md:hidden items-center justify-end gap-2">
                    {diffData?.compare_url && (
                      <a
                        href={diffData.compare_url}
                        target="_blank"
                        rel="noreferrer"
                        className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] inline-flex items-center gap-1 transition-colors"
                      >
                        Compare
                        <ExternalLink className="w-3 h-3" />
                      </a>
                    )}
                    <button
                      type="button"
                      onClick={() => void loadDiff(selectedThread.id)}
                      className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] inline-flex items-center gap-1 cursor-pointer"
                    >
                      <RefreshCw className={`w-3 h-3 ${diffLoading ? 'animate-spin' : ''}`} />
                      刷新 Diff
                    </button>
                  </div>
                )}

                {diffLoading ? (
                  <div className="py-12 text-center text-xs text-[#697386]">正在读取工作区变更...</div>
                ) : diffError ? (
                  <div className="rounded-2xl border border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-500/10 p-3.5 md:p-4 text-xs text-rose-700 dark:text-rose-300 break-words">{diffError}</div>
                ) : !diffData || selectedThread.workspace_type !== 'worktree' ? (
                  <div className="py-12 text-center text-xs text-[#697386]">该 Thread 未关联 Git 工作区</div>
                ) : (
                  <>
                    {diffData.node_error && (
                      <div className="rounded-2xl border border-amber-200 dark:border-amber-500/30 bg-amber-50 dark:bg-amber-500/10 p-3.5 md:p-4 text-xs text-amber-800 dark:text-amber-300 min-w-0">
                        <div className="font-semibold mb-1">无法采集 Diff</div>
                        <div className="font-mono text-[11px] whitespace-pre-wrap break-words [overflow-wrap:anywhere] opacity-90">{diffData.node_error}</div>
                      </div>
                    )}

                    {diffData.diff.dirty && (
                      <div className="rounded-2xl border border-amber-200 dark:border-amber-500/30 bg-amber-50 dark:bg-amber-500/10 p-3.5 md:p-4 text-xs text-amber-800 dark:text-amber-300 min-w-0">
                        <div className="font-semibold mb-1">工作区存在未提交变更</div>
                        {diffData.diff.dirty_status && (
                          <pre className="max-w-full font-mono text-[11px] whitespace-pre-wrap break-words overflow-x-auto opacity-90">{diffData.diff.dirty_status}</pre>
                        )}
                      </div>
                    )}

                    {diffData.diff.commits && (
                      <div className="min-w-0">
                        <div className="text-xs font-semibold text-[#4F5B76] dark:text-[#A3ADB9] mb-2">提交记录</div>
                        <pre className="stripe-card max-w-full p-3.5 md:p-4 text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] overflow-x-auto">
                          {diffData.diff.commits}
                        </pre>
                      </div>
                    )}

                    {diffData.diff.patch ? (
                      <div className="min-w-0 w-full">
                        <DiffViewer patch={diffData.diff.patch} truncated={diffData.diff.truncated} />
                      </div>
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
            <Tabs.Content value="approvals" className="wb-tab-scroll min-w-0 px-3.5 py-4 pb-[calc(1.25rem+env(safe-area-inset-bottom,0px))] md:p-6 md:pb-6 md:flex-1 md:overflow-y-auto focus:outline-none">
              <div className="max-w-5xl mx-auto w-full min-w-0 space-y-3.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <span className="text-xs text-[#697386] dark:text-[#A3ADB9]">
                    {showAllApprovals ? '显示全局审批记录' : '仅显示当前 Thread 审批记录'}
                  </span>
                  <button
                    type="button"
                    onClick={() => setShowAllApprovals((v) => !v)}
                    className="text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline cursor-pointer shrink-0"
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
                        className="stripe-card p-3.5 md:p-4 flex flex-col sm:flex-row sm:flex-wrap sm:items-center sm:justify-between gap-3 min-w-0"
                      >
                        <div className="min-w-0 flex-1 space-y-1.5">
                          <div className="flex flex-wrap items-center gap-2">
                            <Badge tone={st.tone} dot>
                              {st.label}
                            </Badge>
                            <span className="font-mono text-[11px] text-[#697386] dark:text-[#A3ADB9]">{fmtTime(ap.created_at)}</span>
                          </div>
                          <div className="text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] break-all">
                            {ap.action_desc}
                          </div>
                        </div>
                        {ap.status === 'pending' && (
                          <div className="flex items-center gap-2 w-full sm:w-auto shrink-0">
                            <button
                              type="button"
                              disabled={busyAction}
                              onClick={() => decideApproval(ap.id, 'approve')}
                              className="flex-1 sm:flex-none h-8 px-3.5 rounded-lg bg-emerald-600 text-white text-xs font-medium hover:bg-emerald-500 shadow-xs cursor-pointer transition-colors"
                            >
                              批准
                            </button>
                            <button
                              type="button"
                              disabled={busyAction}
                              onClick={() => decideApproval(ap.id, 'reject')}
                              className="flex-1 sm:flex-none h-8 px-3.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-[#F7F8FA] dark:hover:bg-slate-700 cursor-pointer transition-colors"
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
                      className="px-3 py-1.5 rounded-lg border border-dashed border-[#D4DBE3] dark:border-[#323946] text-[11px] font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#4356B8] dark:hover:text-[#A6B3F7] hover:border-[#5469D4]/40 cursor-pointer transition-colors disabled:opacity-50"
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
