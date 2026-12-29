import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import {
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  GitCompareArrows,
  HardDrive,
  RefreshCw,
  Search,
  Server,
  Shield,
  Trash2,
  WifiOff,
  X,
} from 'lucide-react'
import { DiffViewer } from '../components/DiffViewer'
import { Badge, Drawer, SelectField, type BadgeTone } from '../components/ui'
import { storageApi } from '../storageApi'
import type {
  Channel,
  NodeInfo,
  StorageCategoryUsage,
  StorageCleanupExecuteResponse,
  StorageCleanupPreviewResponse,
  StorageNodeScanResult,
  StorageNodeSummary,
  StorageOverviewResponse,
  StorageThreadEntry,
  ToastType,
  WorktreeSyncbackConflict,
  WorktreeSyncbackExecuteResponse,
  WorktreeSyncbackPreviewResponse,
} from '../types'
import { fmtBytes, fmtRelTime } from '../utils'

interface StorageViewProps {
  channels?: Channel[]
  nodes?: NodeInfo[]
  toast: (msg: string, type?: ToastType) => void
}

type ThreadStatusFilter = 'all' | 'reclaimable' | 'protected' | 'managed_local' | 'issues'

const CATEGORY_COLOR: Record<string, string> = {
  worktree: 'bg-[#5469D4] dark:bg-[#7A8CF0]',
  managed_local: 'bg-sky-500 dark:bg-sky-400',
  deps: 'bg-amber-500 dark:bg-amber-400',
  shared_links: 'bg-teal-500 dark:bg-teal-400',
  git_objects: 'bg-violet-500 dark:bg-violet-400',
  dag_temp: 'bg-indigo-400 dark:bg-indigo-300',
  cache: 'bg-emerald-500 dark:bg-emerald-400',
  logs: 'bg-slate-400 dark:bg-slate-500',
  other: 'bg-[#94A3B8] dark:bg-[#64748B]',
}

const WORKSPACE_TYPE_META: Record<string, { label: string; tone: BadgeTone }> = {
  managed_local: { label: '本地托管', tone: 'sky' },
  worktree: { label: '远程工作树', tone: 'indigo' },
  dir: { label: '普通直连', tone: 'neutral' },
  empty: { label: '空工作区', tone: 'neutral' },
}

const CONFLICT_TYPE_LABEL: Record<string, string> = {
  content: '内容冲突',
  dirty_target: '原目录有未提交改动',
  both_modified: '双方同时修改',
  delete_modify: '删除与修改冲突',
}

function isThreadSelectable(t: StorageThreadEntry): boolean {
  return Boolean(
    t.node_online &&
      t.status !== 'offline' &&
      !t.protected &&
      t.can_clean_deps &&
      t.reclaimable_bytes > 0,
  )
}

function disabledSelectReason(t: StorageThreadEntry): string {
  if (!t.node_online || t.status === 'offline') return '节点离线，暂不可操作'
  if (t.protected) return t.protected_reason || '受保护，不可清理'
  if (t.status === 'error' && t.error) return t.error
  if (!t.can_clean_deps || t.reclaimable_bytes <= 0) return '无待清理依赖目录'
  return ''
}

function nodeStatusMeta(n: StorageNodeSummary): { label: string; tone: BadgeTone } {
  if (!n.online || n.status === 'offline') return { label: '离线', tone: 'red' }
  if (n.status === 'error') return { label: '异常', tone: 'red' }
  if (n.status === 'scanning') return { label: '扫描中', tone: 'sky' }
  return { label: '正常', tone: 'emerald' }
}

function diskBarColor(pct: number): string {
  if (pct >= 92) return 'bg-rose-500'
  if (pct >= 80) return 'bg-amber-500'
  return 'bg-[#5469D4] dark:bg-[#7A8CF0]'
}

function categoryBarColor(key: string): string {
  return CATEGORY_COLOR[key] || CATEGORY_COLOR.other
}

function conflictTypeLabel(type: string): string {
  return CONFLICT_TYPE_LABEL[type] || '冲突'
}

export function StorageView({ channels = [], nodes: knownNodes = [], toast }: StorageViewProps) {
  const rootRef = useRef<HTMLDivElement | null>(null)
  const stickyHeaderRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    const root = rootRef.current
    const header = stickyHeaderRef.current
    if (!root || !header) return
    const syncHeaderHeight = () => {
      const h = Math.ceil(header.getBoundingClientRect().height)
      if (h > 0) {
        root.style.setProperty('--storage-sticky-header-h', `${h}px`)
      } else {
        root.style.removeProperty('--storage-sticky-header-h')
      }
    }
    syncHeaderHeight()
    let observer: ResizeObserver | null = null
    if (typeof ResizeObserver !== 'undefined') {
      observer = new ResizeObserver(syncHeaderHeight)
      observer.observe(header)
    }
    window.addEventListener('resize', syncHeaderHeight)
    window.addEventListener('orientationchange', syncHeaderHeight)
    return () => {
      observer?.disconnect()
      window.removeEventListener('resize', syncHeaderHeight)
      window.removeEventListener('orientationchange', syncHeaderHeight)
      root.style.removeProperty('--storage-sticky-header-h')
    }
  }, [])

  const [overview, setOverview] = useState<StorageOverviewResponse | null>(null)
  const [loading, setLoading] = useState(true)
  const [scanning, setScanning] = useState(false)
  const [loadError, setLoadError] = useState('')
  const [scanFailures, setScanFailures] = useState<StorageNodeScanResult[]>([])

  const [nodeFilter, setNodeFilter] = useState<string>('all')
  const [statusFilter, setStatusFilter] = useState<ThreadStatusFilter>('all')
  const [search, setSearch] = useState('')
  const [selectedIds, setSelectedIds] = useState<Set<string>>(() => new Set())

  const [cleanupOpen, setCleanupOpen] = useState(false)
  const [cleanupLoading, setCleanupLoading] = useState(false)
  const [cleanupExecuting, setCleanupExecuting] = useState(false)
  const [cleanupError, setCleanupError] = useState('')
  const [cleanupPreview, setCleanupPreview] = useState<StorageCleanupPreviewResponse | null>(null)
  const [cleanupConfirmed, setCleanupConfirmed] = useState(false)
  const [cleanupTargetIds, setCleanupTargetIds] = useState<string[]>([])
  const [lastCleanupResult, setLastCleanupResult] = useState<StorageCleanupExecuteResponse | null>(null)

  const [syncbackOpen, setSyncbackOpen] = useState(false)
  const [syncbackThread, setSyncbackThread] = useState<StorageThreadEntry | null>(null)
  const [syncbackLoading, setSyncbackLoading] = useState(false)
  const [syncbackExecuting, setSyncbackExecuting] = useState(false)
  const [syncbackError, setSyncbackError] = useState('')
  const [syncbackPreview, setSyncbackPreview] = useState<WorktreeSyncbackPreviewResponse | null>(null)
  const [syncbackConfirmed, setSyncbackConfirmed] = useState(false)
  const [syncbackResult, setSyncbackResult] = useState<WorktreeSyncbackExecuteResponse | null>(null)

  const channelMap = useMemo(() => {
    const m = new Map<string, string>()
    for (const c of channels) {
      m.set(c.id, c.name || c.discord_channel_id || c.id)
    }
    return m
  }, [channels])

  const nodeLabelMap = useMemo(() => {
    const m = new Map<string, string>()
    for (const n of knownNodes) {
      m.set(n.id, n.is_local ? '本机' : n.name || n.id)
    }
    for (const n of overview?.nodes || []) {
      m.set(n.node_id, n.is_local ? '本机' : n.node_name || n.node_id)
    }
    return m
  }, [knownNodes, overview?.nodes])

  const fetchOverview = useCallback(async (targetNode?: string) => {
    setLoading(true)
    setLoadError('')
    try {
      const data = await storageApi.overview(targetNode)
      setOverview(data)
      setSelectedIds((prev) => {
        if (prev.size === 0) return prev
        const valid = new Set(data.threads.filter(isThreadSelectable).map((t) => t.thread_id))
        const next = new Set<string>()
        for (const id of prev) {
          if (valid.has(id)) next.add(id)
        }
        return next
      })
    } catch (err) {
      setLoadError(err instanceof Error ? err.message : '读取存储概览失败')
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    void fetchOverview(nodeFilter)
  }, [fetchOverview, nodeFilter])

  async function handleScan() {
    setScanning(true)
    setLoadError('')
    setScanFailures([])
    try {
      const data = await storageApi.scan({ node_id: nodeFilter === 'all' ? undefined : nodeFilter })
      setOverview(data)
      const failures = (data.node_results || []).filter((r) => !r.ok)
      setScanFailures(failures)
      setSelectedIds((prev) => {
        if (prev.size === 0) return prev
        const valid = new Set(data.threads.filter(isThreadSelectable).map((t) => t.thread_id))
        const next = new Set<string>()
        for (const id of prev) {
          if (valid.has(id)) next.add(id)
        }
        return next
      })
      if (failures.length > 0) {
        toast(`扫描完成，${failures.length} 个节点失败`, 'err')
      } else {
        toast('存储扫描已刷新', 'ok')
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : '存储扫描失败'
      setLoadError(msg)
      toast(msg, 'err')
    } finally {
      setScanning(false)
    }
  }

  const nodeOptions = useMemo(() => {
    const opts = [{ value: 'all', label: '全部节点' }]
    const seen = new Set<string>()
    for (const n of overview?.nodes || []) {
      if (seen.has(n.node_id)) continue
      seen.add(n.node_id)
      opts.push({
        value: n.node_id,
        label: n.is_local ? '本机' : n.node_name || n.node_id,
      })
    }
    for (const n of knownNodes) {
      if (seen.has(n.id)) continue
      seen.add(n.id)
      opts.push({
        value: n.id,
        label: n.is_local ? '本机' : n.name || n.id,
      })
    }
    return opts
  }, [overview?.nodes, knownNodes])

  const filteredThreads = useMemo(() => {
    const list = overview?.threads || []
    const q = search.trim().toLowerCase()
    return list.filter((t) => {
      if (nodeFilter !== 'all' && t.node_id !== nodeFilter) return false
      if (statusFilter === 'reclaimable' && !isThreadSelectable(t)) return false
      if (statusFilter === 'protected' && !t.protected) return false
      if (statusFilter === 'managed_local' && t.workspace_type !== 'managed_local' && !t.syncback_available) {
        return false
      }
      if (statusFilter === 'issues' && t.node_online && t.status !== 'offline' && t.status !== 'error') {
        return false
      }
      if (!q) return true
      const chName = t.channel_name || channelMap.get(t.channel_id) || ''
      return `${t.thread_title} ${t.thread_id} ${chName} ${t.workspace_path} ${t.branch_name || ''} ${t.protected_reason || ''}`
        .toLowerCase()
        .includes(q)
    })
  }, [overview?.threads, nodeFilter, statusFilter, search, channelMap])

  const selectableFiltered = useMemo(() => filteredThreads.filter(isThreadSelectable), [filteredThreads])

  const allSelectableChecked =
    selectableFiltered.length > 0 && selectableFiltered.every((t) => selectedIds.has(t.thread_id))

  const selectedThreads = useMemo(() => {
    const map = new Map((overview?.threads || []).map((t) => [t.thread_id, t]))
    const list: StorageThreadEntry[] = []
    for (const id of selectedIds) {
      const item = map.get(id)
      if (item && isThreadSelectable(item)) list.push(item)
    }
    return list
  }, [overview?.threads, selectedIds])

  const selectedReclaimableBytes = useMemo(
    () => selectedThreads.reduce((sum, t) => sum + (t.reclaimable_bytes || 0), 0),
    [selectedThreads],
  )

  const summaryStats = useMemo(() => {
    const nodesList = overview?.nodes || []
    const threadsList = overview?.threads || []
    const onlineNodes = nodesList.filter((n) => n.online && n.status !== 'offline').length
    const issueNodes = nodesList.filter((n) => !n.online || n.status === 'offline' || n.status === 'error').length
    const protectedCount = threadsList.filter((t) => t.protected).length
    const issueThreads = threadsList.filter((t) => !t.node_online || t.status === 'offline' || t.status === 'error').length
    return {
      totalNodes: nodesList.length,
      onlineNodes,
      issueNodes,
      protectedCount,
      issueThreads,
    }
  }, [overview])

  const categories: StorageCategoryUsage[] = useMemo(() => {
    const list = overview?.categories || []
    return list.filter((c) => c.bytes > 0 || (c.count ?? 0) > 0)
  }, [overview?.categories])

  const categoryTotalBytes = useMemo(
    () => categories.reduce((sum, c) => sum + Math.max(0, c.bytes || 0), 0),
    [categories],
  )

  function toggleRow(threadId: string) {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (next.has(threadId)) next.delete(threadId)
      else next.add(threadId)
      return next
    })
  }

  function toggleSelectAll() {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (allSelectableChecked) {
        for (const t of selectableFiltered) next.delete(t.thread_id)
      } else {
        for (const t of selectableFiltered) next.add(t.thread_id)
      }
      return next
    })
  }

  async function openCleanupPreview(threadIds: string[]) {
    if (threadIds.length === 0) return
    setCleanupTargetIds(threadIds)
    setCleanupConfirmed(false)
    setCleanupError('')
    setCleanupPreview(null)
    setCleanupOpen(true)
    setCleanupLoading(true)
    try {
      const preview = await storageApi.previewCleanup({ thread_ids: threadIds, mode: 'deps' })
      setCleanupPreview(preview)
    } catch (err) {
      setCleanupError(err instanceof Error ? err.message : '生成清理预览失败')
    } finally {
      setCleanupLoading(false)
    }
  }

  async function handleExecuteCleanup() {
    if (!cleanupPreview || !cleanupConfirmed) return
    const cleanableIds = cleanupPreview.items.filter((i) => i.can_clean).map((i) => i.thread_id)
    const ids = cleanableIds.length > 0 ? cleanableIds : cleanupTargetIds
    setCleanupExecuting(true)
    setCleanupError('')
    try {
      const result = await storageApi.executeCleanup({
        preview_id: cleanupPreview.preview_id,
        thread_ids: ids,
        mode: 'deps',
        confirm: true,
      })
      setLastCleanupResult(result)
      setCleanupOpen(false)
      setSelectedIds((prev) => {
        const next = new Set(prev)
        for (const id of ids) next.delete(id)
        return next
      })
      if (result.failed_count > 0) {
        toast(`清理完成：成功 ${result.succeeded_count} 项，失败 ${result.failed_count} 项`, 'err')
      } else {
        toast(`已释放 ${fmtBytes(result.freed_bytes)}`, 'ok')
      }
      await fetchOverview(nodeFilter)
    } catch (err) {
      const msg = err instanceof Error ? err.message : '执行依赖清理失败'
      setCleanupError(msg)
      toast(msg, 'err')
    } finally {
      setCleanupExecuting(false)
    }
  }

  async function openSyncbackPreview(thread: StorageThreadEntry) {
    setSyncbackThread(thread)
    setSyncbackOpen(true)
    setSyncbackLoading(true)
    setSyncbackError('')
    setSyncbackPreview(null)
    setSyncbackConfirmed(false)
    setSyncbackResult(null)
    try {
      const preview = await storageApi.previewSyncback(thread.thread_id)
      setSyncbackPreview(preview)
    } catch (err) {
      setSyncbackError(err instanceof Error ? err.message : '获取回源预览失败')
    } finally {
      setSyncbackLoading(false)
    }
  }

  async function handleExecuteSyncback() {
    if (!syncbackThread || !syncbackPreview || !syncbackConfirmed) return
    if (!syncbackPreview.can_apply || syncbackPreview.has_conflicts) return
    setSyncbackExecuting(true)
    setSyncbackError('')
    try {
      const res = await storageApi.executeSyncback(syncbackThread.thread_id, {
        preview_id: syncbackPreview.preview_id,
        confirm: true,
      })
      setSyncbackResult(res)
      if (res.ok) {
        toast(res.message || '已成功回源至原目录', 'ok')
        await fetchOverview(nodeFilter)
      } else {
        if (res.conflicts && res.conflicts.length > 0) {
          setSyncbackPreview((prev) =>
            prev
              ? {
                  ...prev,
                  has_conflicts: true,
                  can_apply: false,
                  conflicts: res.conflicts || prev.conflicts,
                  block_reason: res.error || '回源时检测到冲突，已中止应用',
                }
              : prev,
          )
        }
        const msg = res.error || '回源失败'
        setSyncbackError(msg)
        toast(msg, 'err')
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : '执行回源失败'
      setSyncbackError(msg)
      toast(msg, 'err')
    } finally {
      setSyncbackExecuting(false)
    }
  }

  const filterChips: Array<{ id: ThreadStatusFilter; label: string }> = [
    { id: 'all', label: '全部' },
    { id: 'reclaimable', label: '可清理' },
    { id: 'protected', label: '受保护' },
    { id: 'managed_local', label: '本地托管' },
    { id: 'issues', label: '失败/离线' },
  ]

  return (
    <div
      ref={rootRef}
      data-testid="storage-view"
      className="overflow-y-visible md:flex-1 md:min-h-0 md:overflow-y-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:flex-none [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible"
    >
      {/* Sticky Header */}
      <div
        ref={stickyHeaderRef}
        data-testid="storage-sticky-header"
        className="app-sticky-bar border-b border-[#E3E8EE] dark:border-[#262B34]"
      >
        <div className="max-w-6xl mx-auto px-4 sm:px-8 py-2 sm:py-2.5 lg:py-3.5 flex flex-wrap sm:flex-nowrap items-center justify-between gap-2 sm:gap-4">
          <h1 className="order-1 text-base sm:text-xl font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0">
            存储管理
          </h1>
          <div className="order-3 sm:order-2 w-full sm:w-40 sm:ml-auto min-w-0">
            <SelectField
              value={nodeFilter}
              onValueChange={(v) => setNodeFilter(v || 'all')}
              options={nodeOptions}
              placeholder="筛选节点"
            />
          </div>
          <button
            type="button"
            onClick={() => void handleScan()}
            disabled={scanning}
            className="order-2 sm:order-3 h-8 sm:h-9 px-3 sm:px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer shrink-0 whitespace-nowrap disabled:opacity-50 transition-colors"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${scanning ? 'animate-spin' : ''}`} />
            {scanning ? '扫描中...' : '扫描刷新'}
          </button>
        </div>
      </div>

      <div className="max-w-6xl mx-auto px-4 sm:px-8 py-5 sm:py-6 md:py-7 space-y-6">
        <p className="text-xs text-[#697386] dark:text-[#768191]">
          查看节点磁盘容量、工作区分类占用与可释放依赖空间，并处理托管本地工作树手动回源。
        </p>

        {/* Global Error */}
        {loadError && (
          <div className="rounded-lg border border-rose-200 dark:border-rose-500/30 bg-rose-50/80 dark:bg-rose-500/10 px-4 py-3 text-xs text-rose-700 dark:text-rose-200 flex items-start justify-between gap-3">
            <div className="flex items-start gap-2 min-w-0">
              <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5 text-rose-600 dark:text-rose-400" />
              <div className="min-w-0 break-words">
                <span className="font-semibold mr-1.5">存储数据加载失败：</span>
                {loadError}
              </div>
            </div>
            <button
              type="button"
              onClick={() => void fetchOverview(nodeFilter)}
              className="shrink-0 h-7 px-2.5 rounded-md border border-rose-200 dark:border-rose-500/30 bg-white dark:bg-[#1A1E25] text-[11px] font-medium text-rose-700 dark:text-rose-200 hover:bg-rose-100/60 cursor-pointer"
            >
              重试
            </button>
          </div>
        )}

        {/* Partial Node Scan Failures */}
        {scanFailures.length > 0 && (
          <div className="rounded-lg border border-amber-200 dark:border-amber-500/30 bg-amber-50/75 dark:bg-amber-500/10 px-4 py-3 text-xs text-amber-800 dark:text-amber-200 space-y-1">
            <div className="font-semibold flex items-center gap-1.5">
              <AlertTriangle className="w-3.5 h-3.5 text-amber-600 dark:text-amber-400" />
              部分节点扫描失败
            </div>
            <ul className="space-y-0.5 pl-5 list-disc">
              {scanFailures.map((f) => (
                <li key={f.node_id}>
                  <span className="font-medium">{nodeLabelMap.get(f.node_id) || f.node_id}</span>
                  <span className="opacity-80">：{f.error || '未知错误'}</span>
                </li>
              ))}
            </ul>
          </div>
        )}

        {/* Cleanup Execution Summary Banner */}
        {lastCleanupResult && (
          <div
            className={`rounded-lg border px-4 py-3 text-xs flex items-start justify-between gap-3 ${
              lastCleanupResult.failed_count > 0
                ? 'border-amber-200 dark:border-amber-500/30 bg-amber-50/75 dark:bg-amber-500/10 text-amber-900 dark:text-amber-100'
                : 'border-emerald-200 dark:border-emerald-500/30 bg-emerald-50/75 dark:bg-emerald-500/10 text-emerald-900 dark:text-emerald-100'
            }`}
          >
            <div className="space-y-1.5 min-w-0 flex-1">
              <div className="font-semibold flex flex-wrap items-center gap-x-2 gap-y-1">
                {lastCleanupResult.failed_count > 0 ? (
                  <AlertTriangle className="w-3.5 h-3.5 text-amber-600 dark:text-amber-400 shrink-0" />
                ) : (
                  <CheckCircle2 className="w-3.5 h-3.5 text-emerald-600 dark:text-emerald-400 shrink-0" />
                )}
                <span>依赖清理结果：已释放 {fmtBytes(lastCleanupResult.freed_bytes)}</span>
                <span className="font-normal opacity-80">
                  成功 {lastCleanupResult.succeeded_count} 项 · 跳过 {lastCleanupResult.skipped_count} 项 · 失败{' '}
                  {lastCleanupResult.failed_count} 项
                </span>
              </div>
              {lastCleanupResult.results.some((r) => r.status === 'failed' || r.status === 'skipped') && (
                <ul className="pl-5 list-disc space-y-0.5 text-[11px] opacity-90">
                  {lastCleanupResult.results
                    .filter((r) => r.status === 'failed' || r.status === 'skipped')
                    .map((r) => (
                      <li key={`${r.thread_id}-${r.status}`}>
                        <span className="font-medium">{r.thread_title || r.thread_id}</span>
                        <span>：{r.status === 'failed' ? r.error || '清理失败' : r.reason || '已跳过'}</span>
                      </li>
                    ))}
                </ul>
              )}
            </div>
            <button
              type="button"
              aria-label="关闭结果提示"
              onClick={() => setLastCleanupResult(null)}
              className="rounded p-1 hover:bg-black/5 dark:hover:bg-white/10 cursor-pointer shrink-0"
            >
              <X className="w-3.5 h-3.5" />
            </button>
          </div>
        )}

        {/* KPI Cards */}
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-3.5">
          <div className="stripe-card p-4">
            <div className="text-[11px] font-medium text-[#697386] dark:text-[#768191]">工作区总占用</div>
            <div className="mt-1.5 text-lg font-semibold font-mono tabular-nums text-[#1A1F36] dark:text-[#F1F3F6]">
              {overview ? fmtBytes(overview.total_workspace_bytes) : '-'}
            </div>
            <div className="mt-1 text-[11px] text-[#697386] dark:text-[#768191]">
              {overview?.scanned_at ? `上次扫描：${fmtRelTime(overview.scanned_at)}` : '尚未扫描'}
            </div>
          </div>
          <div className="stripe-card p-4">
            <div className="text-[11px] font-medium text-[#697386] dark:text-[#768191]">可释放依赖空间</div>
            <div className="mt-1.5 text-lg font-semibold font-mono tabular-nums text-amber-700 dark:text-amber-300">
              {overview ? fmtBytes(overview.total_reclaimable_bytes) : '-'}
            </div>
            <div className="mt-1 text-[11px] text-[#697386] dark:text-[#768191]">仅清理可重建依赖目录</div>
          </div>
          <div className="stripe-card p-4">
            <div className="text-[11px] font-medium text-[#697386] dark:text-[#768191]">节点状态</div>
            <div className="mt-1.5 text-lg font-semibold font-mono tabular-nums text-[#1A1F36] dark:text-[#F1F3F6]">
              {overview ? `${summaryStats.onlineNodes}/${summaryStats.totalNodes}` : '-'}
            </div>
            <div
              className={`mt-1 text-[11px] ${
                summaryStats.issueNodes > 0 ? 'text-rose-600 dark:text-rose-400' : 'text-[#697386] dark:text-[#768191]'
              }`}
            >
              {summaryStats.issueNodes > 0 ? `${summaryStats.issueNodes} 个节点离线或异常` : '所有节点在线'}
            </div>
          </div>
          <div className="stripe-card p-4">
            <div className="text-[11px] font-medium text-[#697386] dark:text-[#768191]">受保护 / 异常会话</div>
            <div className="mt-1.5 text-lg font-semibold font-mono tabular-nums text-[#1A1F36] dark:text-[#F1F3F6]">
              {overview ? `${summaryStats.protectedCount} / ${summaryStats.issueThreads}` : '-'}
            </div>
            <div className="mt-1 text-[11px] text-[#697386] dark:text-[#768191]">运行中与原目录已自动保护</div>
          </div>
        </div>

        {/* Node Disk Capacity */}
        <section className="space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] inline-flex items-center gap-1.5">
              <Server className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0]" />
              节点磁盘容量
            </h2>
          </div>

          {loading && !overview ? (
            <div className="stripe-card p-8 text-center text-xs text-[#697386] dark:text-[#768191]">
              正在读取节点存储状态...
            </div>
          ) : (overview?.nodes || []).length === 0 ? (
            <div className="stripe-card border-dashed p-8 text-center text-xs text-[#697386] dark:text-[#768191]">
              暂无节点存储数据，可点击「扫描刷新」触发采集。
            </div>
          ) : (
            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              {(overview?.nodes || []).map((n) => {
                const st = nodeStatusMeta(n)
                const total = Math.max(0, n.disk_total_bytes || 0)
                const used = Math.max(0, n.disk_used_bytes || 0)
                const free = Math.max(0, n.disk_free_bytes || 0)
                const usedPct = total > 0 ? Math.min(100, Math.round((used / total) * 100)) : 0
                return (
                  <div key={n.node_id} className="stripe-card p-4 space-y-3">
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <div className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] flex items-center gap-1.5 truncate">
                          <HardDrive className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] shrink-0" />
                          <span className="truncate">{n.is_local ? '本机' : n.node_name || n.node_id}</span>
                          {n.is_local && <Badge tone="neutral">主控</Badge>}
                        </div>
                        <div className="mt-0.5 text-[11px] font-mono text-[#697386] dark:text-[#768191] truncate">
                          {n.node_id}
                          {n.scanned_at ? ` · 扫描于 ${fmtRelTime(n.scanned_at)}` : ''}
                        </div>
                      </div>
                      <Badge tone={st.tone}>
                        {!n.online && <WifiOff className="w-2.5 h-2.5" />}
                        {st.label}
                      </Badge>
                    </div>

                    {n.error && (
                      <div className="rounded-md border border-rose-200/80 dark:border-rose-500/25 bg-rose-50/70 dark:bg-rose-500/10 px-2.5 py-1.5 text-[11px] text-rose-700 dark:text-rose-300">
                        {n.error}
                      </div>
                    )}

                    {n.online && total > 0 ? (
                      <div className="space-y-1.5">
                        <div className="flex items-center justify-between text-[11px] tabular-nums">
                          <span className="text-[#4F5B76] dark:text-[#A3ADB9]">
                            已用 <span className="font-mono font-medium text-[#1A1F36] dark:text-[#F1F3F6]">{fmtBytes(used)}</span> /{' '}
                            <span className="font-mono">{fmtBytes(total)}</span>
                          </span>
                          <span className="font-mono text-[#697386] dark:text-[#768191]">
                            可用 {fmtBytes(free)}（{usedPct}%）
                          </span>
                        </div>
                        <div className="h-2 w-full rounded-full bg-[#E3E8EE] dark:bg-[#262B34] overflow-hidden">
                          <div
                            className={`h-full transition-all duration-200 ${diskBarColor(usedPct)}`}
                            style={{ width: `${usedPct}%` }}
                          />
                        </div>
                      </div>
                    ) : !n.online ? (
                      <div className="text-[11px] text-[#697386] dark:text-[#768191]">
                        节点当前离线，仅保留上次已知统计，恢复在线后可重新扫描。
                      </div>
                    ) : (
                      <div className="text-[11px] text-[#697386] dark:text-[#768191]">暂无磁盘容量读数</div>
                    )}

                    <div className="pt-2.5 border-t border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap items-center justify-between gap-2 text-[11px]">
                      <div className="flex flex-wrap items-center gap-1.5">
                        <span className="text-[#697386] dark:text-[#768191] tabular-nums">
                          工作区 <span className="font-mono text-[#1A1F36] dark:text-[#F1F3F6]">{fmtBytes(n.workspace_bytes)}</span>
                        </span>
                        <span className="text-[#CBD5E1] dark:text-[#3A4250]">·</span>
                        <span className="text-[#697386] dark:text-[#768191] tabular-nums">
                          可释放 <span className="font-mono text-amber-700 dark:text-amber-300">{fmtBytes(n.reclaimable_bytes)}</span>
                        </span>
                        <span className="text-[#CBD5E1] dark:text-[#3A4250]">·</span>
                        <span className="text-[#697386] dark:text-[#768191] tabular-nums">{n.thread_count} 个会话</span>
                      </div>
                    </div>

                    {n.categories && n.categories.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {n.categories.map((c) => (
                          <span
                            key={c.key}
                            className="inline-flex items-center gap-1.5 rounded-[5px] border border-[#E3E8EE] dark:border-[#2C333F] bg-[#F7F8FA] dark:bg-[#1A1E25] px-2 py-0.5 text-[10px] text-[#4F5B76] dark:text-[#A3ADB9]"
                          >
                            <span className={`w-1.5 h-1.5 rounded-full ${categoryBarColor(c.key)}`} />
                            <span>{c.label}</span>
                            <span className="font-mono tabular-nums text-[#1A1F36] dark:text-[#F1F3F6]">{fmtBytes(c.bytes)}</span>
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                )
              })}
            </div>
          )}
        </section>

        {/* Workspace Category Breakdown */}
        <section className="stripe-card p-4 space-y-3.5">
          <div className="flex items-center justify-between gap-2">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">工作区分类占用</h2>
            <span className="text-[11px] font-mono tabular-nums text-[#697386] dark:text-[#768191]">
              合计 {fmtBytes(categoryTotalBytes || overview?.total_workspace_bytes || 0)}
            </span>
          </div>

          {categories.length === 0 ? (
            <div className="text-xs text-[#697386] dark:text-[#768191] py-2">暂无分类占用明细。</div>
          ) : (
            <>
              <div className="h-2.5 w-full rounded-full bg-[#E3E8EE] dark:bg-[#262B34] overflow-hidden flex">
                {categories.map((c) => {
                  const pct = categoryTotalBytes > 0 ? (Math.max(0, c.bytes) / categoryTotalBytes) * 100 : 0
                  if (pct <= 0) return null
                  return (
                    <div
                      key={c.key}
                      title={`${c.label}：${fmtBytes(c.bytes)}（${pct.toFixed(1)}%）`}
                      className={`h-full ${categoryBarColor(c.key)}`}
                      style={{ width: `${Math.max(pct, 1)}%` }}
                    />
                  )
                })}
              </div>

              <div className="grid grid-cols-2 sm:grid-cols-3 lg:grid-cols-4 gap-2.5">
                {categories.map((c) => {
                  const pct = categoryTotalBytes > 0 ? Math.round((Math.max(0, c.bytes) / categoryTotalBytes) * 100) : 0
                  return (
                    <div
                      key={c.key}
                      className="rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/70 dark:bg-[#1A1E25]/40 px-3 py-2 flex items-center justify-between gap-2"
                    >
                      <div className="min-w-0 flex items-center gap-2">
                        <span className={`w-2 h-2 rounded-full shrink-0 ${categoryBarColor(c.key)}`} />
                        <div className="min-w-0">
                          <div className="text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6] truncate">{c.label}</div>
                          <div className="text-[10px] text-[#697386] dark:text-[#768191] tabular-nums">
                            {pct}%{c.count !== undefined ? ` · ${c.count} 项` : ''}
                          </div>
                        </div>
                      </div>
                      <span className="text-xs font-mono tabular-nums text-[#1A1F36] dark:text-[#F1F3F6] shrink-0">
                        {fmtBytes(c.bytes)}
                      </span>
                    </div>
                  )
                })}
              </div>
            </>
          )}
        </section>

        {/* Thread Usage & Batch Cleanup Table */}
        <section className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
              会话空间与可释放明细
            </h2>
            <div className="flex flex-wrap items-center gap-2 w-full sm:w-auto">
              <div className="flex items-center gap-1 flex-wrap">
                {filterChips.map((chip) => (
                  <button
                    key={chip.id}
                    type="button"
                    onClick={() => setStatusFilter(chip.id)}
                    className={`h-7 px-2.5 rounded-md text-[11px] font-medium border cursor-pointer transition-colors ${
                      statusFilter === chip.id
                        ? 'border-[#5469D4]/30 bg-[#5469D4]/[0.08] text-[#3F51B5] dark:border-[#7A8CF0]/35 dark:bg-[#7A8CF0]/[0.14] dark:text-[#A6B3F7]'
                        : 'border-[#E3E8EE] dark:border-[#2C333F] bg-white dark:bg-[#14171C] text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25]'
                    }`}
                  >
                    {chip.label}
                  </button>
                ))}
              </div>
              <div className="relative flex-1 sm:w-56">
                <Search className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] absolute left-2.5 top-2 pointer-events-none" />
                <input
                  type="text"
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  placeholder="搜索会话、频道或路径..."
                  className="w-full h-7.5 pl-8 pr-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15"
                />
              </div>
            </div>
          </div>

          {selectedThreads.length > 0 && (
            <div
              data-testid="storage-batch-bar"
              style={{ top: 'calc(var(--app-sticky-top, 0px) + var(--storage-sticky-header-h, 0px))' }}
              className="sticky z-[var(--app-z-in-page-sticky)] rounded-lg border border-[#5469D4]/30 dark:border-[#7A8CF0]/35 bg-[#EEF1FC] dark:bg-[#191E30] shadow-xs px-3.5 sm:px-4 py-2.5 flex flex-wrap items-center justify-between gap-2.5"
            >
              <div className="text-xs text-[#1A1F36] dark:text-[#F1F3F6] tabular-nums">
                已选择 <span className="font-semibold font-mono">{selectedThreads.length}</span> 项，预计可释放{' '}
                <span className="font-semibold font-mono text-amber-700 dark:text-amber-300">
                  {fmtBytes(selectedReclaimableBytes)}
                </span>
              </div>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => setSelectedIds(new Set())}
                  className="h-8 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] cursor-pointer"
                >
                  取消选择
                </button>
                <button
                  type="button"
                  onClick={() => void openCleanupPreview(selectedThreads.map((t) => t.thread_id))}
                  className="h-8 px-3 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer transition-colors"
                >
                  <Trash2 className="w-3.5 h-3.5" />
                  预览清理所选
                </button>
              </div>
            </div>
          )}

          <div className="stripe-card overflow-hidden">
            {filteredThreads.length === 0 ? (
              <div className="p-10 text-center text-xs text-[#697386] dark:text-[#768191]">
                {loading && !overview ? '正在加载会话空间明细...' : '当前筛选条件下没有会话记录。'}
              </div>
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full text-left border-collapse">
                  <thead>
                    <tr className="border-b border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 text-[11px] font-medium text-[#697386] dark:text-[#768191]">
                      <th className="w-10 px-4 py-2.5">
                        <input
                          type="checkbox"
                          aria-label="全选可清理会话"
                          checked={allSelectableChecked}
                          disabled={selectableFiltered.length === 0}
                          onChange={toggleSelectAll}
                          className="rounded border-[#CBD5E1] accent-[#5469D4] cursor-pointer disabled:cursor-not-allowed"
                        />
                      </th>
                      <th className="px-3 py-2.5">会话与工作区</th>
                      <th className="px-3 py-2.5">节点</th>
                      <th className="px-3 py-2.5 text-right">总大小</th>
                      <th className="px-3 py-2.5 text-right">可释放空间</th>
                      <th className="px-3 py-2.5">状态与保护原因</th>
                      <th className="px-4 py-2.5 text-right">操作</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-[#E3E8EE] dark:divide-[#262B34] text-xs">
                    {filteredThreads.map((t) => {
                      const selectable = isThreadSelectable(t)
                      const disabledReason = disabledSelectReason(t)
                      const checked = selectedIds.has(t.thread_id)
                      const wsMeta = WORKSPACE_TYPE_META[t.workspace_type] || {
                        label: t.workspace_type || '工作区',
                        tone: 'neutral' as BadgeTone,
                      }
                      const chLabel = t.channel_name || channelMap.get(t.channel_id) || t.channel_id
                      const nodeLabel = nodeLabelMap.get(t.node_id) || t.node_id || '未知'
                      const canSyncback = Boolean(t.workspace_type === 'managed_local' || t.syncback_available)

                      return (
                        <tr
                          key={t.thread_id}
                          className={`hover:bg-[#F7F8FA]/70 dark:hover:bg-[#1A1E25]/40 transition-colors ${
                            checked ? 'bg-[#5469D4]/[0.04] dark:bg-[#7A8CF0]/[0.08]' : ''
                          }`}
                        >
                          <td className="px-4 py-3 align-top">
                            <input
                              type="checkbox"
                              aria-label={`选择会话 ${t.thread_title || t.thread_id}`}
                              checked={checked}
                              disabled={!selectable}
                              title={selectable ? '加入批量清理列表' : disabledReason}
                              onChange={() => toggleRow(t.thread_id)}
                              className="rounded border-[#CBD5E1] accent-[#5469D4] cursor-pointer disabled:cursor-not-allowed mt-0.5"
                            />
                          </td>
                          <td className="px-3 py-3 align-top min-w-[220px]">
                            <div className="flex flex-wrap items-center gap-1.5">
                              <span className="font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
                                {t.thread_title || t.thread_id}
                              </span>
                              <Badge tone={wsMeta.tone}>{wsMeta.label}</Badge>
                            </div>
                            <div className="mt-0.5 text-[11px] text-[#697386] dark:text-[#768191]">
                              {chLabel ? `# ${chLabel}` : t.thread_id}
                              {t.branch_name ? ` · 分支 ${t.branch_name}` : ''}
                            </div>
                            {t.workspace_path && (
                              <div
                                className="mt-0.5 font-mono text-[10px] text-[#697386] dark:text-[#768191] truncate max-w-[320px]"
                                title={t.workspace_path}
                              >
                                {t.workspace_path}
                              </div>
                            )}
                          </td>
                          <td className="px-3 py-3 align-top whitespace-nowrap">
                            <span
                              className={
                                t.node_online && t.status !== 'offline'
                                  ? 'text-[#1A1F36] dark:text-[#F1F3F6]'
                                  : 'text-rose-600 dark:text-rose-400 font-medium'
                              }
                            >
                              {nodeLabel}
                            </span>
                          </td>
                          <td className="px-3 py-3 align-top text-right font-mono tabular-nums whitespace-nowrap text-[#1A1F36] dark:text-[#F1F3F6]">
                            {fmtBytes(t.total_bytes)}
                          </td>
                          <td className="px-3 py-3 align-top text-right whitespace-nowrap">
                            <div
                              className={`font-mono tabular-nums ${
                                t.reclaimable_bytes > 0 && !t.protected
                                  ? 'font-medium text-amber-700 dark:text-amber-300'
                                  : 'text-[#697386] dark:text-[#768191]'
                              }`}
                            >
                              {fmtBytes(t.reclaimable_bytes)}
                            </div>
                            {t.cleanup_targets && t.cleanup_targets.length > 0 && (
                              <div className="mt-0.5 flex flex-wrap justify-end gap-1">
                                {t.cleanup_targets.slice(0, 3).map((tg) => (
                                  <span
                                    key={`${tg.name}-${tg.path || ''}`}
                                    className="rounded bg-[#F3F5F8] dark:bg-[#1A1E25] px-1 py-0.5 font-mono text-[10px] text-[#697386] dark:text-[#A3ADB9]"
                                  >
                                    {tg.name}
                                  </span>
                                ))}
                                {t.cleanup_targets.length > 3 && (
                                  <span className="text-[10px] text-[#697386]">+{t.cleanup_targets.length - 3}</span>
                                )}
                              </div>
                            )}
                          </td>
                          <td className="px-3 py-3 align-top max-w-[240px]">
                            {!t.node_online || t.status === 'offline' ? (
                              <div className="space-y-1">
                                <Badge tone="red">
                                  <WifiOff className="w-2.5 h-2.5" />
                                  节点离线
                                </Badge>
                                {t.error && (
                                  <div className="text-[11px] text-rose-600 dark:text-rose-400 leading-snug">
                                    {t.error}
                                  </div>
                                )}
                              </div>
                            ) : t.status === 'error' ? (
                              <div className="space-y-1">
                                <Badge tone="red">失败</Badge>
                                {t.error && (
                                  <div className="text-[11px] text-rose-600 dark:text-rose-400 leading-snug">
                                    {t.error}
                                  </div>
                                )}
                              </div>
                            ) : t.protected ? (
                              <div className="space-y-1">
                                <Badge tone="amber">
                                  <Shield className="w-2.5 h-2.5" />
                                  受保护
                                </Badge>
                                <div className="text-[11px] text-[#4F5B76] dark:text-[#A3ADB9] leading-snug">
                                  {t.protected_reason || '当前处于保护状态，不可清理'}
                                </div>
                              </div>
                            ) : selectable ? (
                              <Badge tone="emerald">可清理依赖</Badge>
                            ) : (
                              <Badge tone="neutral">无待清理依赖</Badge>
                            )}
                          </td>
                          <td className="px-4 py-3 align-top text-right whitespace-nowrap">
                            <div className="inline-flex items-center justify-end gap-1.5">
                              {canSyncback && (
                                <button
                                  type="button"
                                  disabled={!t.node_online || t.status === 'offline'}
                                  title={!t.node_online || t.status === 'offline' ? '节点离线，无法预览回源' : undefined}
                                  onClick={() => void openSyncbackPreview(t)}
                                  className="h-7 px-2.5 rounded-md border border-sky-200 dark:border-sky-500/30 bg-sky-50/70 dark:bg-sky-500/10 text-[11px] font-medium text-sky-800 dark:text-sky-200 hover:bg-sky-100/70 dark:hover:bg-sky-500/20 inline-flex items-center gap-1 cursor-pointer disabled:opacity-40 disabled:cursor-not-allowed transition-colors"
                                >
                                  <GitCompareArrows className="w-3 h-3" />
                                  回源预览
                                </button>
                              )}
                              {selectable && (
                                <button
                                  type="button"
                                  onClick={() => void openCleanupPreview([t.thread_id])}
                                  className="h-7 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:border-[#5469D4]/50 hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] inline-flex items-center gap-1 cursor-pointer transition-colors"
                                >
                                  <Trash2 className="w-3 h-3" />
                                  清理预览
                                </button>
                              )}
                            </div>
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        </section>
      </div>

      {/* Dependency Cleanup Preview & Double Confirmation Dialog */}
      <Dialog.Root
        open={cleanupOpen}
        onOpenChange={(open) => {
          if (cleanupExecuting) return
          setCleanupOpen(open)
        }}
      >
        <Dialog.Portal>
          <Dialog.Overlay className="fixed inset-0 z-[60] bg-[#1A1F36]/35 dark:bg-black/65" />
          <Dialog.Content className="fixed left-1/2 top-1/2 z-[60] w-[min(94vw,640px)] max-h-[85vh] -translate-x-1/2 -translate-y-1/2 rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] shadow-[0_16px_48px_rgba(16,24,40,0.18)] flex flex-col focus:outline-none">
            <div className="shrink-0 px-6 py-4 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-3">
              <div>
                <Dialog.Title className="text-[15px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                  依赖清理预览与确认
                </Dialog.Title>
                <Dialog.Description className="mt-1 text-xs text-[#697386] dark:text-[#768191]">
                  仅删除可重建的依赖目录，源码与原仓库目录保留。
                </Dialog.Description>
              </div>
              <Dialog.Close asChild>
                <button
                  type="button"
                  aria-label="关闭"
                  disabled={cleanupExecuting}
                  className="rounded-md p-1 text-[#697386] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25] cursor-pointer"
                >
                  <X className="w-4 h-4" />
                </button>
              </Dialog.Close>
            </div>

            <div className="flex-1 min-h-0 overflow-y-auto px-6 py-4 space-y-4">
              {cleanupLoading ? (
                <div className="py-10 text-center text-xs text-[#697386] dark:text-[#768191]">正在计算清理范围...</div>
              ) : cleanupError ? (
                <div className="rounded-md border border-rose-200 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 p-3 text-xs text-rose-700 dark:text-rose-200">
                  {cleanupError}
                </div>
              ) : cleanupPreview ? (
                <>
                  <div className="rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25]/50 px-4 py-3 flex flex-wrap items-center justify-between gap-2 text-xs">
                    <span className="text-[#4F5B76] dark:text-[#A3ADB9] tabular-nums">
                      可清理 <span className="font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">{cleanupPreview.cleanable_count}</span> 项
                      {cleanupPreview.skipped_count > 0 ? ` · 跳过 ${cleanupPreview.skipped_count} 项` : ''}
                    </span>
                    <span className="font-mono font-semibold tabular-nums text-amber-700 dark:text-amber-300">
                      预计释放 {fmtBytes(cleanupPreview.total_reclaimable_bytes)}
                    </span>
                  </div>

                  {cleanupPreview.warnings && cleanupPreview.warnings.length > 0 && (
                    <div className="rounded-md border border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 px-3 py-2 text-xs text-amber-800 dark:text-amber-200 space-y-1">
                      {cleanupPreview.warnings.map((w, i) => (
                        <div key={i}>{w}</div>
                      ))}
                    </div>
                  )}

                  <div className="divide-y divide-[#E3E8EE] dark:divide-[#262B34] rounded-lg border border-[#E3E8EE] dark:border-[#262B34] overflow-hidden">
                    {cleanupPreview.items.map((item) => (
                      <div key={item.thread_id} className="px-3.5 py-2.5 text-xs space-y-1.5">
                        <div className="flex items-start justify-between gap-3">
                          <div className="min-w-0">
                            <div className="font-medium text-[#1A1F36] dark:text-[#F1F3F6] flex items-center gap-1.5">
                              <span className="truncate">{item.thread_title || item.thread_id}</span>
                              <Badge tone={item.can_clean ? 'emerald' : 'amber'}>
                                {item.can_clean ? '可清理' : '跳过'}
                              </Badge>
                            </div>
                            <div className="mt-0.5 font-mono text-[10px] text-[#697386] dark:text-[#768191] truncate">
                              {item.workspace_path}
                            </div>
                          </div>
                          <span className="font-mono tabular-nums shrink-0 text-[#1A1F36] dark:text-[#F1F3F6]">
                            {item.can_clean ? fmtBytes(item.reclaimable_bytes) : '-'}
                          </span>
                        </div>
                        {item.can_clean && item.targets.length > 0 && (
                          <div className="flex flex-wrap gap-1.5">
                            {item.targets.map((tg) => (
                              <span
                                key={`${item.thread_id}-${tg.name}-${tg.path || ''}`}
                                className="rounded bg-[#F3F5F8] dark:bg-[#1A1E25] px-1.5 py-0.5 font-mono text-[10px] text-[#4F5B76] dark:text-[#A3ADB9]"
                              >
                                {tg.name} · {fmtBytes(tg.bytes)}
                              </span>
                            ))}
                          </div>
                        )}
                        {!item.can_clean && item.skip_reason && (
                          <div className="text-[11px] text-amber-700 dark:text-amber-300">{item.skip_reason}</div>
                        )}
                      </div>
                    ))}
                  </div>

                  {cleanupPreview.cleanable_count > 0 && (
                    <label className="flex items-start gap-2.5 rounded-md border border-rose-200/80 dark:border-rose-500/25 bg-rose-50/50 dark:bg-rose-500/[0.08] px-3 py-2.5 text-xs text-[#1A1F36] dark:text-[#F1F3F6] cursor-pointer select-none">
                      <input
                        type="checkbox"
                        checked={cleanupConfirmed}
                        onChange={(e) => setCleanupConfirmed(e.target.checked)}
                        className="mt-0.5 rounded border-[#CBD5E1] accent-rose-600"
                      />
                      <span>我已确认以上清理范围，同意删除所选会话的依赖目录（源码与提交记录保留）。</span>
                    </label>
                  )}
                </>
              ) : null}
            </div>

            <div className="shrink-0 px-6 py-4 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end gap-2">
              <Dialog.Close asChild>
                <button
                  type="button"
                  disabled={cleanupExecuting}
                  className="h-8.5 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] cursor-pointer"
                >
                  取消
                </button>
              </Dialog.Close>
              <button
                type="button"
                disabled={
                  cleanupLoading ||
                  cleanupExecuting ||
                  !cleanupPreview ||
                  cleanupPreview.cleanable_count === 0 ||
                  !cleanupConfirmed
                }
                onClick={() => void handleExecuteCleanup()}
                className="h-8.5 px-3.5 rounded-md bg-rose-600 hover:bg-rose-500 text-white text-xs font-medium cursor-pointer disabled:opacity-45 disabled:cursor-not-allowed transition-colors"
              >
                {cleanupExecuting ? '清理中...' : '确认执行清理'}
              </button>
            </div>
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>

      {/* Managed Local Worktree Syncback Preview Drawer */}
      <Drawer
        open={syncbackOpen}
        onOpenChange={(open) => {
          if (syncbackExecuting) return
          setSyncbackOpen(open)
        }}
        title={syncbackThread ? `手动回源预览 · ${syncbackThread.thread_title || syncbackThread.thread_id}` : '手动回源预览'}
        subtitle="将托管本地工作树中的改动审阅后应用回原目录，冲突时将阻止写入。"
      >
        <div className="space-y-4">
          {syncbackLoading ? (
            <div className="py-10 text-center text-xs text-[#697386] dark:text-[#768191]">正在比对托管工作树与原目录...</div>
          ) : syncbackError && !syncbackPreview ? (
            <div className="space-y-3">
              <div className="rounded-md border border-rose-200 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 p-3 text-xs text-rose-700 dark:text-rose-200">
                {syncbackError}
              </div>
              {syncbackThread && (
                <button
                  type="button"
                  onClick={() => void openSyncbackPreview(syncbackThread)}
                  className="h-8 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] cursor-pointer"
                >
                  重新预览
                </button>
              )}
            </div>
          ) : syncbackPreview ? (
            <>
              {/* Source -> Target summary */}
              <div className="rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 p-3.5 space-y-2.5 text-xs">
                <div className="flex flex-col sm:flex-row sm:items-center gap-2 min-w-0">
                  <div className="min-w-0 flex-1">
                    <div className="text-[10px] text-[#697386] dark:text-[#768191]">来源（托管本地工作树）</div>
                    <div className="font-mono text-[11px] text-[#1A1F36] dark:text-[#F1F3F6] truncate" title={syncbackPreview.source_path}>
                      {syncbackPreview.source_path}
                    </div>
                    {syncbackPreview.source_branch && (
                      <div className="text-[10px] text-[#697386]">分支：{syncbackPreview.source_branch}</div>
                    )}
                  </div>
                  <ArrowRight className="w-4 h-4 text-[#697386] shrink-0 hidden sm:block" />
                  <div className="min-w-0 flex-1">
                    <div className="text-[10px] text-[#697386] dark:text-[#768191]">目标（原目录）</div>
                    <div className="font-mono text-[11px] text-[#1A1F36] dark:text-[#F1F3F6] truncate" title={syncbackPreview.target_path}>
                      {syncbackPreview.target_path}
                    </div>
                    {syncbackPreview.target_ref && (
                      <div className="text-[10px] text-[#697386]">基线：{syncbackPreview.target_ref}</div>
                    )}
                  </div>
                </div>

                <div className="flex flex-wrap items-center gap-1.5 pt-1 border-t border-[#E3E8EE] dark:border-[#262B34]">
                  <Badge tone="neutral">变更文件 {syncbackPreview.changed_files} 个</Badge>
                  {syncbackPreview.ahead_commits !== undefined && (
                    <Badge tone="indigo">待应用提交 {syncbackPreview.ahead_commits} 个</Badge>
                  )}
                  {syncbackPreview.source_dirty && <Badge tone="amber">工作树有未提交改动</Badge>}
                  {syncbackPreview.target_dirty && <Badge tone="amber">原目录有未提交改动</Badge>}
                  {syncbackPreview.has_conflicts ? (
                    <Badge tone="red">存在冲突</Badge>
                  ) : syncbackPreview.can_apply ? (
                    <Badge tone="emerald">可安全回源</Badge>
                  ) : (
                    <Badge tone="amber">暂不可回源</Badge>
                  )}
                </div>
              </div>

              {/* Execution Result */}
              {syncbackResult && syncbackResult.ok && (
                <div className="rounded-md border border-emerald-200 dark:border-emerald-500/30 bg-emerald-50/75 dark:bg-emerald-500/10 p-3 text-xs text-emerald-800 dark:text-emerald-200 space-y-1">
                  <div className="font-semibold flex items-center gap-1.5">
                    <CheckCircle2 className="w-3.5 h-3.5" />
                    {syncbackResult.message || '回源已完成'}
                  </div>
                  <div className="text-[11px] opacity-90">
                    {syncbackResult.applied_files !== undefined ? `已应用 ${syncbackResult.applied_files} 个文件` : ''}
                    {syncbackResult.commit_sha ? ` · 提交 ${syncbackResult.commit_sha.slice(0, 7)}` : ''}
                  </div>
                </div>
              )}

              {/* Block / Error Banner */}
              {(syncbackPreview.block_reason || (syncbackError && !syncbackResult?.ok)) && (
                <div className="rounded-md border border-rose-200 dark:border-rose-500/30 bg-rose-50/75 dark:bg-rose-500/10 p-3 text-xs text-rose-700 dark:text-rose-200 flex items-start gap-2">
                  <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5 text-rose-600 dark:text-rose-400" />
                  <div className="leading-relaxed">
                    {syncbackError || syncbackPreview.block_reason}
                  </div>
                </div>
              )}

              {/* Conflicts List */}
              {syncbackPreview.conflicts.length > 0 && (
                <div className="rounded-lg border border-rose-200 dark:border-rose-500/30 bg-rose-50/60 dark:bg-rose-500/[0.08] p-3.5 space-y-2">
                  <div className="text-xs font-semibold text-rose-700 dark:text-rose-300 flex items-center gap-1.5">
                    <AlertTriangle className="w-3.5 h-3.5" />
                    检测到 {syncbackPreview.conflicts.length} 处冲突，已阻止直接回源
                  </div>
                  <div className="space-y-1.5">
                    {syncbackPreview.conflicts.map((c: WorktreeSyncbackConflict, idx) => (
                      <div
                        key={`${c.path}-${idx}`}
                        className="rounded-md border border-rose-200/80 dark:border-rose-500/25 bg-white/90 dark:bg-[#14171C] px-2.5 py-2 text-xs space-y-0.5"
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <span className="font-mono text-[11px] font-medium text-[#1A1F36] dark:text-[#F1F3F6] break-all">
                            {c.path}
                          </span>
                          <Badge tone="red">{conflictTypeLabel(c.type)}</Badge>
                        </div>
                        {c.detail && <div className="text-[11px] text-[#4F5B76] dark:text-[#A3ADB9]">{c.detail}</div>}
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {/* Stat & Diff */}
              {syncbackPreview.stat && (
                <pre className="rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#0D0F12] px-3 py-2 text-[11px] font-mono whitespace-pre-wrap text-[#4F5B76] dark:text-[#A3ADB9]">
                  {syncbackPreview.stat}
                </pre>
              )}

              {syncbackPreview.patch ? (
                <DiffViewer patch={syncbackPreview.patch} truncated={syncbackPreview.truncated} />
              ) : (
                !syncbackPreview.has_conflicts && (
                  <div className="rounded-md border border-dashed border-[#E3E8EE] dark:border-[#262B34] p-4 text-center text-xs text-[#697386] dark:text-[#768191]">
                    当前没有可展示的差异补丁内容。
                  </div>
                )
              )}

              {/* Explicit Confirmation */}
              {!syncbackResult?.ok && (
                <div className="pt-3 border-t border-[#E3E8EE] dark:border-[#262B34] space-y-3">
                  {syncbackPreview.can_apply && !syncbackPreview.has_conflicts ? (
                    <label className="flex items-start gap-2.5 rounded-md border border-sky-200/80 dark:border-sky-500/25 bg-sky-50/50 dark:bg-sky-500/[0.08] px-3 py-2.5 text-xs text-[#1A1F36] dark:text-[#F1F3F6] cursor-pointer select-none">
                      <input
                        type="checkbox"
                        checked={syncbackConfirmed}
                        onChange={(e) => setSyncbackConfirmed(e.target.checked)}
                        className="mt-0.5 rounded border-[#CBD5E1] accent-[#5469D4]"
                      />
                      <span>我已审阅以上改动，确认将其手动回源应用到原目录。</span>
                    </label>
                  ) : (
                    <div className="text-[11px] text-[#697386] dark:text-[#768191]">
                      请先解决冲突或解除阻止条件后再重新预览回源。
                    </div>
                  )}

                  <div className="flex items-center justify-end gap-2">
                    <button
                      type="button"
                      disabled={syncbackExecuting}
                      onClick={() => setSyncbackOpen(false)}
                      className="h-8.5 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] cursor-pointer"
                    >
                      关闭
                    </button>
                    <button
                      type="button"
                      disabled={
                        syncbackExecuting ||
                        !syncbackPreview.can_apply ||
                        syncbackPreview.has_conflicts ||
                        !syncbackConfirmed
                      }
                      onClick={() => void handleExecuteSyncback()}
                      className="h-8.5 px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium cursor-pointer disabled:opacity-45 disabled:cursor-not-allowed transition-colors"
                    >
                      {syncbackExecuting ? '回源中...' : '确认回源'}
                    </button>
                  </div>
                </div>
              )}
            </>
          ) : null}
        </div>
      </Drawer>
    </div>
  )
}
