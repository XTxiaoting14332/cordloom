import { useCallback, useEffect, useRef, useState } from 'react'
import { AlertTriangle, AtSign, Bot, FolderGit2, Layers, LogOut, Moon, RefreshCw, Settings, Sun } from 'lucide-react'
import { api, ApiError, setOnUnauthorized } from './api'
import { isNewerVersion } from './utils'
import { Badge, ToastContainer } from './components/ui'
import { UpdateBanner } from './components/UpdateBanner'
import {
  alreadyReloadedFor,
  loadViewState,
  markReloaded,
  pageReloader,
  reloadGuardKey,
  saveViewState,
  updateInProgress,
  upgradeRestartLikely,
  versionKey,
} from './updateView'
import type { Agent, Approval, Channel, NodeInfo, OverviewResponse, RuntimeInfo, Thread, ToastItem, ToastType, UpdateStatus } from './types'
import { AgentsView } from './views/AgentsView'
import { ChannelsView } from './views/ChannelsView'
import { DiscordRolesView } from './views/DiscordRolesView'
import { LoginView } from './views/LoginView'
import { SettingsView } from './views/SettingsView'
import { WorkbenchView, type ThreadFilter, type WorkbenchSubTab } from './views/WorkbenchView'

type MainTab = 'workbench' | 'channels' | 'agents' | 'roles' | 'settings'

const MAIN_TABS: readonly string[] = ['workbench', 'channels', 'agents', 'roles', 'settings']
const SUB_TABS: readonly string[] = ['messages', 'runs', 'diff', 'approvals']
const THREAD_FILTERS: readonly string[] = ['all', 'running', 'pending']

// currentAssetName returns the hashed bundle name the page actually
// loaded — the frontend build identifier used for change detection.
function currentAssetName(): string {
  const el = document.querySelector('script[type="module"][src*="/assets/"]')
  const src = el?.getAttribute('src') || ''
  const m = src.match(/assets\/[^/?#]+\.js/)
  return m ? m[0] : ''
}

// fetchIndexAssetName reads the served index.html and extracts the asset
// bundle it references — the NEW frontend build marker after a restart.
// A changed bundle means the page must reload even when the backend
// version string stayed identical.
async function fetchIndexAssetName(): Promise<string> {
  try {
    const res = await fetch('/', { cache: 'no-store' })
    if (!res.ok) return ''
    const html = await res.text()
    const m = html.match(/assets\/[^"'?]+\.js/)
    return m ? m[0] : ''
  } catch {
    return ''
  }
}

export default function App() {
  const [dark, setDark] = useState<boolean>(() => document.documentElement.classList.contains('dark'))
  const [authState, setAuthState] = useState<'loading' | 'login' | 'authed'>('loading')
  const [tokenEnabled, setTokenEnabled] = useState(false)

  // View state restores from sessionStorage (P2-2): tab, thread,
  // workbench sub-tab and thread filter survive an upgrade restart.
  // Deep-link hashes still win — syncHashRoute runs after first load.
  const [tab, setTab] = useState<MainTab>(() => {
    const v = loadViewState()
    return v && MAIN_TABS.includes(v.tab) ? (v.tab as MainTab) : 'workbench'
  })
  const [selectedThreadId, setSelectedThreadId] = useState(() => loadViewState()?.threadId || '')
  const [workbenchSubTab, setWorkbenchSubTab] = useState<WorkbenchSubTab>(() => {
    const v = loadViewState()?.subTab
    return v && SUB_TABS.includes(v) ? (v as WorkbenchSubTab) : 'messages'
  })
  const [threadFilter, setThreadFilter] = useState<ThreadFilter>(() => {
    const v = loadViewState()?.filter
    return v && THREAD_FILTERS.includes(v) ? (v as ThreadFilter) : 'all'
  })
  const [focusRunId, setFocusRunId] = useState('')

  const [overview, setOverview] = useState<OverviewResponse | null>(null)
  const [runtimes, setRuntimes] = useState<RuntimeInfo[]>([])
  const [agents, setAgents] = useState<Agent[]>([])
  const [channels, setChannels] = useState<Channel[]>([])
  const [threadsPage, setThreadsPage] = useState<{ items: Thread[]; nextCursor: string; hasMore: boolean; loadingMore: boolean }>({
    items: [],
    nextCursor: '',
    hasMore: false,
    loadingMore: false,
  })
  const threads = threadsPage.items
  const [pendingApprovals, setPendingApprovals] = useState<Approval[]>([])
  const [updateStatus, setUpdateStatus] = useState<UpdateStatus | null>(null)
  const [nodes, setNodes] = useState<NodeInfo[]>([])
  const [connState, setConnState] = useState<'ok' | 'down'>('ok')
  const [refreshing, setRefreshing] = useState(false)

  const [toasts, setToasts] = useState<ToastItem[]>([])
  const toastSeq = useRef(1)
  const refreshSeq = useRef(0)
  // Pagination has its own sequence: a first-page refresh must never discard
  // an in-flight "load more" result, and vice versa.
  const moreSeqRef = useRef(0)
  const aliveRef = useRef(true)
  const deletedThreadIdsRef = useRef<Set<string>>(new Set())
  // Reconnect bookkeeping: connRef mirrors connState for use inside
  // async callbacks; lastVersionKeyRef holds the last successfully
  // observed backend build so a post-restart version/asset change can
  // trigger exactly one reload.
  const connRef = useRef<'ok' | 'down'>('ok')
  const lastVersionKeyRef = useRef('')
  useEffect(() => {
    return () => {
      aliveRef.current = false
    }
  }, [])

  const toast = useCallback((message: string, type: ToastType = 'ok') => {
    const id = toastSeq.current++
    setToasts((prev) => [...prev, { id, message, type }])
    setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id))
    }, 3200)
  }, [])

  function toggleTheme() {
    setDark((prev) => {
      const next = !prev
      document.documentElement.classList.toggle('dark', next)
      try {
        localStorage.setItem('ac-theme', next ? 'dark' : 'light')
      } catch {
        // ignore storage errors
      }
      return next
    })
  }

  const refreshAll = useCallback(
    async (manual = false) => {
      const seq = ++refreshSeq.current
      if (manual) setRefreshing(true)
      try {
        const requests = [
          api.overview(),
          api.agents(),
          api.channels(),
          api.threads({ limit: 100 }),
          api.approvals({ status: 'pending', limit: 500 }),
          // Auxiliary endpoints degrade independently: a missing update
          // manager or node service must not blind the whole poll.
          api.updateStatus().catch(() => null),
          api.nodes().catch(() => [] as NodeInfo[]),
        ] as const
        const [ov, ags, chs, thsPage, papsPage, upd, nds] = await Promise.all(requests)
        if (seq !== refreshSeq.current || !aliveRef.current) return
        setNodes(nds)
        setUpdateStatus(upd)
        // P2-2/P2-3 recovery: EVERY successful poll compares the backend
        // build identity — a fast restart can complete entirely between
        // two polls without the connection ever looking "down". A changed
        // version or frontend asset bundle means the upgrade landed —
        // reload once so the page picks up new embedded assets; the
        // sessionStorage guard prevents loops.
        const wasDown = connRef.current === 'down'
        const prevKey = lastVersionKeyRef.current
        const newKey = versionKey(upd)
        if (newKey) lastVersionKeyRef.current = newKey
        connRef.current = 'ok'
        setConnState('ok')
        const versionChanged = prevKey !== '' && newKey !== '' && prevKey !== newKey
        if (versionChanged || wasDown) {
          const nextAsset = await fetchIndexAssetName()
          const assetChanged = nextAsset !== '' && nextAsset !== currentAssetName()
          if (versionChanged || assetChanged) {
            const guardKey = reloadGuardKey(newKey || prevKey, nextAsset || currentAssetName())
            if (!alreadyReloadedFor(guardKey)) {
              markReloaded(guardKey)
              pageReloader.reload()
              return
            }
          }
        }
        if (manual || runtimes.length === 0) {
          const rts = await api.runtimes()
          if (seq !== refreshSeq.current || !aliveRef.current) return
          setRuntimes(rts)
        }
        setOverview(ov)
        setAgents(ags)
        setChannels(chs)
        setPendingApprovals(papsPage.items)
        // Refresh replaces only the newest page; previously loaded older pages
        // are retained (deduped by id) so history does not collapse on poll.
        setThreadsPage((prev) => {
          const deleted = deletedThreadIdsRef.current
          const fresh = thsPage.items.filter((t) => !deleted.has(t.id))
          const freshIds = new Set(fresh.map((t) => t.id))
          const merged = [...fresh, ...prev.items.filter((t) => !freshIds.has(t.id) && !deleted.has(t.id))]
          const retainedOlder = merged.length > fresh.length
          return {
            items: merged,
            nextCursor: retainedOlder ? prev.nextCursor : thsPage.nextCursor,
            hasMore: retainedOlder ? prev.hasMore : thsPage.hasMore,
            // Do not clear loadingMore here: an in-flight load-more owns that
            // flag and clears it when its own request settles.
            loadingMore: prev.loadingMore,
          }
        })
      } catch (err) {
        // A rejected fetch without an HTTP status means the backend is
        // unreachable (upgrade restart, network loss) — flag the
        // reconnect state. ApiError means the server answered, so the
        // connection itself is fine even if the call failed. Only the
        // newest poll may move connState: a stale failure must not
        // overwrite a newer success.
        if (!(err instanceof ApiError) && seq === refreshSeq.current) {
          connRef.current = 'down'
          setConnState('down')
        }
        if (manual && seq === refreshSeq.current) {
          toast(err instanceof Error ? err.message : '刷新失败', 'err')
        }
      } finally {
        // Only the newest refresh may clear the spinner: a manual refresh
        // superseded by a background poll must not leave refreshing stuck,
        // and the poll's own completion is what releases it.
        if (seq === refreshSeq.current) setRefreshing(false)
      }
    },
    [toast, runtimes.length],
  )

  const loadMoreThreads = useCallback(async () => {
    const { nextCursor, hasMore, loadingMore } = threadsPage
    if (!hasMore || !nextCursor || loadingMore) return
    const seq = ++moreSeqRef.current
    setThreadsPage((prev) => ({ ...prev, loadingMore: true }))
    try {
      const page = await api.threads({ limit: 100, cursor: nextCursor })
      if (seq !== moreSeqRef.current || !aliveRef.current) return
      setThreadsPage((prev) => {
        const deleted = deletedThreadIdsRef.current
        const seen = new Set(prev.items.map((t) => t.id))
        return {
          // Append the older page deduped by id; entries already refreshed
          // into the first page keep their fresher copy, deleted threads stay
          // excluded, and the page's own cursor always extends the range.
          items: [...prev.items, ...page.items.filter((t) => !seen.has(t.id) && !deleted.has(t.id))],
          nextCursor: page.hasMore ? page.nextCursor : '',
          hasMore: page.hasMore,
          loadingMore: false,
        }
      })
    } catch {
      // keep current page; user can retry
    } finally {
      if (seq === moreSeqRef.current) {
        setThreadsPage((prev) => (prev.loadingMore ? { ...prev, loadingMore: false } : prev))
      }
    }
  }, [threadsPage])

  const clearFocusRunId = useCallback(() => setFocusRunId(''), [])

  const removeThread = useCallback((id: string) => {
    deletedThreadIdsRef.current.add(id)
    setThreadsPage((prev) => ({
      ...prev,
      items: prev.items.filter((t) => t.id !== id),
    }))
  }, [])

  // Invalidate every in-flight refresh/pagination request and drop the loaded
  // thread pages: on the next login the first page must come entirely from the
  // server — a stale load-more result or a retained deep cursor must not
  // leak across sessions. Also resets loadingMore so the button cannot stay
  // disabled after its request was invalidated.
  const resetSessionLists = useCallback(() => {
    refreshSeq.current++
    moreSeqRef.current++
    deletedThreadIdsRef.current.clear()
    setThreadsPage({ items: [], nextCursor: '', hasMore: false, loadingMore: false })
  }, [])

  const syncHashRoute = useCallback(() => {
    if (location.hash.startsWith('#diff/')) {
      const tid = decodeURIComponent(location.hash.slice('#diff/'.length))
      if (tid) {
        setFocusRunId('')
        setTab('workbench')
        setSelectedThreadId(tid)
        setWorkbenchSubTab('diff')
      }
      return
    }
    if (location.hash.startsWith('#runs/')) {
      const parts = location.hash.slice('#runs/'.length).split('/')
      const tid = decodeURIComponent(parts[0] || '')
      const runID = decodeURIComponent(parts[1] || '')
      if (tid && runID) {
        setTab('workbench')
        setSelectedThreadId(tid)
        setWorkbenchSubTab('runs')
        setFocusRunId(runID)
      }
    }
  }, [])

  useEffect(() => {
    setOnUnauthorized(() => {
      resetSessionLists()
      setAuthState('login')
    })
    let cancelled = false
    const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms))
    void (async () => {
      // P2-3: the first load must survive a backend restart — a page
      // opened mid-upgrade retries network-level failures instead of
      // dropping onto the login screen. HTTP errors mean the server
      // answered, so those still resolve to login immediately. The
      // cancelled flag keeps a superseded effect from writing state.
      for (;;) {
        try {
          const h = await api.health()
          if (cancelled) return
          setTokenEnabled(h.token_enabled)
          if (!h.authenticated) {
            if (!cancelled) setAuthState('login')
            return
          }
          const [ov, rts, ags, chs, thsPage, papsPage, upd, nds] = await Promise.all([
            api.overview(),
            api.runtimes(),
            api.agents(),
            api.channels(),
            api.threads({ limit: 100 }),
            api.approvals({ status: 'pending', limit: 500 }),
            api.updateStatus().catch(() => null),
            api.nodes().catch(() => [] as NodeInfo[]),
          ])
          if (cancelled) return
          setOverview(ov)
          setRuntimes(rts)
          setAgents(ags)
          setChannels(chs)
          setPendingApprovals(papsPage.items)
          setUpdateStatus(upd)
          setNodes(nds)
          lastVersionKeyRef.current = versionKey(upd)
          setThreadsPage({ items: thsPage.items, nextCursor: thsPage.nextCursor, hasMore: thsPage.hasMore, loadingMore: false })
          syncHashRoute()
          setAuthState('authed')
          return
        } catch (err) {
          if (cancelled) return
          if (err instanceof ApiError) {
            setAuthState('login')
            return
          }
          await sleep(3000)
        }
      }
    })()
    return () => {
      cancelled = true
    }
  }, [syncHashRoute, resetSessionLists])

  useEffect(() => {
    window.addEventListener('hashchange', syncHashRoute)
    return () => window.removeEventListener('hashchange', syncHashRoute)
  }, [syncHashRoute])

  useEffect(() => {
    if (authState !== 'authed') return
    const timer = setInterval(() => {
      if (document.hidden) return
      void refreshAll(false)
    }, 10000)
    const onVisible = () => {
      if (!document.hidden) void refreshAll(false)
    }
    document.addEventListener('visibilitychange', onVisible)
    return () => {
      clearInterval(timer)
      document.removeEventListener('visibilitychange', onVisible)
    }
  }, [authState, refreshAll])

  // P2-2: while the backend is down, probe health every 2s and run a
  // full refresh the moment it answers — recovery does not wait for the
  // next 10s tick.
  useEffect(() => {
    if (authState !== 'authed' || connState !== 'down') return
    const timer = setInterval(() => {
      void (async () => {
        try {
          await api.health()
          await refreshAll(false)
        } catch {
          // still unreachable — the banner stays up
        }
      })()
    }, 2000)
    return () => clearInterval(timer)
  }, [authState, connState, refreshAll])

  // P2-2: persist the view (tab/thread/sub-tab/filter) to
  // sessionStorage so an upgrade restart restores the same screen.
  // Composer drafts live in WorkbenchView keyed by thread id.
  useEffect(() => {
    saveViewState({
      tab,
      threadId: selectedThreadId,
      subTab: workbenchSubTab,
      filter: threadFilter,
    })
  }, [tab, selectedThreadId, workbenchSubTab, threadFilter])

  async function handleLoggedIn() {
    await refreshAll(true)
    syncHashRoute()
    setAuthState('authed')
  }

  async function handleLogout() {
    resetSessionLists()
    await api.logout()
    setAuthState('login')
  }

  if (authState === 'loading') {
    return (
      <div className="h-screen flex items-center justify-center bg-[#F6F9FC] dark:bg-[#0B1120] text-xs text-[#697386] dark:text-slate-400">
        正在连接控制台...
      </div>
    )
  }

  if (authState === 'login') {
    return (
      <>
        <LoginView dark={dark} onToggleTheme={toggleTheme} onLoggedIn={handleLoggedIn} />
        <ToastContainer toasts={toasts} />
      </>
    )
  }

  const pendingCount = pendingApprovals.length
  const activeSlots = overview?.queue?.active_slots ?? 0
  const maxSlots = overview?.queue?.max_concurrent ?? 1
  const slotPct = Math.min(100, Math.round((activeSlots / Math.max(1, maxSlots)) * 100))
  const authErrorCount = Object.keys(overview?.auth_health || {}).length

  const navItems = [
    { id: 'workbench', label: '工作台', icon: Layers, badge: pendingCount > 0 ? pendingCount : 0 },
    { id: 'channels', label: '频道绑定', icon: FolderGit2, badge: 0 },
    { id: 'agents', label: 'Agent 名册', icon: Bot, badge: 0 },
    { id: 'roles', label: '身份组', icon: AtSign, badge: 0 },
    { id: 'settings', label: '系统设置', icon: Settings, badge: authErrorCount },
  ] as const

  const fmtVer = (v: string) => (v.startsWith('v') ? v : `v${v}`)
  const versionLabel = updateStatus
    ? updateStatus.is_dev
      ? 'dev'
      : fmtVer(updateStatus.current_version)
    : ''
  const updateAvailable =
    !!updateStatus?.pending ||
    (!!updateStatus?.latest &&
      !updateStatus.latest.unsigned &&
      isNewerVersion(updateStatus.latest.version, updateStatus.current_version))
  const versionTone = !updateStatus
    ? 'bg-slate-300 dark:bg-slate-600'
    : updateAvailable
      ? 'bg-amber-400'
      : updateStatus.is_dev
        ? 'bg-slate-300 dark:bg-slate-600'
        : 'bg-emerald-400'

  return (
    <div className="h-screen flex flex-col lg:flex-row bg-[#F6F9FC] dark:bg-[#0B1120] text-[#0A2540] dark:text-slate-100">
      {/* Desktop Left Sidebar (Stripe SaaS Navigation) */}
      <aside className="hidden lg:flex w-[240px] shrink-0 flex-col border-r border-[#E3E8EE] dark:border-slate-800/90 bg-white dark:bg-[#0F172A]">
        {/* Brand */}
        <div className="px-5 pt-5 pb-4 flex items-center gap-3">
          <img
            src="/favicon.svg"
            alt="cordloom"
            className="h-8 w-8 rounded-xl shrink-0 shadow-[0_4px_12px_rgba(99,91,255,0.22)]"
          />
          <div className="min-w-0">
            <div className="text-sm font-semibold tracking-tight text-[#0A2540] dark:text-white truncate">
              cordloom
            </div>
            <div className="text-[11px] text-[#697386] dark:text-slate-400">Agents Console</div>
            {versionLabel && (
              <button
                type="button"
                onClick={() => setTab('settings')}
                title={updateStatus?.pending ? `新版本 ${updateStatus.pending.version} 已就绪，等待空闲安装` : '查看版本与更新'}
                className="mt-1 inline-flex items-center gap-1.5 text-[10px] font-mono text-[#697386] dark:text-slate-500 hover:text-[#635BFF] dark:hover:text-[#A5A0FF] cursor-pointer transition-colors"
              >
                <span className={`h-1.5 w-1.5 rounded-full ${versionTone} ${updateInProgress(updateStatus, nodes) ? 'animate-pulse' : ''}`} />
                {versionLabel}
                {updateInProgress(updateStatus, nodes) && <span className="text-[#635BFF] dark:text-[#A5A0FF]">更新中</span>}
                {updateStatus?.pending && <span className="text-amber-500">→ {fmtVer(updateStatus.pending.version)}</span>}
              </button>
            )}
          </div>
        </div>

        {/* Navigation Links */}
        <div className="px-3 py-2 flex-1 overflow-y-auto">
          <div className="px-3 mb-2 text-[10px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500">
            控制台
          </div>
          <nav className="space-y-1">
            {navItems.map((item) => {
              const Icon = item.icon
              const active = tab === item.id
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => setTab(item.id)}
                  className={`w-full h-10 px-3 rounded-xl text-[13px] font-medium flex items-center justify-between gap-2.5 transition-all cursor-pointer ${
                    active
                      ? 'bg-[#635BFF]/[0.1] dark:bg-[#635BFF]/20 text-[#5851DF] dark:text-[#A5A0FF] shadow-[inset_0_0_0_1px_rgba(99,91,255,0.16)]'
                      : 'text-[#425466] dark:text-slate-300 hover:bg-[#F6F9FC] dark:hover:bg-slate-800/70 hover:text-[#0A2540] dark:hover:text-white'
                  }`}
                >
                  <span className="flex items-center gap-2.5 min-w-0">
                    <Icon
                      className={`w-4 h-4 shrink-0 ${
                        active ? 'text-[#635BFF] dark:text-[#8B85FF]' : 'text-[#697386] dark:text-slate-400'
                      }`}
                    />
                    <span className="truncate">{item.label}</span>
                  </span>
                  {item.badge > 0 && (
                    <span
                      className={`px-1.5 py-0.5 rounded-full text-[10px] font-semibold leading-none tabular-nums ${
                        item.id === 'settings'
                          ? 'bg-rose-500 text-white'
                          : 'bg-amber-500 text-white'
                      }`}
                    >
                      {item.badge}
                    </span>
                  )}
                </button>
              )
            })}
          </nav>

          {/* Alerts shortcuts */}
          {(pendingCount > 0 || authErrorCount > 0) && (
            <div className="mt-6 space-y-2 px-1">
              <div className="px-2 text-[10px] font-semibold uppercase tracking-wider text-[#8792A2] dark:text-slate-500">
                需要处理
              </div>
              {pendingCount > 0 && (
                <button
                  type="button"
                  onClick={() => {
                    setTab('workbench')
                    setThreadFilter('pending')
                  }}
                  className="w-full rounded-xl border border-amber-200 dark:border-amber-500/25 bg-amber-50/80 dark:bg-amber-500/10 px-3 py-2 text-left flex items-center justify-between gap-2 hover:bg-amber-50 dark:hover:bg-amber-500/15 cursor-pointer transition-colors"
                >
                  <span className="text-xs font-medium text-amber-800 dark:text-amber-300">待人工审批</span>
                  <span className="font-mono text-xs font-semibold text-amber-700 dark:text-amber-200 tabular-nums">
                    {pendingCount}
                  </span>
                </button>
              )}
              {authErrorCount > 0 && (
                <button
                  type="button"
                  onClick={() => setTab('settings')}
                  className="w-full rounded-xl border border-rose-200 dark:border-rose-500/25 bg-rose-50/80 dark:bg-rose-500/10 px-3 py-2 text-left flex items-center justify-between gap-2 hover:bg-rose-50 dark:hover:bg-rose-500/15 cursor-pointer transition-colors"
                >
                  <span className="inline-flex items-center gap-1.5 text-xs font-medium text-rose-700 dark:text-rose-300">
                    <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
                    鉴权异常
                  </span>
                  <span className="font-mono text-xs font-semibold text-rose-700 dark:text-rose-200 tabular-nums">
                    {authErrorCount}
                  </span>
                </button>
              )}
            </div>
          )}
        </div>

        {/* Sidebar Footer: Slot Meter + Utility Controls */}
        <div className="p-3 border-t border-[#E3E8EE] dark:border-slate-800/90 space-y-2.5">
          <div className="rounded-xl border border-[#E3E8EE] dark:border-slate-800 bg-[#F6F9FC] dark:bg-[#0B1120] px-3 py-2.5">
            <div className="flex items-center justify-between text-xs">
              <span className="inline-flex items-center gap-1.5 font-medium text-[#425466] dark:text-slate-300">
                <span
                  className={`h-2 w-2 rounded-full ${
                    activeSlots > 0 ? 'bg-[#635BFF] animate-pulse' : 'bg-emerald-500'
                  }`}
                />
                运行槽位
              </span>
              <span className="font-mono text-xs font-semibold text-[#0A2540] dark:text-slate-100 tabular-nums">
                {activeSlots}/{maxSlots}
              </span>
            </div>
            <div className="mt-2 h-1.5 w-full rounded-full bg-[#E3E8EE] dark:bg-slate-800 overflow-hidden">
              <div
                className="h-full rounded-full bg-gradient-to-r from-[#635BFF] to-[#7A73FF] transition-all duration-300"
                style={{ width: `${slotPct}%` }}
              />
            </div>
          </div>

          <div className="flex items-center gap-1.5">
            <button
              type="button"
              onClick={() => void refreshAll(true)}
              title="刷新数据"
              className="flex-1 h-8 px-2.5 rounded-lg border border-[#D8DEE6] dark:border-slate-700/80 bg-white dark:bg-slate-800/70 text-xs font-medium text-[#425466] dark:text-slate-300 hover:bg-[#F6F9FC] dark:hover:bg-slate-800 hover:text-[#0A2540] dark:hover:text-white inline-flex items-center justify-center gap-1.5 shadow-[0_1px_1px_rgba(10,37,64,0.03)] cursor-pointer transition-colors"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? 'animate-spin text-[#635BFF]' : ''}`} />
              刷新
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              title={dark ? '切换到浅色模式' : '切换到暗色模式'}
              className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700/80 bg-white dark:bg-slate-800/70 flex items-center justify-center text-[#697386] dark:text-slate-400 hover:text-[#0A2540] dark:hover:text-white hover:bg-[#F6F9FC] dark:hover:bg-slate-800 shadow-[0_1px_1px_rgba(10,37,64,0.03)] cursor-pointer transition-colors"
            >
              {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
            </button>
            {tokenEnabled && (
              <button
                type="button"
                onClick={handleLogout}
                title="退出登录"
                className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700/80 bg-white dark:bg-slate-800/70 flex items-center justify-center text-[#697386] dark:text-slate-400 hover:text-rose-600 dark:hover:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 shadow-[0_1px_1px_rgba(10,37,64,0.03)] cursor-pointer transition-colors"
              >
                <LogOut className="w-3.5 h-3.5" />
              </button>
            )}
          </div>
        </div>
      </aside>

      {/* Mobile / Tablet Compact Header */}
      <header className="lg:hidden shrink-0 bg-white dark:bg-[#0F172A] border-b border-[#E3E8EE] dark:border-slate-800">
        <div className="h-13 px-4 flex items-center justify-between gap-3">
          <div className="flex items-center gap-2.5 min-w-0">
            <img
              src="/favicon.svg"
              alt="cordloom"
              className="h-7 w-7 rounded-lg shrink-0 shadow-xs"
            />
            <span className="text-sm font-semibold tracking-tight text-[#0A2540] dark:text-white truncate">
              cordloom
            </span>
            {versionLabel && (
              <span className="text-[10px] font-mono text-[#8792A2] dark:text-slate-500 shrink-0">{versionLabel}</span>
            )}
            <Badge tone={activeSlots > 0 ? 'indigo' : 'neutral'} dot pulse={activeSlots > 0}>
              <span className="inline-flex items-baseline gap-1">
                <span>槽位</span>
                <span className="font-mono tabular-nums">{activeSlots}/{maxSlots}</span>
              </span>
            </Badge>
          </div>

          <div className="flex items-center gap-1.5 shrink-0">
            <button
              type="button"
              onClick={() => void refreshAll(true)}
              title="刷新数据"
              className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800 flex items-center justify-center text-[#425466] dark:text-slate-300 cursor-pointer"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? 'animate-spin text-[#635BFF]' : ''}`} />
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              title="切换明暗主题"
              className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800 flex items-center justify-center text-[#425466] dark:text-slate-300 cursor-pointer"
            >
              {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
            </button>
            {tokenEnabled && (
              <button
                type="button"
                onClick={handleLogout}
                title="退出登录"
                className="h-8 w-8 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800 flex items-center justify-center text-[#425466] dark:text-slate-300 hover:text-rose-500 cursor-pointer"
              >
                <LogOut className="w-3.5 h-3.5" />
              </button>
            )}
          </div>
        </div>

        <nav className="px-3 pb-2.5 flex items-center gap-1.5 overflow-x-auto">
          {navItems.map((item) => {
            const Icon = item.icon
            const active = tab === item.id
            return (
              <button
                key={item.id}
                type="button"
                onClick={() => setTab(item.id)}
                className={`h-8 px-3 rounded-lg text-xs font-medium inline-flex items-center gap-1.5 transition-colors cursor-pointer shrink-0 ${
                  active
                    ? 'bg-[#635BFF]/10 dark:bg-[#635BFF]/20 text-[#5851DF] dark:text-[#A5A0FF]'
                    : 'text-[#425466] dark:text-slate-400 hover:bg-[#F6F9FC] dark:hover:bg-slate-800'
                }`}
              >
                <Icon className="w-3.5 h-3.5" />
                <span>{item.label}</span>
                {item.badge > 0 && (
                  <span
                    className={`px-1.5 py-0.5 rounded-full text-[10px] font-semibold leading-none tabular-nums ${
                      item.id === 'settings' ? 'bg-rose-500 text-white' : 'bg-amber-500 text-white'
                    }`}
                  >
                    {item.badge}
                  </span>
                )}
              </button>
            )
          })}
        </nav>
      </header>

      {/* Main Content */}
      <main className="flex-1 min-w-0 min-h-0 flex flex-col">
        <UpdateBanner
          status={updateStatus}
          nodes={nodes}
          conn={connState}
          upgradeLikely={upgradeRestartLikely(updateStatus)}
        />
        {tab === 'workbench' && (
          <WorkbenchView
            threads={threads}
            channels={channels}
            agents={agents}
            overview={overview}
            pendingApprovals={pendingApprovals}
            selectedThreadId={selectedThreadId}
            activeSubTab={workbenchSubTab}
            threadFilter={threadFilter}
            onChangeFilter={setThreadFilter}
            onSelectThread={(id, subTab) => {
              setFocusRunId('')
              setSelectedThreadId(id)
              if (subTab) setWorkbenchSubTab(subTab)
            }}
            onChangeSubTab={setWorkbenchSubTab}
            onRefresh={() => refreshAll(false)}
            threadsHasMore={threadsPage.hasMore}
            threadsLoadingMore={threadsPage.loadingMore}
            onLoadMoreThreads={loadMoreThreads}
            onThreadRemoved={removeThread}
            focusRunId={focusRunId}
            onFocusRunHandled={clearFocusRunId}
            toast={toast}
          />
        )}
        {tab === 'channels' && (
          <ChannelsView channels={channels} agents={agents} onRefresh={() => refreshAll(false)} toast={toast} />
        )}
        {tab === 'agents' && (
          <AgentsView
            agents={agents}
            channels={channels}
            runtimes={runtimes}
            onRefresh={() => refreshAll(false)}
            toast={toast}
          />
        )}
        {tab === 'roles' && <DiscordRolesView agents={agents} toast={toast} />}
        {tab === 'settings' && (
          <SettingsView
            runtimes={runtimes}
            overview={overview}
            updateStatus={updateStatus}
            nodes={nodes}
            onRefresh={() => refreshAll(false)}
            toast={toast}
          />
        )}
      </main>

      <ToastContainer toasts={toasts} />
    </div>
  )
}
