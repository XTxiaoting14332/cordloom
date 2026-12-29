import { useCallback, useEffect, useRef, useState } from 'react'
import { AlertTriangle, AtSign, Bot, FolderGit2, HardDrive, Layers, LogOut, Moon, RefreshCw, Settings, Sun } from 'lucide-react'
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
import { StorageView } from './views/StorageView'
import { WorkbenchView, type ThreadFilter, type WorkbenchSubTab } from './views/WorkbenchView'

type MainTab = 'workbench' | 'channels' | 'storage' | 'agents' | 'roles' | 'settings'

const MAIN_TABS: readonly string[] = ['workbench', 'channels', 'storage', 'agents', 'roles', 'settings']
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
  const mobileHeaderRef = useRef<HTMLElement | null>(null)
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

  // Keep --app-mobile-header-height synced with the actual rendered height of
  // the sticky mobile/tablet header (accounts for safe-area insets, dynamic
  // badges, font scaling, and orientation changes). Desktop hides <header> via
  // lg:hidden, where height is 0 and CSS already pins --app-sticky-top to 0px.
  useEffect(() => {
    const root = document.documentElement
    const clearVar = () => {
      root.style.removeProperty('--app-mobile-header-height')
    }
    if (authState !== 'authed') {
      clearVar()
      return
    }
    const el = mobileHeaderRef.current
    if (!el) {
      clearVar()
      return
    }
    let lastPx = ''
    const syncHeight = () => {
      const h = el.getBoundingClientRect().height
      if (h > 0) {
        const next = `${Math.ceil(h)}px`
        if (next !== lastPx) {
          lastPx = next
          root.style.setProperty('--app-mobile-header-height', next)
        }
      } else if (lastPx !== '' || root.style.getPropertyValue('--app-mobile-header-height')) {
        lastPx = ''
        clearVar()
      }
    }
    syncHeight()
    const observer = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(syncHeight) : null
    observer?.observe(el)
    window.addEventListener('resize', syncHeight)
    window.addEventListener('orientationchange', syncHeight)
    return () => {
      observer?.disconnect()
      window.removeEventListener('resize', syncHeight)
      window.removeEventListener('orientationchange', syncHeight)
      clearVar()
    }
  }, [authState])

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
      <div className="app-viewport-min min-h-dvh flex items-center justify-center bg-[#F7F8FA] dark:bg-[#0D0F12] text-xs text-[#697386] dark:text-[#768191] pt-[env(safe-area-inset-top)] pb-[env(safe-area-inset-bottom)] pl-[env(safe-area-inset-left)] pr-[env(safe-area-inset-right)]">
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
    { id: 'storage', label: '存储管理', icon: HardDrive, badge: 0 },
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

  return (
    <div
      data-testid="app-shell"
      className="app-shell-viewport min-h-dvh md:h-dvh flex flex-col lg:flex-row bg-[#F7F8FA] dark:bg-[#0D0F12] text-[#1A1F36] dark:text-[#F1F3F6]"
    >
      {/* Desktop Left Sidebar */}
      <aside className="hidden lg:flex w-[228px] shrink-0 flex-col border-r border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#111419]">
        {/* Brand */}
        <div className="px-4 h-14 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-2">
          <div className="flex items-center gap-2 min-w-0">
            <img
              src="/favicon.svg"
              alt="cordloom"
              className="h-6 w-6 rounded-md shrink-0"
            />
            <span className="text-[14px] font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] leading-none truncate">
              cordloom
            </span>
          </div>
          {versionLabel && (
            <button
              type="button"
              onClick={() => setTab('settings')}
              title={updateStatus?.pending ? `新版本 ${updateStatus.pending.version} 已就绪，等待空闲安装` : '查看版本与更新'}
              className={`shrink-0 inline-flex items-center gap-1 h-5 px-1.5 rounded-[5px] border text-[10px] font-mono tabular-nums leading-none cursor-pointer transition-colors ${
                updateAvailable
                  ? 'border-amber-200 bg-amber-50 text-amber-800 dark:border-amber-500/25 dark:bg-amber-500/12 dark:text-amber-300'
                  : 'border-[#E3E8EE] bg-[#F3F5F8] text-[#697386] hover:text-[#1A1F36] dark:border-[#2C333F] dark:bg-[#1A1E25] dark:text-[#A3ADB9] dark:hover:text-[#F1F3F6]'
              }`}
            >
              <span>{versionLabel}</span>
              {updateInProgress(updateStatus, nodes) && (
                <span className="font-sans text-[#5469D4] dark:text-[#7A8CF0]">更新中</span>
              )}
              {!updateInProgress(updateStatus, nodes) && updateStatus?.pending && (
                <span className="text-amber-700 dark:text-amber-300">{fmtVer(updateStatus.pending.version)}</span>
              )}
            </button>
          )}
        </div>

        {/* Navigation Links */}
        <div className="px-2.5 py-3 flex-1 overflow-y-auto">
          <nav className="space-y-0.5">
            {navItems.map((item) => {
              const Icon = item.icon
              const active = tab === item.id
              return (
                <button
                  key={item.id}
                  type="button"
                  onClick={() => setTab(item.id)}
                  className={`w-full h-8.5 px-2.5 rounded-md text-[13px] font-medium flex items-center justify-between gap-2 transition-colors cursor-pointer ${
                    active
                      ? 'bg-[#5469D4]/[0.08] dark:bg-[#7A8CF0]/[0.14] text-[#3F51B5] dark:text-[#A6B3F7]'
                      : 'text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
                  }`}
                >
                  <span className="flex items-center gap-2.5 min-w-0 leading-none">
                    <Icon
                      className={`w-4 h-4 shrink-0 ${
                        active ? 'text-[#5469D4] dark:text-[#7A8CF0]' : 'text-[#697386] dark:text-[#768191]'
                      }`}
                    />
                    <span className="truncate">{item.label}</span>
                  </span>
                  {item.badge > 0 && (
                    <span
                      className={`px-1.5 h-4.5 rounded-[5px] inline-flex items-center text-[10px] font-semibold leading-none tabular-nums ${
                        item.id === 'settings'
                          ? 'bg-rose-600 text-white'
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
            <div className="mt-5 pt-4 border-t border-[#E3E8EE] dark:border-[#262B34] space-y-1.5">
              {pendingCount > 0 && (
                <button
                  type="button"
                  onClick={() => {
                    setTab('workbench')
                    setThreadFilter('pending')
                  }}
                  className="w-full rounded-md border border-amber-200/80 dark:border-amber-500/25 bg-amber-50/70 dark:bg-amber-500/10 px-2.5 py-2 text-left flex items-center justify-between gap-2 hover:bg-amber-50 dark:hover:bg-amber-500/15 cursor-pointer transition-colors"
                >
                  <span className="text-xs font-medium text-amber-800 dark:text-amber-300 leading-none">待人工审批</span>
                  <span className="font-mono text-xs font-semibold text-amber-800 dark:text-amber-200 tabular-nums leading-none">
                    {pendingCount}
                  </span>
                </button>
              )}
              {authErrorCount > 0 && (
                <button
                  type="button"
                  onClick={() => setTab('settings')}
                  className="w-full rounded-md border border-rose-200/80 dark:border-rose-500/25 bg-rose-50/70 dark:bg-rose-500/10 px-2.5 py-2 text-left flex items-center justify-between gap-2 hover:bg-rose-50 dark:hover:bg-rose-500/15 cursor-pointer transition-colors"
                >
                  <span className="inline-flex items-center gap-1.5 text-xs font-medium text-rose-700 dark:text-rose-300 leading-none">
                    <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
                    鉴权异常
                  </span>
                  <span className="font-mono text-xs font-semibold text-rose-700 dark:text-rose-200 tabular-nums leading-none">
                    {authErrorCount}
                  </span>
                </button>
              )}
            </div>
          )}
        </div>

        {/* Sidebar Footer: Slot Meter + Utility Controls */}
        <div className="p-3 border-t border-[#E3E8EE] dark:border-[#262B34] space-y-2.5">
          <div className="px-1">
            <div className="flex items-center justify-between text-xs leading-none">
              <span className="font-medium text-[#4F5B76] dark:text-[#A3ADB9]">运行槽位</span>
              <span className="font-mono text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6] tabular-nums">
                {activeSlots}/{maxSlots}
              </span>
            </div>
            <div className="mt-2 h-1 w-full rounded-[2px] bg-[#E3E8EE] dark:bg-[#262B34] overflow-hidden">
              <div
                className="h-full bg-[#5469D4] dark:bg-[#7A8CF0] transition-all duration-200"
                style={{ width: `${slotPct}%` }}
              />
            </div>
          </div>

          <div className="flex items-center gap-1.5">
            <button
              type="button"
              onClick={() => void refreshAll(true)}
              title="刷新数据"
              className="flex-1 h-8 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#222730] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] inline-flex items-center justify-center gap-1.5 cursor-pointer transition-colors"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? 'animate-spin text-[#5469D4] dark:text-[#7A8CF0]' : ''}`} />
              刷新
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              title={dark ? '切换到浅色模式' : '切换到暗色模式'}
              className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] hover:bg-[#F3F5F8] dark:hover:bg-[#222730] cursor-pointer transition-colors"
            >
              {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
            </button>
            {tokenEnabled && (
              <button
                type="button"
                onClick={handleLogout}
                title="退出登录"
                className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#697386] dark:text-[#A3ADB9] hover:text-rose-600 dark:hover:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 cursor-pointer transition-colors"
              >
                <LogOut className="w-3.5 h-3.5" />
              </button>
            )}
          </div>
        </div>
      </aside>

      {/* Mobile / Tablet Compact Header */}
      <header
        ref={mobileHeaderRef}
        data-testid="app-mobile-header"
        className="app-mobile-header lg:hidden shrink-0 bg-white dark:bg-[#111419] border-b border-[#E3E8EE] dark:border-[#262B34] pt-[env(safe-area-inset-top)] pl-[env(safe-area-inset-left)] pr-[env(safe-area-inset-right)]"
      >
        <div className="h-12 px-4 flex items-center justify-between gap-3">
          <div className="flex items-center gap-2 min-w-0">
            <img
              src="/favicon.svg"
              alt="cordloom"
              className="h-6 w-6 rounded-md shrink-0"
            />
            <span className="text-sm font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] leading-none truncate">
              cordloom
            </span>
            {versionLabel && (
              <span className="text-[10px] font-mono tabular-nums text-[#697386] dark:text-[#768191] leading-none shrink-0">{versionLabel}</span>
            )}
            <Badge tone={activeSlots > 0 ? 'indigo' : 'neutral'}>
              <span className="inline-flex items-center gap-1 leading-none">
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
              className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${refreshing ? 'animate-spin text-[#5469D4] dark:text-[#7A8CF0]' : ''}`} />
            </button>
            <button
              type="button"
              onClick={toggleTheme}
              title="切换明暗主题"
              className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer"
            >
              {dark ? <Sun className="w-3.5 h-3.5" /> : <Moon className="w-3.5 h-3.5" />}
            </button>
            {tokenEnabled && (
              <button
                type="button"
                onClick={handleLogout}
                title="退出登录"
                className="h-8 w-8 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] flex items-center justify-center text-[#4F5B76] dark:text-[#A3ADB9] hover:text-rose-500 cursor-pointer"
              >
                <LogOut className="w-3.5 h-3.5" />
              </button>
            )}
          </div>
        </div>

        <nav className="px-3 pb-2 flex items-center gap-1 overflow-x-auto">
          {navItems.map((item) => {
            const Icon = item.icon
            const active = tab === item.id
            return (
              <button
                key={item.id}
                type="button"
                onClick={() => setTab(item.id)}
                className={`h-8 px-2.5 rounded-md text-xs font-medium inline-flex items-center gap-1.5 leading-none transition-colors cursor-pointer shrink-0 ${
                  active
                    ? 'bg-[#5469D4]/[0.08] dark:bg-[#7A8CF0]/[0.14] text-[#3F51B5] dark:text-[#A6B3F7]'
                    : 'text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#1A1E25]'
                }`}
              >
                <Icon className="w-3.5 h-3.5 shrink-0" />
                <span>{item.label}</span>
                {item.badge > 0 && (
                  <span
                    className={`px-1.5 h-4 inline-flex items-center rounded-[4px] text-[10px] font-semibold leading-none tabular-nums ${
                      item.id === 'settings' ? 'bg-rose-600 text-white' : 'bg-amber-500 text-white'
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
      <main className="app-main flex-1 min-w-0 block md:flex md:flex-col md:min-h-0">
        <UpdateBanner
          status={updateStatus}
          nodes={nodes}
          conn={connState}
          upgradeLikely={upgradeRestartLikely(updateStatus)}
        />
        <div
          data-testid="app-view-container"
          className={`app-view-container block md:flex-1 md:min-h-0 md:flex md:flex-col pl-[env(safe-area-inset-left)] pr-[env(safe-area-inset-right)] ${
            tab === 'workbench' ? '' : 'pb-[env(safe-area-inset-bottom)] md:pb-0'
          } lg:pl-0 lg:pr-0`}
        >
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
          {tab === 'storage' && (
            <StorageView channels={channels} nodes={nodes} toast={toast} />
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
        </div>
      </main>

      <ToastContainer toasts={toasts} />
    </div>
  )
}
