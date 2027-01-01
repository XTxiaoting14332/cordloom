import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import { AlertTriangle, RefreshCw, Save } from 'lucide-react'
import { api } from '../api'
import { Badge, ComboboxField, SelectField, Switch, type BadgeTone, type SelectOptionItem } from '../components/ui'
import type { ModelListResult, NodeInfo, NodeLoad, OverviewResponse, RuntimeInfo, SettingsMap, ToastType, UpdateStatus } from '../types'
import { isNewerVersion } from '../utils'
import { nodeStateLabel } from '../updateView'

interface SettingsViewProps {
  runtimes: RuntimeInfo[]
  overview: OverviewResponse | null
  // P2-2: the App-level poll owns updateStatus/nodes so the settings
  // page does not run a second polling loop. When the props are absent
  // (isolated tests) the view falls back to its own fetches.
  updateStatus?: UpdateStatus | null
  nodes?: NodeInfo[]
  onRefresh: () => Promise<void>
  toast: (msg: string, type?: ToastType) => void
}

interface ProbeState {
  status: 'idle' | 'probing' | 'ok' | 'err'
  modelCount?: number
  error?: string
}

const CO_AUTHOR_SETTING_KEY = 'git_co_author_enabled'
const CO_AUTHOR_TRAILER = 'Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>'

const CONTEXT_SETTING_DEFAULTS: Record<string, string> = {
  session_context_budget_chars: '120000',
  session_rebuild_history_chars: '8000',
  session_rebuild_history_msgs: '20',
  session_summary_enabled: '0',
  session_summary_trigger_chars: '4000',
  session_summary_max_chars: '2000',
  session_summary_provider: '',
  session_summary_model: '',
  session_summary_source: 'api',
  session_summary_node: 'thread',
  session_summary_runtime: '',
}

const CONTEXT_SOURCE_OPTIONS: SelectOptionItem[] = [
  { value: 'api', label: '服务商 API' },
  { value: 'runtime', label: '节点运行时' },
]

const CONTEXT_PROVIDER_OPTIONS: SelectOptionItem[] = [
  { value: '', label: '未选择' },
  { value: 'openai', label: 'OpenAI' },
  { value: 'anthropic', label: 'Anthropic' },
  { value: 'gemini', label: 'Gemini' },
]

// summaryBudgetPositive reports whether a node advertises rtID with a
// positive summarize-input budget — the only signal that means "available".
function summaryBudgetPositive(n: NodeInfo | undefined, rtID: string): boolean {
  return ((n?.summary_runtimes?.[rtID] ?? 0) > 0)
}

function advertisedSummaryRuntimes(n: NodeInfo | undefined): Set<string> {
  const out = new Set<string>()
  for (const [id, budget] of Object.entries(n?.summary_runtimes || {})) {
    if (budget > 0) out.add(id)
  }
  return out
}

function contextDraftFrom(map: SettingsMap): Record<string, string> {
  const draft: Record<string, string> = {}
  for (const [k, def] of Object.entries(CONTEXT_SETTING_DEFAULTS)) {
    draft[k] = k in map ? map[k] : def
  }
  return draft
}

function validateContextDraft(d: Record<string, string>): string | null {
  const intIn = (key: string, label: string, min: number, max: number, allowZero: boolean): string | null => {
    const raw = (d[key] || '').trim()
    if (!/^\d+$/.test(raw)) return `${label}必须是整数`
    const n = Number(raw)
    if (n < min || n > max || (!allowZero && n === 0)) {
      return `${label}需在 ${min}–${max} 之间${allowZero && min === 0 ? '（0 表示关闭）' : ''}`
    }
    return null
  }
  let err = intIn('session_context_budget_chars', '会话上下文预算', 0, 10000000, true)
  if (!err) err = intIn('session_rebuild_history_chars', '重建历史字符预算', 1, 1000000, false)
  if (!err) err = intIn('session_rebuild_history_msgs', '重建历史条数上限', 1, 10000, false)
  if (!err) err = intIn('session_summary_trigger_chars', '摘要触发阈值', 1, 1000000, false)
  if (!err) err = intIn('session_summary_max_chars', '摘要最大字符数', 1, 32000, false)
  if (err) return err
  const provider = (d.session_summary_provider || '').trim()
  if (provider && !CONTEXT_PROVIDER_OPTIONS.some((o) => o.value === provider)) {
    return '摘要服务商必须是 openai、anthropic、gemini 或留空'
  }
  const source = (d.session_summary_source || '').trim().toLowerCase() || 'api'
  if (source !== 'api' && source !== 'runtime') {
    return '摘要来源必须是 api 或 runtime'
  }
  const model = (d.session_summary_model || '').trim()
  if (model.length > 256) return '摘要模型名称最多 256 字符'
  // eslint-disable-next-line no-control-regex
  if (/[\x00-\x1f\x7f]/.test(model)) return '摘要模型名称不能包含控制字符'
  if (d.session_summary_enabled === '1') {
    if (source === 'api' && !provider) {
      return '启用 AI 摘要必须选择服务商'
    }
    if (source === 'runtime' && !(d.session_summary_runtime || '').trim()) {
      return '启用 AI 摘要必须选择运行时'
    }
  }
  return null
}

const SETTING_FIELDS = [
  {
    key: 'max_concurrent_runs',
    label: '全局最大并发槽位',
    desc: '同时运行的 Agent 任务上限（1GB VPS 建议保持 1）',
    unit: '个',
  },
  {
    key: 'max_idle_acp_procs',
    label: '最大空闲 ACP 进程数',
    desc: '保活等待复用的 CLI 子进程数，超出后按 LRU 回收',
    unit: '个',
  },
  {
    key: 'turn_budget',
    label: '默认 Thread 轮次预算',
    desc: '频道未单独指定 turn_budget 时使用的默认上限',
    unit: '轮',
  },
  {
    key: 'turn_timeout_min',
    label: '单轮执行超时',
    desc: '单次 Agent 回合最长允许执行时间，超时后自动取消',
    unit: '分钟',
  },
  {
    key: 'approval_timeout_min',
    label: '高风险审批超时',
    desc: '等待人工在 Discord 或 WebUI 批准的最长时间',
    unit: '分钟',
  },
  {
    key: 'acp_idle_timeout_min',
    label: 'ACP 空闲回收时间',
    desc: 'ACP 进程无活动超过该时间后自动释放内存',
    unit: '分钟',
  },
] as const

const UPDATE_KIND_LABEL: Record<string, string> = {
  ok: '检查通过',
  check: '检查',
  download: '下载',
  downloaded: '已下载',
  pending: '待安装',
  install: '安装',
  error: '失败',
  failed: '失败',
  unsigned: '未签名',
  verify_failed: '验签失败',
  skipped: '跳过',
  cancelled: '已取消',
  up_to_date: '最新',
  ready: '就绪',
  switching: '切换中',
  switched: '已切换',
  rolled_back: '已回滚',
  node_roll: '节点同步',
}

function fmtTs(ts: number): string {
  return ts > 0 ? new Date(ts * 1000).toLocaleString() : '—'
}

function fmtSize(n: number): string {
  if (n >= 1024 * 1024) return `${(n / (1024 * 1024)).toFixed(1)} MB`
  if (n > 0) return `${Math.ceil(n / 1024)} KB`
  return '—'
}

function fmtVer(v: string): string {
  return v.startsWith('v') ? v : `v${v}`
}

export function SettingsView({ runtimes, overview, updateStatus: propUpd, nodes: propNodes, onRefresh, toast }: SettingsViewProps) {
  const rootRef = useRef<HTMLDivElement | null>(null)
  const stickyHeaderRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => {
    const root = rootRef.current
    const header = stickyHeaderRef.current
    if (!root || !header) return
    const syncHeaderHeight = () => {
      const h = Math.ceil(header.getBoundingClientRect().height)
      if (h > 0) {
        root.style.setProperty('--settings-sticky-header-h', `${h}px`)
      } else {
        root.style.removeProperty('--settings-sticky-header-h')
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
      root.style.removeProperty('--settings-sticky-header-h')
    }
  }, [])

  const [values, setValues] = useState<SettingsMap>({})
  const [initial, setInitial] = useState<SettingsMap>({})
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [settingsLoadError, setSettingsLoadError] = useState('')
  const [coAuthorEnabled, setCoAuthorEnabled] = useState(false)
  const [coAuthorSaving, setCoAuthorSaving] = useState(false)
  const [coAuthorError, setCoAuthorError] = useState('')
  const [ctxDraft, setCtxDraft] = useState<Record<string, string>>({})
  const [ctxInitial, setCtxInitial] = useState<Record<string, string>>({})
  const [ctxSaving, setCtxSaving] = useState(false)
  const [ctxError, setCtxError] = useState('')
  const [summaryModels, setSummaryModels] = useState<ModelListResult | undefined>(undefined)
  const [summaryModelsLoading, setSummaryModelsLoading] = useState(false)
  const [summaryModelsNote, setSummaryModelsNote] = useState('')
  const [summaryModelManual, setSummaryModelManual] = useState(false)
  const [internalNodes, setNodes] = useState<NodeInfo[]>([])
  const [nodeLoads, setNodeLoads] = useState<Record<string, NodeLoad>>({})
  const [selectedNodeId, setSelectedNodeId] = useState<string>('all')
  const [nodeRuntimes, setNodeRuntimes] = useState<RuntimeInfo[] | null>(null)
  const [probes, setProbes] = useState<Record<string, ProbeState>>({})
  const [probingAll, setProbingAll] = useState(false)
  const [localUpd, setUpd] = useState<UpdateStatus | null>(null)
  const [updBusy, setUpdBusy] = useState<string | null>(null)
  const [updEnabled, setUpdEnabled] = useState<boolean | null>(null)
  const [updInterval, setUpdInterval] = useState('')
  // While the user is editing the update prefs, the status refresh must
  // not clobber the in-progress values.
  const updPrefsDirty = useRef(false)
  // Prop-driven status wins; the internal fetch is only a fallback for
  // standalone rendering (tests) so there is exactly one poll owner.
  const upd = propUpd !== undefined ? propUpd : localUpd
  const nodes = propNodes ?? internalNodes

  useEffect(() => {
    setLoading(true)
    setSettingsLoadError('')
    api
      .settings()
      .then((res) => {
        setValues(res)
        setInitial(res)
        setCoAuthorEnabled(res[CO_AUTHOR_SETTING_KEY] === '1')
        const ctx = contextDraftFrom(res)
        setCtxDraft(ctx)
        setCtxInitial(ctx)
      })
      .catch((err) => {
        const msg = err instanceof Error ? err.message : '加载设置失败'
        setSettingsLoadError(msg)
        toast(msg, 'err')
      })
      .finally(() => setLoading(false))
  }, [toast])

  const propNodesRef = useRef(propNodes)
  propNodesRef.current = propNodes
  useEffect(() => {
    let cancelled = false
    // App supplies fresh nodes via prop; only fetch ourselves when the
    // view is rendered standalone (tests / embedded use).
    if (propNodesRef.current === undefined && typeof api.nodes === 'function') {
      api
        .nodes()
        .then((list) => {
          if (!cancelled) setNodes(list)
        })
        .catch(() => {
          // ignore if nodes endpoint is unavailable
        })
    }
    if (typeof api.nodesLoad === 'function') {
      api
        .nodesLoad()
        .then((list) => {
          if (cancelled) return
          const m: Record<string, NodeLoad> = {}
          for (const l of list) m[l.node_id] = l
          setNodeLoads(m)
        })
        .catch(() => {})
    }
    return () => {
      cancelled = true
    }
  }, [])

  useEffect(() => {
    if (typeof api.runtimes !== 'function') return
    let cancelled = false
    const targetNode = selectedNodeId && selectedNodeId !== 'all' ? selectedNodeId : undefined
    api
      .runtimes(targetNode)
      .then((list) => {
        if (!cancelled && Array.isArray(list) && list.length > 0) {
          setNodeRuntimes(list)
        }
      })
      .catch(() => {
        // fall back to props.runtimes
      })
    return () => {
      cancelled = true
    }
  }, [selectedNodeId])

  const effectiveRuntimes = nodeRuntimes ?? runtimes

  // --- Session summary source routing ---------------------------------
  // session_summary_source=api keeps the provider path; "runtime" sends
  // the history to a CLI summarizer on a node. The draft values are
  // echoed verbatim — switching source/node/runtime never rewrites the
  // stored target, it only changes which options are offered.
  const summarySource = (ctxDraft.session_summary_source || '').trim().toLowerCase() || 'api'
  const summaryNodeSel = (ctxDraft.session_summary_node || '').trim() || 'thread'
  const summaryRtId = (ctxDraft.session_summary_runtime || '').trim().toLowerCase()

  const summaryLocalNode = useMemo(
    () => nodes.find((n) => n.is_local) || nodes.find((n) => n.id === 'local'),
    [nodes],
  )

  // Runtime candidates for the selected node scope. "thread" follows the
  // thread's bound node at run time, so the picker unions every online
  // node's advertised budgets — availability is only a hint, never a
  // guarantee for a given thread.
  const summaryRuntimeScope = useMemo(() => {
    if (summaryNodeSel === 'local') {
      return { ids: advertisedSummaryRuntimes(summaryLocalNode), labels: new Map<string, string[]>() }
    }
    if (summaryNodeSel !== 'thread') {
      const n = nodes.find((x) => x.id === summaryNodeSel)
      return {
        ids: n && n.online ? advertisedSummaryRuntimes(n) : new Set<string>(),
        labels: new Map<string, string[]>(),
      }
    }
    const labels = new Map<string, string[]>()
    for (const n of nodes) {
      if (!n.online) continue
      for (const id of advertisedSummaryRuntimes(n)) {
        const arr = labels.get(id) ?? []
        arr.push(n.is_local ? '本机' : n.name || n.id)
        labels.set(id, arr)
      }
    }
    return { ids: new Set(labels.keys()), labels }
  }, [nodes, summaryLocalNode, summaryNodeSel])

  const summaryRuntimeUnavailableLabel = useMemo(() => {
    if (!summaryRtId || summaryRuntimeScope.ids.has(summaryRtId)) return ''
    if (summaryNodeSel === 'local') return '本机不支持'
    if (summaryNodeSel === 'thread') return '无在线节点支持'
    const n = nodes.find((x) => x.id === summaryNodeSel)
    if (n && !n.online) return '节点离线'
    return '未声明支持'
  }, [summaryRtId, summaryRuntimeScope, summaryNodeSel, nodes])

  const summaryRuntimeOptions: SelectOptionItem[] = useMemo(() => {
    const rtById = new Map(effectiveRuntimes.map((r) => [r.id, r]))
    const ids = [...summaryRuntimeScope.ids].sort((a, b) => {
      const ia = effectiveRuntimes.findIndex((r) => r.id === a)
      const ib = effectiveRuntimes.findIndex((r) => r.id === b)
      return (ia < 0 ? 999 : ia) - (ib < 0 ? 999 : ib) || a.localeCompare(b)
    })
    const opts: SelectOptionItem[] = [{ value: '', label: '未选择' }]
    opts.push(
      ...ids.map((id) => {
        const rt = rtById.get(id)
        const nodeLabels = summaryRuntimeScope.labels.get(id)
        const meta =
          nodeLabels && nodeLabels.length > 0
            ? nodeLabels.slice(0, 3).join('、') + (nodeLabels.length > 3 ? '…' : '')
            : rt?.command || undefined
        return { value: id, label: rt?.name || id, meta }
      }),
    )
    // Keep a stale/legacy configured runtime visible (disabled) instead of
    // silently retargeting to another runtime.
    if (summaryRtId && !summaryRuntimeScope.ids.has(summaryRtId)) {
      const rt = rtById.get(summaryRtId)
      opts.push({
        value: summaryRtId,
        label: rt?.name || summaryRtId,
        meta: rt?.command || undefined,
        badge: summaryRuntimeUnavailableLabel || '不可用',
        disabled: true,
      })
    }
    return opts
  }, [summaryRuntimeScope, effectiveRuntimes, summaryRtId, summaryRuntimeUnavailableLabel])

  const summaryNodeOptions: SelectOptionItem[] = useMemo(() => {
    const items: SelectOptionItem[] = [
      { value: 'thread', label: '跟随子区', meta: 'Thread 绑定节点' },
      { value: 'local', label: '本机 (Hub)', meta: 'local' },
    ]
    for (const n of nodes) {
      if (n.is_local) continue
      items.push({
        value: n.id,
        label: n.name || n.id,
        meta: n.id,
        badge: n.online ? undefined : '离线',
      })
    }
    if (
      summaryNodeSel !== 'thread' &&
      summaryNodeSel !== 'local' &&
      !nodes.some((n) => n.id === summaryNodeSel)
    ) {
      items.push({ value: summaryNodeSel, label: summaryNodeSel, meta: '已不在节点列表', badge: '未知节点' })
    }
    return items
  }, [nodes, summaryNodeSel])

  const summaryModelOptions = useMemo(
    () =>
      (summaryModels?.models || []).map((m) => ({
        value: m.id,
        label: m.name,
        meta: m.id !== m.name ? m.id : undefined,
        badge: m.is_default ? '默认' : undefined,
      })),
    [summaryModels],
  )

  // Stable signature of node summary capability so poll-driven `nodes`
  // array identity changes don't retrigger model discovery.
  const summaryCapsSig = useMemo(
    () =>
      nodes
        .map((n) => {
          const budgets = Object.entries(n.summary_runtimes || {})
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([k, v]) => `${k}=${v}`)
            .join(',')
          return `${n.id}:${n.online ? 1 : 0}:${budgets}`
        })
        .sort()
        .join('|'),
    [nodes],
  )

  const summaryModelsReqRef = useRef(0)
  const summaryModelsKeyRef = useRef('')

  // Model discovery for runtime-source summaries reuses the runtime
  // models endpoint, scoped to the selected node when one is pinned.
  // Offline/incapable targets skip the probe and show a short note
  // instead of implying the model list reflects the run-time node.
  useEffect(() => {
    const active =
      summarySource === 'runtime' && Boolean(summaryRtId) && typeof api.runtimeModels === 'function'
    let probeNode: string | undefined
    let skipNote = ''
    if (active) {
      if (summaryNodeSel === 'local') {
        if (summaryLocalNode && !summaryBudgetPositive(summaryLocalNode, summaryRtId)) {
          skipNote = '本机未声明该运行时的摘要能力'
        } else {
          probeNode = 'local'
        }
      } else if (summaryNodeSel !== 'thread') {
        const n = nodes.find((x) => x.id === summaryNodeSel)
        if (n && !n.online) {
          skipNote = '节点离线，无法读取模型列表'
        } else if (n && !summaryBudgetPositive(n, summaryRtId)) {
          skipNote = '该节点未声明该运行时的摘要能力'
        } else {
          probeNode = summaryNodeSel
        }
      } else if (
        nodes.length > 0 &&
        !nodes.some((n) => n.online && summaryBudgetPositive(n, summaryRtId))
      ) {
        skipNote = '没有在线节点声明该运行时的摘要能力'
      }
    }
    const key = `${summarySource}|${summaryNodeSel}|${summaryRtId}|${summaryCapsSig}`
    if (key === summaryModelsKeyRef.current) return
    summaryModelsKeyRef.current = key
    summaryModelsReqRef.current += 1
    setSummaryModels(undefined)
    setSummaryModelsNote(skipNote)
    setSummaryModelsLoading(false)
    if (!active || skipNote) return
    const reqId = summaryModelsReqRef.current
    setSummaryModelsLoading(true)
    api
      .runtimeModels(summaryRtId, false, probeNode)
      .then((res) => {
        if (summaryModelsReqRef.current === reqId) setSummaryModels(res)
      })
      .catch((err) => {
        if (summaryModelsReqRef.current === reqId) {
          setSummaryModels({
            runtime: summaryRtId,
            models: [],
            cached: false,
            error: err instanceof Error ? err.message : '获取模型列表失败',
          })
        }
      })
      .finally(() => {
        if (summaryModelsReqRef.current === reqId) setSummaryModelsLoading(false)
      })
  }, [summarySource, summaryNodeSel, summaryRtId, nodes, summaryLocalNode, summaryCapsSig])

  const nodeOptions: SelectOptionItem[] = useMemo(() => {
    const items: SelectOptionItem[] = [
      { value: 'all', label: '全部在线节点', meta: '汇总' },
    ]
    const seen = new Set<string>()
    for (const n of nodes) {
      seen.add(n.id)
      const load = nodeLoads[n.id]
      const cap = n.capabilities?.max_concurrent
      const loadMeta = load
        ? `槽${load.active_slots}${cap ? `/${cap}` : ''} · 任务${load.active_dag_tasks} · 队${load.waiting_turns}`
        : ''
      const proto = n.protocol_version ? `v${n.protocol_version}` : ''
      const caps = n.capabilities
        ? [n.capabilities.workspace_task_rpc ? 'wt' : '', n.capabilities.verify_exec ? 'vf' : ''].filter(Boolean).join('+')
        : ''
      items.push({
        value: n.id,
        label: n.is_local ? '本机 (Hub)' : n.name || n.id,
        meta: [n.is_local ? 'local' : n.id, proto, caps, loadMeta].filter(Boolean).join(' · '),
        badge: n.online ? undefined : '离线',
      })
    }
    if (!seen.has('local')) {
      items.push({ value: 'local', label: '本机 (Hub)', meta: 'local' })
    }
    return items
  }, [nodes, nodeLoads])

  const nodeNameById = useMemo(() => {
    const m = new Map<string, string>()
    for (const n of nodes) {
      m.set(n.id, n.is_local ? '本机 (Hub)' : n.name || n.id)
    }
    if (!m.has('local')) m.set('local', '本机 (Hub)')
    return m
  }, [nodes])

  const loadUpdate = useCallback(async () => {
    try {
      setUpd(await api.updateStatus())
    } catch {
      // update manager unavailable (e.g. older daemon); leave section hidden
    }
  }, [])

  // Keep the editable prefs in sync with whichever status source is
  // active — but never clobber values the user is currently editing.
  useEffect(() => {
    if (updPrefsDirty.current || !upd) return
    setUpdEnabled(upd.enabled)
    setUpdInterval(String(upd.interval_min))
  }, [upd])

  // Internal status poll is a fallback only: with the App prop present
  // the shared 10s refresh already covers update status.
  const propDriven = propUpd !== undefined
  useEffect(() => {
    if (propDriven) return
    void loadUpdate()
    const t = setInterval(() => void loadUpdate(), 30000)
    return () => clearInterval(t)
  }, [loadUpdate, propDriven])

  async function handleUpdateCheck() {
    setUpdBusy('check')
    try {
      setUpd(await api.updateCheck())
      toast('已触发版本检查', 'ok')
      // Prop-driven mode: push fresh status through the shared refresh
      // rather than relying on the next poll tick.
      window.setTimeout(() => void onRefresh(), 5000)
    } catch (err) {
      toast(err instanceof Error ? err.message : '检查失败', 'err')
    } finally {
      setUpdBusy(null)
    }
  }

  async function handleUpdateCancel() {
    setUpdBusy('cancel')
    try {
      setUpd(await api.updateCancel())
      toast('已取消待安装更新', 'ok')
      void onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '取消失败', 'err')
    } finally {
      setUpdBusy(null)
    }
  }

  async function handleRollNodes() {
    setUpdBusy('roll')
    try {
      const res = await api.updateRollNodes()
      toast(res.message || '已触发落后节点同步升级', 'ok')
      await onRefresh()
      if (!propNodes) {
        try {
          setNodes(await api.nodes())
        } catch {
          // ignore refresh error
        }
      }
    } catch (err) {
      toast(err instanceof Error ? err.message : '同步节点版本失败', 'err')
    } finally {
      setUpdBusy(null)
    }
  }

  const hubVersion = upd?.current_version || nodes.find((n) => n.is_local)?.version || ''
  const hasLaggingNodes =
    !upd?.is_dev &&
    !upd?.pending &&
    Boolean(hubVersion) &&
    nodes.some(
      (n) =>
        !n.is_local &&
        n.online &&
        n.update?.capable &&
        n.update?.enabled !== false &&
        Boolean(n.version) &&
        isNewerVersion(hubVersion, n.version!),
    )
  const anyNodeRolling = nodes.some((n) =>
    Boolean(
      n.update?.state && ['held', 'checking', 'downloading', 'ready', 'switching', 'draining'].includes(n.update.state),
    ),
  )

  async function handleUpdatePrefsSave() {
    if (updEnabled === null) return
    const n = Number.parseInt(updInterval, 10)
    if (!Number.isFinite(n) || n < 5 || n > 1440) {
      toast('检查间隔需在 5–1440 分钟之间', 'err')
      return
    }
    setUpdBusy('prefs')
    try {
      await api.saveSettings({ update_enabled: updEnabled ? '1' : '0', update_interval_min: String(n) })
      updPrefsDirty.current = false
      toast('更新设置已保存', 'ok')
      await onRefresh()
      if (!propDriven) await loadUpdate()
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存失败', 'err')
    } finally {
      setUpdBusy(null)
    }
  }

  const probeKey = (rtId: string) => `${selectedNodeId}:${rtId}`

  const isDirty = SETTING_FIELDS.some((f) => (values[f.key] || '') !== (initial[f.key] || ''))

  async function handleSave(e: FormEvent) {
    e.preventDefault()
    setSaving(true)
    try {
      const payload: SettingsMap = {}
      for (const f of SETTING_FIELDS) {
        payload[f.key] = (values[f.key] || '').trim()
      }
      const updated = await api.saveSettings(payload)
      setValues(updated)
      setInitial(updated)
      if (CO_AUTHOR_SETTING_KEY in updated) {
        setCoAuthorEnabled(updated[CO_AUTHOR_SETTING_KEY] === '1')
      }
      toast('全局调度设置已保存', 'ok')
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存设置失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  async function handleCoAuthorToggle(next: boolean) {
    setCoAuthorSaving(true)
    setCoAuthorError('')
    try {
      const updated = await api.saveSettings({ [CO_AUTHOR_SETTING_KEY]: next ? '1' : '0' })
      const persisted =
        updated && typeof updated === 'object' && CO_AUTHOR_SETTING_KEY in updated
          ? updated[CO_AUTHOR_SETTING_KEY] === '1'
          : next
      setCoAuthorEnabled(persisted)
      setValues((prev) => ({ ...prev, [CO_AUTHOR_SETTING_KEY]: persisted ? '1' : '0' }))
      setInitial((prev) => ({ ...prev, [CO_AUTHOR_SETTING_KEY]: persisted ? '1' : '0' }))
      setSettingsLoadError('')
      toast(persisted ? '已开启共同作者署名' : '已关闭共同作者署名', 'ok')
    } catch (err) {
      const msg = err instanceof Error ? err.message : '保存共同作者设置失败'
      setCoAuthorError(msg)
      toast(msg, 'err')
    } finally {
      setCoAuthorSaving(false)
    }
  }

  const ctxDirty = Object.keys(CONTEXT_SETTING_DEFAULTS).some(
    (k) => (ctxDraft[k] ?? '') !== (ctxInitial[k] ?? ''),
  )

  async function handleCtxSave() {
    const err = validateContextDraft(ctxDraft)
    if (err) {
      setCtxError(err)
      toast(err, 'err')
      return
    }
    setCtxSaving(true)
    setCtxError('')
    try {
      const payload: SettingsMap = {}
      for (const k of Object.keys(CONTEXT_SETTING_DEFAULTS)) {
        payload[k] = (ctxDraft[k] || '').trim()
      }
      const updated = await api.saveSettings(payload)
      const next = contextDraftFrom({ ...ctxInitial, ...updated })
      setCtxDraft(next)
      setCtxInitial(next)
      setCtxError('')
      toast('上下文管理设置已保存', 'ok')
      await onRefresh()
    } catch (e) {
      const msg = e instanceof Error ? e.message : '保存上下文设置失败'
      setCtxError(msg)
      toast(msg, 'err')
    } finally {
      setCtxSaving(false)
    }
  }

  async function probeOne(rt: RuntimeInfo) {
    if (!rt.available) return
    const key = probeKey(rt.id)
    const targetNode = selectedNodeId && selectedNodeId !== 'all' ? selectedNodeId : undefined
    setProbes((prev) => ({ ...prev, [key]: { status: 'probing' } }))
    try {
      const res =
        rt.category === 'api'
          ? await api.probeRuntimeModels(rt.id, { api_base_url: '', api_key: '' })
          : targetNode
            ? await api.runtimeModels(rt.id, true, targetNode)
            : await api.runtimeModels(rt.id, true)
      if (res.error) {
        setProbes((prev) => ({ ...prev, [key]: { status: 'err', error: res.error } }))
      } else {
        setProbes((prev) => ({
          ...prev,
          [key]: { status: 'ok', modelCount: res.models.length },
        }))
      }
    } catch (err) {
      setProbes((prev) => ({
        ...prev,
        [key]: { status: 'err', error: err instanceof Error ? err.message : '探测失败' },
      }))
    }
  }

  async function probeAllAvailable() {
    setProbingAll(true)
    try {
      const targets = effectiveRuntimes.filter((r) => r.available && r.id !== 'mock')
      await Promise.all(targets.map((r) => probeOne(r)))
    } finally {
      setProbingAll(false)
    }
  }

  const authErrors = Object.entries(overview?.auth_health || {})

  function resolveRuntimeBadge(rt: RuntimeInfo): { tone: BadgeTone; label: string; dotColor: string; detail?: string } {
    const authErr = overview?.auth_health?.[rt.id]
    if (authErr) {
      return { tone: 'red', label: '鉴权异常', dotColor: 'bg-rose-500', detail: authErr }
    }
    const probe = probes[probeKey(rt.id)]
    if (probe?.status === 'probing') {
      return { tone: 'indigo', label: '探测中...', dotColor: 'bg-[#5469D4]' }
    }
    if (probe?.status === 'err') {
      return { tone: 'red', label: '连接失败', dotColor: 'bg-rose-500', detail: probe.error }
    }
    if (probe?.status === 'ok') {
      return { tone: 'emerald', label: `已连通 (${probe.modelCount ?? 0})`, dotColor: 'bg-emerald-500' }
    }
    if (!rt.available) {
      return {
        tone: 'neutral',
        label: rt.unavailable_label || '不可用',
        dotColor: 'bg-slate-300 dark:bg-slate-600',
      }
    }
    if (rt.id === 'mock') {
      return { tone: 'emerald', label: '内置就绪', dotColor: 'bg-emerald-500' }
    }
    if (rt.category === 'api') {
      return { tone: 'indigo', label: '已配密钥', dotColor: 'bg-[#5469D4]' }
    }
    return { tone: 'neutral', label: '已安装', dotColor: 'bg-slate-400 dark:bg-slate-500' }
  }

  const showNodesUpdateSection = nodes.length > 0 && nodes.some((n) => n.version || n.update)
  const hasUnsavedChanges = isDirty || ctxDirty
  const sectionScrollStyle = {
    scrollMarginTop: 'calc(var(--app-sticky-top, 0px) + var(--settings-sticky-header-h, 0px) + 16px)',
  }
  const sectionLinks: Array<{ id: string; label: string; dirty?: boolean }> = [
    ...(upd ? [{ id: 'settings-update', label: '更新' }] : []),
    ...(showNodesUpdateSection ? [{ id: 'settings-nodes', label: '节点' }] : []),
    { id: 'settings-scheduler', label: '调度', dirty: isDirty },
    { id: 'settings-context', label: '上下文', dirty: ctxDirty },
    { id: 'settings-git', label: '署名' },
    { id: 'settings-runtimes', label: '运行时' },
  ]

  function jumpToSection(id: string) {
    const el = document.getElementById(id)
    if (!el) return
    const header = stickyHeaderRef.current
    const root = rootRef.current
    const gap = 16
    const headerH = header ? Math.ceil(header.getBoundingClientRect().height) : 0
    const isInner =
      Boolean(root) &&
      getComputedStyle(root!).overflowY === 'auto' &&
      root!.scrollHeight > root!.clientHeight + 1

    if (isInner && root && typeof root.scrollTo === 'function') {
      const targetTop =
        root.scrollTop +
        (el.getBoundingClientRect().top - root.getBoundingClientRect().top) -
        headerH -
        gap
      root.scrollTo({ top: Math.max(0, targetTop), behavior: 'smooth' })
      return
    }

    if (typeof window.scrollTo === 'function') {
      const stickyTop = header ? parseFloat(getComputedStyle(header).top) || 0 : 0
      const targetTop = window.scrollY + el.getBoundingClientRect().top - stickyTop - headerH - gap
      window.scrollTo({ top: Math.max(0, targetTop), behavior: 'smooth' })
      return
    }

    el.scrollIntoView?.({ behavior: 'smooth', block: 'start' })
  }

  return (
    <div
      ref={rootRef}
      data-testid="settings-view"
      className="overflow-y-visible md:flex-1 md:min-h-0 md:overflow-y-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:flex-none [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible"
    >
      {/* Sticky Header + Section Nav */}
      <div
        ref={stickyHeaderRef}
        data-testid="settings-sticky-header"
        className="app-sticky-bar border-b border-[#E3E8EE] dark:border-[#262B34]"
      >
        <div className="max-w-5xl mx-auto px-4 sm:px-8 py-2 sm:py-2.5 lg:py-3.5 flex flex-wrap sm:flex-nowrap items-center justify-between gap-2 sm:gap-4">
          <div className="flex items-center gap-2 min-w-0">
            <h1 className="text-base sm:text-xl font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0">
              系统设置
            </h1>
            {hasUnsavedChanges && <Badge tone="amber">未保存</Badge>}
          </div>
          <nav
            aria-label="设置分区导航"
            className="flex items-center gap-1 overflow-x-auto max-w-full min-w-0 w-full sm:w-auto sm:ml-auto"
          >
            {sectionLinks.map((item) => (
              <button
                key={item.id}
                type="button"
                onClick={() => jumpToSection(item.id)}
                className="h-7 px-2.5 rounded-md border border-[#E3E8EE] dark:border-[#2C333F] bg-white dark:bg-[#14171C] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:border-[#5469D4]/50 hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] inline-flex items-center gap-1.5 cursor-pointer shrink-0 whitespace-nowrap transition-colors"
              >
                <span>{item.label}</span>
                {item.dirty && <span aria-hidden="true" className="w-1.5 h-1.5 rounded-full bg-amber-500" />}
              </button>
            ))}
          </nav>
        </div>
      </div>

      <div className="max-w-5xl mx-auto px-4 sm:px-8 py-5 sm:py-6 md:py-7 space-y-6 sm:space-y-7">
        {/* Auth health alerts if any */}
        {authErrors.length > 0 && (
          <div className="rounded-lg border border-rose-200 dark:border-rose-500/30 bg-rose-50/80 dark:bg-rose-500/10 p-4 space-y-2">
            <div className="flex items-center gap-2 text-xs font-semibold text-rose-700 dark:text-rose-300">
              <AlertTriangle className="w-4 h-4 shrink-0" />
              检测到运行时鉴权异常 ({authErrors.length})
            </div>
            <div className="space-y-1.5">
              {authErrors.map(([rt, msg]) => (
                <div key={rt} className="text-xs font-mono text-rose-700 dark:text-rose-300">
                  <span className="font-semibold">[{rt}]</span> {msg}
                </div>
              ))}
            </div>
          </div>
        )}

        {/* Version & auto-update */}
        {upd && (
          <section id="settings-update" style={sectionScrollStyle} className="stripe-card overflow-hidden">
            <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-4">
              <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">版本与更新</h2>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => void handleUpdateCheck()}
                  disabled={updBusy !== null || upd.checking || upd.downloading}
                  className="h-8 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] inline-flex items-center gap-1.5 cursor-pointer hover:border-[#5469D4] dark:hover:border-[#7A8CF0] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] disabled:opacity-40 transition-colors"
                >
                  <RefreshCw className={`w-3.5 h-3.5 ${upd.checking ? 'animate-spin' : ''}`} />
                  {upd.checking ? '检查中...' : '立即检查'}
                </button>
                {(upd.pending || upd.downloading) && (
                  <button
                    type="button"
                    onClick={() => void handleUpdateCancel()}
                    disabled={updBusy !== null}
                    className="h-8 px-3 rounded-md border border-rose-200 dark:border-rose-500/30 bg-white dark:bg-[#1A1E25] text-xs font-medium text-rose-600 dark:text-rose-300 inline-flex items-center gap-1.5 cursor-pointer hover:bg-rose-50 dark:hover:bg-rose-500/10 disabled:opacity-40 transition-colors"
                  >
                    {upd.downloading && !upd.pending ? '取消下载' : '取消待更新'}
                  </button>
                )}
              </div>
            </div>

            <div className="p-5 space-y-4">
              <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mb-1">当前版本</div>
                  <div className="text-sm font-mono font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                    {upd.is_dev ? 'dev' : fmtVer(upd.current_version)}
                  </div>
                  <div className="text-[11px] font-mono text-[#697386] dark:text-[#768191] mt-0.5 flex items-center gap-2 truncate" title={upd.commit}>
                    {upd.commit && <span>{upd.commit.slice(0, 8)}</span>}
                    <span>{upd.build_date || '—'}</span>
                  </div>
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mb-1">最新版本</div>
                  <div className="text-sm font-mono font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                    {upd.checking ? '检查中…' : upd.latest ? fmtVer(upd.latest.version) : '已是最新'}
                  </div>
                  {upd.latest?.unsigned && (
                    <div className="text-[11px] text-amber-700 dark:text-amber-400 mt-0.5">无可信签名，已拒绝自动安装</div>
                  )}
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mb-1">运行平台</div>
                  <div className="text-sm font-medium text-[#1A1F36] dark:text-[#F1F3F6]">{upd.platform || '—'}</div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mt-0.5">{upd.run_mode || '—'}</div>
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mb-1">检查记录</div>
                  <div className="text-xs text-[#4F5B76] dark:text-[#A3ADB9]">{fmtTs(upd.last_check_at)}</div>
                  <div className="text-[11px] text-[#697386] dark:text-[#768191] mt-0.5">{fmtTs(upd.next_check_at)}</div>
                </div>
              </div>

              {/* Status banner */}
              <div
                className={`rounded-md border px-3.5 py-2.5 text-xs flex items-start gap-2 ${
                  upd.pending
                    ? 'border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 text-amber-800 dark:text-amber-200'
                    : upd.last_error
                      ? 'border-rose-200/80 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 text-rose-700 dark:text-rose-300'
                      : 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F3F5F8] dark:bg-[#1A1E25] text-[#4F5B76] dark:text-[#A3ADB9]'
                }`}
              >
                {(upd.pending || upd.last_error) && <AlertTriangle className="w-3.5 h-3.5 mt-0.5 shrink-0" />}
                <div className="space-y-1 min-w-0">
                  {upd.pending ? (
                    <>
                      <div className="font-medium">
                        新版本 {fmtVer(upd.pending.version)} 已就绪（{fmtSize(upd.pending.size)}），
                        {upd.switching || upd.draining
                          ? '正在排空并切换…'
                          : upd.downloading
                            ? '下载中…'
                            : '等待系统空闲后自动安装'}
                      </div>
                      {!upd.switching && !upd.draining && (upd.idle_window_sec ?? 0) > 0 && (
                        <div className="text-[11px] opacity-85 font-mono">
                          连续空闲 {upd.idle_for_sec ?? 0}s / 需 {upd.idle_window_sec}s
                          {upd.ready_to_switch ? '（已满足）' : ''}
                        </div>
                      )}
                      {upd.pending.reason && (
                        <div className="text-[11px] opacity-80">原因：{upd.pending.reason}</div>
                      )}
                    </>
                  ) : upd.downloading ? (
                    <div className="font-medium">正在下载新版本…</div>
                  ) : upd.checking ? (
                    <div className="font-medium">正在检查 GitHub Stable Release…</div>
                  ) : upd.last_error ? (
                    <>
                      <div className="font-medium">最近一次检查失败（累计 {upd.fail_count} 次）</div>
                      <div className="font-mono text-[11px] break-all">{upd.last_error}</div>
                    </>
                  ) : upd.latest && isNewerVersion(upd.latest.version, upd.current_version) ? (
                    <div>
                      发现新版本 <span className="font-mono font-semibold">{fmtVer(upd.latest.version)}</span>
                      {upd.latest.unsigned ? '（无可信签名，已拒绝自动安装）' : ''}
                      {upd.latest.name ? ` ${upd.latest.name}` : ''}
                      {upd.latest.published_at ? `（${upd.latest.published_at.slice(0, 10)}）` : ''}
                    </div>
                  ) : upd.last_check_at > 0 ? (
                    <div>当前已是最新版本{upd.is_dev ? '（开发构建）' : ''}</div>
                  ) : (
                    <div>尚未检查新版本{upd.is_dev ? '（开发构建）' : ''}</div>
                  )}
                </div>
              </div>

              {/* Release notes */}
              {(upd.pending?.notes || upd.latest?.notes) && (
                <details className="rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25]">
                  <summary className="px-3.5 py-2 text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer select-none">
                    更新日志{upd.pending ? ` ${fmtVer(upd.pending.version)}` : upd.latest ? ` ${fmtVer(upd.latest.version)}` : ''}
                  </summary>
                  <pre className="px-3.5 pb-3.5 pt-1 text-[11px] leading-relaxed font-sans whitespace-pre-wrap text-[#4F5B76] dark:text-[#A3ADB9] max-h-56 overflow-y-auto">
                    {upd.pending?.notes || upd.latest?.notes}
                  </pre>
                </details>
              )}

              {/* Preferences */}
              <div className="flex flex-wrap items-center justify-between gap-4 pt-1">
                <label className="flex items-center gap-2 cursor-pointer select-none">
                  <input
                    type="checkbox"
                    checked={updEnabled ?? upd.enabled}
                    onChange={(e) => {
                      updPrefsDirty.current = true
                      setUpdEnabled(e.target.checked)
                    }}
                    className="h-4 w-4 rounded accent-[#5469D4] dark:accent-[#7A8CF0] cursor-pointer"
                  />
                  <span className="text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6]">自动更新</span>
                </label>
                <div className="flex items-center gap-2">
                  <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0">检查间隔</span>
                  <input
                    type="number"
                    min={5}
                    max={1440}
                    value={updInterval}
                    onChange={(e) => {
                      updPrefsDirty.current = true
                      setUpdInterval(e.target.value)
                    }}
                    className="w-20 h-8.5 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors"
                  />
                  <span className="text-xs text-[#697386] dark:text-[#768191]">分钟</span>
                  <button
                    type="button"
                    onClick={() => void handleUpdatePrefsSave()}
                    disabled={updBusy !== null || updEnabled === null}
                    className="h-8.5 px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                  >
                    <Save className="w-3.5 h-3.5" />
                    {updBusy === 'prefs' ? '保存中...' : '保存'}
                  </button>
                </div>
              </div>

              {/* Recent events */}
              {upd.events && upd.events.length > 0 && (
                <div className="pt-2 border-t border-[#E3E8EE] dark:border-[#262B34]">
                  <div className="text-[11px] font-medium text-[#697386] dark:text-[#768191] mb-2">最近更新事件</div>
                  <div className="space-y-1.5">
                    {upd.events.slice(0, 8).map((ev) => (
                      <div key={ev.id} className="flex items-center gap-2.5 text-[11px] text-[#4F5B76] dark:text-[#A3ADB9]">
                        <span className="font-mono shrink-0 text-[#697386] dark:text-[#768191] tabular-nums">{fmtTs(ev.ts)}</span>
                        <Badge tone={ev.kind === 'error' ? 'red' : ev.kind === 'pending' || ev.kind === 'install' ? 'amber' : 'neutral'}>
                          {UPDATE_KIND_LABEL[ev.kind] || ev.kind}
                        </Badge>
                        <span className="truncate font-mono">{ev.version ? `${fmtVer(ev.version)} ` : ''}{ev.detail}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </div>
          </section>
        )}

        {/* Node update status — Hub + Workers through one list */}
        {showNodesUpdateSection && (
          <section id="settings-nodes" style={sectionScrollStyle} className="stripe-card overflow-hidden">
            <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-4">
              <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">节点更新状态</h2>
              {hasLaggingNodes && (
                <button
                  type="button"
                  onClick={() => void handleRollNodes()}
                  disabled={updBusy !== null || anyNodeRolling}
                  className="h-8 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] inline-flex items-center gap-1.5 cursor-pointer hover:border-[#5469D4] dark:hover:border-[#7A8CF0] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] disabled:opacity-40 transition-colors"
                >
                  <RefreshCw className={`w-3.5 h-3.5 ${updBusy === 'roll' || anyNodeRolling ? 'animate-spin' : ''}`} />
                  同步节点版本
                </button>
              )}
            </div>
            <div className="divide-y divide-[#E3E8EE] dark:divide-[#262B34]">
              {nodes.map((n) => {
                const u = n.update
                const name = n.is_local ? '本机 (Hub)' : n.name || n.id
                const version = n.version || (n.is_local && upd ? upd.current_version : '')
                const stateLabel = nodeStateLabel(n)
                const stateTone: BadgeTone =
                  !n.online
                    ? 'neutral'
                    : u?.state === 'failed'
                      ? 'red'
                      : u?.state === 'deferred' || u?.state === 'released'
                        ? 'amber'
                        : u?.state && ['held', 'checking', 'downloading', 'ready', 'switching', 'draining', 'pending'].includes(u.state)
                          ? 'indigo'
                          : 'emerald'
                const capability = n.is_local
                  ? '本机更新器'
                  : !n.online
                    ? '—'
                    : u?.capable === false
                      ? '旧版本'
                      : u?.capable
                        ? '支持协调更新'
                        : '未知'
                const detail =
                  u?.detail ||
                  (!n.online
                    ? '离线'
                    : u && u.capable !== false && u.enabled === false
                      ? '节点本地已关闭自动更新'
                      : '')
                return (
                  <div key={n.id} className="px-5 py-3 flex flex-wrap items-center gap-x-4 gap-y-1.5">
                    <div className="min-w-0 flex items-center gap-2">
                      <span className="text-[13px] font-medium text-[#1A1F36] dark:text-[#F1F3F6] truncate">{name}</span>
                      <span className="font-mono text-[11px] text-[#697386] dark:text-[#768191]">{n.id}</span>
                    </div>
                    <div className="font-mono text-xs text-[#4F5B76] dark:text-[#A3ADB9] flex items-center gap-1.5 tabular-nums">
                      <span>{version ? (version.startsWith('v') ? version : `v${version}`) : '—'}</span>
                      {u?.target ? <span className="text-[#697386] dark:text-[#768191]">({u.target})</span> : null}
                    </div>
                    <Badge tone={stateTone} pulse={stateTone === 'indigo'}>
                      {stateLabel}
                    </Badge>
                    <span className="text-xs text-[#697386] dark:text-[#768191]">{capability}</span>
                    {detail && (
                      <span className="text-[11px] font-mono text-[#697386] dark:text-[#768191] truncate" title={detail}>
                        {detail}
                      </span>
                    )}
                  </div>
                )
              })}
            </div>
          </section>
        )}

        {/* Scheduler settings form */}
        <form id="settings-scheduler" style={sectionScrollStyle} onSubmit={handleSave} className="stripe-card overflow-hidden">
          <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-4">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">调度与资源预算</h2>
            {isDirty && <Badge tone="amber">未保存</Badge>}
          </div>

          {loading ? (
            <div className="p-5 text-xs text-[#697386] dark:text-[#768191]">加载配置中...</div>
          ) : (
            <div className="p-5 grid grid-cols-1 md:grid-cols-2 gap-5">
              {SETTING_FIELDS.map((f) => (
                <div key={f.key} className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    {f.label}
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={1}
                      required
                      value={values[f.key] ?? ''}
                      onChange={(e) => setValues({ ...values, [f.key]: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">{f.unit}</span>
                  </div>
                </div>
              ))}
            </div>
          )}

          <div className="px-5 py-3 bg-[#F7F8FA] dark:bg-[#1A1E25]/60 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end gap-4">
            <button
              type="submit"
              disabled={saving || loading || !isDirty}
              className="h-8.5 px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
            >
              <Save className="w-3.5 h-3.5" />
              {saving ? '保存中...' : '保存设置'}
            </button>
          </div>
        </form>

        {/* Context management */}
        <section id="settings-context" style={sectionScrollStyle} className="stripe-card overflow-hidden">
          <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-between gap-4">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">上下文管理</h2>
            {ctxDirty && <Badge tone="amber">未保存</Badge>}
          </div>

          {loading ? (
            <div className="p-5 text-xs text-[#697386] dark:text-[#768191]">加载配置中...</div>
          ) : (
            <div className="p-5 space-y-5">
              <div className="rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25] px-3.5 py-2.5 text-[11px] leading-relaxed text-[#4F5B76] dark:text-[#A3ADB9] space-y-1">
                <p>
                  所有字符预算均按<b>字符数（rune 估算）</b>计量，非精确 token；估算包含已投递的完整提示词载荷，并对身份、动态记忆/批次注入与提示词脚手架保留约 8K 字符余量。
                </p>
                <p>
                  <b>主动滚动</b>由「会话上下文预算」驱动：会话累计投递字符超过预算时，下一回合自动重建为滚动窗口会话。<b>AI 摘要</b>只在会话重建时检查：仅累计已读且已退出原文窗口的历史，达到「摘要触发阈值」后按批次尝试压缩；摘要失败时保留已有摘要并继续普通滚动重建。
                </p>
                <p>
                  AI 摘要会将待压缩历史发送给所选来源，产生额外开销且内容可能离开本机；未启用摘要时，窗口外历史对 Agent 不可见。<code>!reset</code> 会清空会话与摘要状态并忽略重置前的消息，但保留聊天记录。所有改动在<b>后续回合</b>生效。
                </p>
              </div>

              <div className="grid grid-cols-1 md:grid-cols-2 gap-5">
                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    会话上下文预算
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={0}
                      max={10000000}
                      value={ctxDraft.session_context_budget_chars ?? ''}
                      onChange={(e) => setCtxDraft({ ...ctxDraft, session_context_budget_chars: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">字符</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">默认 120000；0 关闭主动滚动，上限 10000000</p>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    重建历史字符预算
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={1}
                      max={1000000}
                      value={ctxDraft.session_rebuild_history_chars ?? ''}
                      onChange={(e) => setCtxDraft({ ...ctxDraft, session_rebuild_history_chars: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">字符</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">默认 8000，范围 1–1000000</p>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    重建历史条数上限
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={1}
                      max={10000}
                      value={ctxDraft.session_rebuild_history_msgs ?? ''}
                      onChange={(e) => setCtxDraft({ ...ctxDraft, session_rebuild_history_msgs: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">条</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">默认 20，范围 1–10000</p>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    摘要触发阈值
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={1}
                      max={1000000}
                      disabled={ctxDraft.session_summary_enabled !== '1'}
                      value={ctxDraft.session_summary_trigger_chars ?? ''}
                      onChange={(e) => setCtxDraft({ ...ctxDraft, session_summary_trigger_chars: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors disabled:opacity-40"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">字符</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">默认 4000，范围 1–1000000</p>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    摘要最大字符数
                  </label>
                  <div className="flex items-center gap-2">
                    <input
                      type="number"
                      min={1}
                      max={32000}
                      disabled={ctxDraft.session_summary_enabled !== '1'}
                      value={ctxDraft.session_summary_max_chars ?? ''}
                      onChange={(e) => setCtxDraft({ ...ctxDraft, session_summary_max_chars: e.target.value })}
                      className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 tabular-nums transition-colors disabled:opacity-40"
                    />
                    <span className="text-xs text-[#697386] dark:text-[#768191] shrink-0 w-8">字符</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">默认 2000，范围 1–32000</p>
                </div>

                <div className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                    摘要来源
                  </label>
                  <SelectField
                    value={summarySource}
                    onValueChange={(v) => setCtxDraft({ ...ctxDraft, session_summary_source: v })}
                    options={CONTEXT_SOURCE_OPTIONS}
                    disabled={ctxDraft.session_summary_enabled !== '1'}
                  />
                  <p className="text-[11px] text-[#697386] dark:text-[#768191]">缺省为服务商 API</p>
                </div>

                {summarySource === 'api' ? (
                  <>
                    <div className="space-y-1.5">
                      <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                        摘要服务商
                      </label>
                      <SelectField
                        value={ctxDraft.session_summary_provider ?? ''}
                        onValueChange={(v) => setCtxDraft({ ...ctxDraft, session_summary_provider: v })}
                        options={CONTEXT_PROVIDER_OPTIONS}
                        disabled={ctxDraft.session_summary_enabled !== '1'}
                      />
                      <p className="text-[11px] text-[#697386] dark:text-[#768191]">启用摘要时必选；凭据由该服务商运行时配置解析</p>
                    </div>

                    <div className="space-y-1.5">
                      <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                        摘要模型
                      </label>
                      <input
                        type="text"
                        maxLength={256}
                        disabled={ctxDraft.session_summary_enabled !== '1'}
                        placeholder="留空使用服务商默认模型"
                        value={ctxDraft.session_summary_model ?? ''}
                        onChange={(e) => setCtxDraft({ ...ctxDraft, session_summary_model: e.target.value })}
                        className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 transition-colors disabled:opacity-40"
                      />
                      <p className="text-[11px] text-[#697386] dark:text-[#768191]">最多 256 字符，禁止控制字符；留空 = 服务商默认模型</p>
                    </div>
                  </>
                ) : (
                  <>
                    <div className="space-y-1.5">
                      <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                        摘要节点
                      </label>
                      <SelectField
                        value={summaryNodeSel}
                        onValueChange={(v) => setCtxDraft({ ...ctxDraft, session_summary_node: v })}
                        options={summaryNodeOptions}
                        disabled={ctxDraft.session_summary_enabled !== '1'}
                      />
                      <p className="text-[11px] text-[#697386] dark:text-[#768191]">
                        {summaryNodeSel === 'thread'
                          ? '实际由各 Thread 绑定节点执行；仅在线且声明支持的节点可用'
                          : '历史将发送到所选节点上的运行时压缩'}
                      </p>
                    </div>

                    <div className="space-y-1.5">
                      <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                        摘要运行时
                      </label>
                      <SelectField
                        value={summaryRtId}
                        onValueChange={(v) => setCtxDraft({ ...ctxDraft, session_summary_runtime: v })}
                        options={summaryRuntimeOptions}
                        disabled={ctxDraft.session_summary_enabled !== '1'}
                      />
                      <p className="text-[11px] text-[#697386] dark:text-[#768191]">
                        {summaryNodeSel === 'thread'
                          ? '候选为在线节点声明支持的运行时；实际可用性由 Thread 绑定节点决定'
                          : '仅列出目标节点声明支持的运行时'}
                      </p>
                    </div>

                    <div className="space-y-1.5 md:col-span-2">
                      <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                        摘要模型
                      </label>
                      {summaryModelManual || ctxDraft.session_summary_enabled !== '1' ? (
                        <input
                          type="text"
                          maxLength={256}
                          disabled={ctxDraft.session_summary_enabled !== '1'}
                          placeholder="留空使用运行时默认模型"
                          value={ctxDraft.session_summary_model ?? ''}
                          onChange={(e) => setCtxDraft({ ...ctxDraft, session_summary_model: e.target.value })}
                          className="w-full h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#0D0F12] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 transition-colors disabled:opacity-40"
                        />
                      ) : (
                        <ComboboxField
                          value={ctxDraft.session_summary_model ?? ''}
                          onValueChange={(v) => setCtxDraft({ ...ctxDraft, session_summary_model: v })}
                          options={summaryModelOptions}
                          defaultOptionLabel="跟随默认"
                          defaultOptionMeta={summaryModels?.default_model}
                          loading={summaryModelsLoading}
                          loadingText="正在读取模型列表..."
                          placeholder="筛选模型..."
                          onSelectManual={() => setSummaryModelManual(true)}
                        />
                      )}
                      <p className="text-[11px] text-[#697386] dark:text-[#768191]">
                        最多 256 字符，禁止控制字符；留空 = 运行时默认模型
                      </p>
                      {summaryModelsNote && (
                        <p className="text-[11px] text-[#697386] dark:text-[#768191]">{summaryModelsNote}</p>
                      )}
                      {summaryModels?.error && (
                        <p className="text-[11px] text-rose-600 dark:text-rose-400 break-all">{summaryModels.error}</p>
                      )}
                    </div>
                  </>
                )}
              </div>

              <div className="pt-1 border-t border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap items-center justify-between gap-4">
                <div className="flex items-center gap-2.5">
                  <Switch
                    checked={ctxDraft.session_summary_enabled === '1'}
                    disabled={ctxSaving}
                    label="启用 AI 摘要压缩"
                    onCheckedChange={(next) =>
                      setCtxDraft({ ...ctxDraft, session_summary_enabled: next ? '1' : '0' })
                    }
                  />
                  <span className="text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6]">启用 AI 摘要压缩</span>
                </div>
                <button
                  type="button"
                  onClick={() => void handleCtxSave()}
                  disabled={ctxSaving || !ctxDirty}
                  className="h-8.5 px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                >
                  <Save className="w-3.5 h-3.5" />
                  {ctxSaving ? '保存中...' : '保存上下文设置'}
                </button>
              </div>

              {ctxError && (
                <div
                  role="alert"
                  className="rounded-md border border-rose-200/80 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 px-3.5 py-2 text-xs text-rose-700 dark:text-rose-300 flex items-center gap-2"
                >
                  <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
                  <span className="break-all">{ctxError}</span>
                </div>
              )}
            </div>
          )}
        </section>

        {/* Git commit co-author attribution */}
        <section id="settings-git" style={sectionScrollStyle} className="stripe-card overflow-hidden">
          <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34]">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">Git 提交署名</h2>
          </div>

          {loading ? (
            <div className="p-5 text-xs text-[#697386] dark:text-[#768191]">加载配置中...</div>
          ) : (
            <div className="p-5 space-y-3.5">
              <div className="flex items-start justify-between gap-4">
                <div className="space-y-1 min-w-0">
                  <div className="text-[13px] font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
                    将 Cordloom 添加为共同作者
                  </div>
                </div>
                <div className="flex items-center gap-2 shrink-0 pt-0.5">
                  {coAuthorSaving && (
                    <span className="text-[11px] text-[#697386] dark:text-[#768191]">保存中...</span>
                  )}
                  <Switch
                    checked={coAuthorEnabled}
                    disabled={coAuthorSaving}
                    label="将 Cordloom 添加为共同作者"
                    onCheckedChange={(next) => void handleCoAuthorToggle(next)}
                  />
                </div>
              </div>

              <div className="rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F3F5F8] dark:bg-[#1A1E25] px-3.5 py-2.5">
                <div className="text-[11px] text-[#697386] dark:text-[#768191] mb-1">固定署名</div>
                <code className="block font-mono text-xs text-[#1A1F36] dark:text-[#F1F3F6] break-all select-all">
                  {CO_AUTHOR_TRAILER}
                </code>
              </div>

              {(coAuthorError || settingsLoadError) && (
                <div
                  role="alert"
                  className="rounded-md border border-rose-200/80 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 px-3.5 py-2 text-xs text-rose-700 dark:text-rose-300 flex items-center gap-2"
                >
                  <AlertTriangle className="w-3.5 h-3.5 shrink-0" />
                  <span className="break-all">{coAuthorError || settingsLoadError}</span>
                </div>
              )}
            </div>
          )}
        </section>

        {/* Runtimes inventory */}
        <div id="settings-runtimes" style={sectionScrollStyle} className="stripe-card overflow-hidden">
          <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap items-center justify-between gap-3">
            <h2 className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">运行时可用性检测</h2>
            <div className="flex items-center gap-2">
              <div className="w-44">
                <SelectField value={selectedNodeId} onValueChange={setSelectedNodeId} options={nodeOptions} />
              </div>
              <button
                type="button"
                disabled={probingAll}
                onClick={() => void probeAllAvailable()}
                className="h-9 px-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#222730] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors shrink-0"
              >
                <RefreshCw className={`w-3.5 h-3.5 ${probingAll ? 'animate-spin text-[#5469D4] dark:text-[#7A8CF0]' : ''}`} />
                探测连通性
              </button>
            </div>
          </div>

          <div className="divide-y divide-[#E3E8EE] dark:divide-[#262B34]">
            {effectiveRuntimes.map((rt) => {
              const st = resolveRuntimeBadge(rt)
              const canProbe = rt.available && rt.id !== 'mock'
              const isProbing = probes[probeKey(rt.id)]?.status === 'probing'
              return (
                <div key={rt.id} className="px-5 py-3.5 space-y-1.5 hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25]/40 transition-colors">
                  <div className="grid grid-cols-[1fr_auto] sm:grid-cols-[1fr_56px_124px_64px] items-center gap-3">
                    <div className="min-w-0">
                      <div className="flex items-center gap-2 min-w-0">
                        <span className="text-[13px] font-medium text-[#1A1F36] dark:text-[#F1F3F6] truncate">
                          {rt.name}
                        </span>
                        <span className="font-mono text-xs text-[#697386] dark:text-[#768191] shrink-0">{rt.id}</span>
                      </div>
                      <div className="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11px] font-mono text-[#697386] dark:text-[#768191]">
                        <span className="truncate">{rt.command}</span>
                        {selectedNodeId === 'all' && rt.category === 'cli' && rt.available_nodes && rt.available_nodes.length > 0 && (
                          <span className="inline-flex flex-wrap items-center gap-1">
                            {rt.available_nodes.map((nid) => (
                              <span
                                key={nid}
                                className="px-1.5 h-4.5 inline-flex items-center rounded-[4px] bg-[#F3F5F8] dark:bg-[#1A1E25] border border-[#E3E8EE] dark:border-[#2C333F] text-[10px] font-sans leading-none text-[#4F5B76] dark:text-[#A3ADB9]"
                              >
                                {nodeNameById.get(nid) || nid}
                              </span>
                            ))}
                          </span>
                        )}
                      </div>
                    </div>

                    <div className="hidden sm:flex justify-end">
                      {rt.recommended ? <Badge tone="indigo">推荐</Badge> : null}
                    </div>

                    <div className="flex justify-end">
                      <Badge tone={st.tone} pulse={isProbing}>
                        {st.label}
                      </Badge>
                    </div>

                    <div className="hidden sm:flex justify-end">
                      {canProbe ? (
                        <button
                          type="button"
                          disabled={isProbing}
                          onClick={() => void probeOne(rt)}
                          className="h-7 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:border-[#5469D4] dark:hover:border-[#7A8CF0] hover:text-[#5469D4] dark:hover:text-[#A6B3F7] cursor-pointer disabled:opacity-40 transition-colors"
                        >
                          {isProbing ? '探测中' : '探测'}
                        </button>
                      ) : (
                        <span className="text-xs text-[#697386] dark:text-[#424B5C]">—</span>
                      )}
                    </div>
                  </div>

                  {st.detail && (
                    <div className="text-[11px] font-mono text-rose-600 dark:text-rose-400 break-all">
                      {st.detail}
                    </div>
                  )}
                </div>
              )
            })}
          </div>
        </div>
      </div>
    </div>
  )
}
