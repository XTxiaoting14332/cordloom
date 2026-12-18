import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import { AlertTriangle, Cpu, Download, RefreshCw, Save, Terminal } from 'lucide-react'
import { api } from '../api'
import { Badge, SelectField, type BadgeTone, type SelectOptionItem } from '../components/ui'
import type { NodeInfo, NodeLoad, OverviewResponse, RuntimeInfo, SettingsMap, ToastType, UpdateStatus } from '../types'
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
  const [values, setValues] = useState<SettingsMap>({})
  const [initial, setInitial] = useState<SettingsMap>({})
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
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
    api
      .settings()
      .then((res) => {
        setValues(res)
        setInitial(res)
      })
      .catch((err) => {
        toast(err instanceof Error ? err.message : '加载设置失败', 'err')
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
      toast('全局调度设置已保存', 'ok')
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存设置失败', 'err')
    } finally {
      setSaving(false)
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
      return { tone: 'indigo', label: '探测中...', dotColor: 'bg-[#635BFF]' }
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
      return { tone: 'indigo', label: '已配密钥', dotColor: 'bg-[#635BFF]' }
    }
    return { tone: 'neutral', label: '已安装', dotColor: 'bg-slate-400 dark:bg-slate-500' }
  }

  return (
    <div className="flex-1 overflow-y-auto">
      <div className="max-w-5xl mx-auto px-5 sm:px-8 py-8 space-y-7">
        <div>
          <h1 className="text-2xl font-semibold tracking-tight text-[#0A2540] dark:text-white">系统设置</h1>
          <p className="mt-1.5 text-xs text-[#697386] dark:text-slate-400">
            管理全局调度并发、超时预算，并检测各 CLI / API 运行时的真实连通性与鉴权状态。
          </p>
        </div>

        {/* Auth health alerts if any */}
        {authErrors.length > 0 && (
          <div className="rounded-2xl border border-rose-200 dark:border-rose-500/30 bg-rose-50/90 dark:bg-rose-500/10 p-4 space-y-2">
            <div className="flex items-center gap-2 text-xs font-semibold text-rose-700 dark:text-rose-300">
              <AlertTriangle className="w-4 h-4" />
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
          <section className="stripe-card overflow-hidden">
            <div className="px-6 py-4 border-b border-[#E3E8EE] dark:border-slate-800 flex items-center justify-between gap-4">
              <div className="flex items-center gap-2.5">
                <span className="h-7 w-7 rounded-lg bg-emerald-500/10 text-emerald-600 dark:text-emerald-400 flex items-center justify-center">
                  <Download className="w-4 h-4" />
                </span>
                <h2 className="text-sm font-semibold text-[#0A2540] dark:text-white">版本与更新</h2>
              </div>
              <div className="flex items-center gap-2">
                <button
                  type="button"
                  onClick={() => void handleUpdateCheck()}
                  disabled={updBusy !== null || upd.checking || upd.downloading}
                  className="h-8 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800 text-xs font-medium text-[#425466] dark:text-slate-300 inline-flex items-center gap-1.5 cursor-pointer hover:border-[#635BFF] disabled:opacity-40 transition-colors"
                >
                  <RefreshCw className={`w-3.5 h-3.5 ${upd.checking ? 'animate-spin' : ''}`} />
                  {upd.checking ? '检查中...' : '立即检查'}
                </button>
                {(upd.pending || upd.downloading) && (
                  <button
                    type="button"
                    onClick={() => void handleUpdateCancel()}
                    disabled={updBusy !== null}
                    className="h-8 px-3 rounded-lg border border-rose-200 dark:border-rose-500/30 bg-white dark:bg-slate-800 text-xs font-medium text-rose-600 dark:text-rose-300 inline-flex items-center gap-1.5 cursor-pointer hover:bg-rose-50 dark:hover:bg-rose-500/10 disabled:opacity-40 transition-colors"
                  >
                    {upd.downloading && !upd.pending ? '取消下载' : '取消待更新'}
                  </button>
                )}
              </div>
            </div>

            <div className="p-6 space-y-5">
              <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-slate-400 mb-1">当前版本</div>
                  <div className="text-sm font-mono font-semibold text-[#0A2540] dark:text-white">
                    {upd.is_dev ? 'dev' : fmtVer(upd.current_version)}
                  </div>
                  <div className="text-[10px] font-mono text-[#8792A2] dark:text-slate-500 mt-0.5 truncate" title={upd.commit}>
                    {upd.commit ? upd.commit.slice(0, 8) : ''} · {upd.build_date || '—'}
                  </div>
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-slate-400 mb-1">最新版本</div>
                  <div className="text-sm font-mono font-semibold text-[#0A2540] dark:text-white">
                    {upd.checking ? '检查中…' : upd.latest ? fmtVer(upd.latest.version) : '已是最新'}
                  </div>
                  {upd.latest?.unsigned && (
                    <div className="text-[10px] text-amber-600 dark:text-amber-400 mt-0.5">无可信签名，不会自动安装</div>
                  )}
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-slate-400 mb-1">运行平台 / 方式</div>
                  <div className="text-sm font-medium text-[#0A2540] dark:text-white">{upd.platform || '—'}</div>
                  <div className="text-[10px] text-[#8792A2] dark:text-slate-500 mt-0.5">{upd.run_mode || '—'}</div>
                </div>
                <div>
                  <div className="text-[11px] text-[#697386] dark:text-slate-400 mb-1">上次 / 下次检查</div>
                  <div className="text-xs text-[#425466] dark:text-slate-300">{fmtTs(upd.last_check_at)}</div>
                  <div className="text-[10px] text-[#8792A2] dark:text-slate-500 mt-0.5">{fmtTs(upd.next_check_at)}</div>
                </div>
              </div>

              {/* Status banner */}
              <div
                className={`rounded-xl border px-4 py-3 text-xs flex items-start gap-2 ${
                  upd.pending
                    ? 'border-amber-200 dark:border-amber-500/30 bg-amber-50/80 dark:bg-amber-500/10 text-amber-800 dark:text-amber-200'
                    : upd.last_error
                      ? 'border-rose-200 dark:border-rose-500/30 bg-rose-50/80 dark:bg-rose-500/10 text-rose-700 dark:text-rose-300'
                      : 'border-[#E3E8EE] dark:border-slate-800 bg-[#F6F9FC]/70 dark:bg-slate-900/40 text-[#425466] dark:text-slate-300'
                }`}
              >
                <AlertTriangle className={`w-3.5 h-3.5 mt-0.5 shrink-0 ${upd.pending || upd.last_error ? '' : 'invisible'}`} />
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
                        <div className="text-[11px] opacity-80 font-mono">
                          连续空闲 {upd.idle_for_sec ?? 0}s / 需 {upd.idle_window_sec}s
                          {upd.ready_to_switch ? ' — 空闲窗口已满足' : ''}
                        </div>
                      )}
                      <div className="text-[11px] opacity-80">原因：{upd.pending.reason || 'idle'} · 校验 SHA256 与发布签名后方可安装</div>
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
                      {upd.latest.unsigned ? '（无可信签名，不会自动安装）' : ''}
                      {upd.latest.name ? ` — ${upd.latest.name}` : ''}
                      {upd.latest.published_at ? `（发布于 ${upd.latest.published_at.slice(0, 10)}）` : ''}
                    </div>
                  ) : upd.last_check_at > 0 ? (
                    <div>当前已是最新版本{upd.is_dev ? '（开发构建不会自动更新）' : ''}。</div>
                  ) : (
                    <div>尚未检查新版本{upd.is_dev ? '（开发构建不会自动更新）' : ''}。</div>
                  )}
                </div>
              </div>

              {/* Release notes */}
              {(upd.pending?.notes || upd.latest?.notes) && (
                <details className="rounded-xl border border-[#E3E8EE] dark:border-slate-800 bg-[#F6F9FC]/60 dark:bg-slate-900/40">
                  <summary className="px-4 py-2.5 text-xs font-medium text-[#425466] dark:text-slate-300 cursor-pointer select-none">
                    更新日志{upd.pending ? ` — ${fmtVer(upd.pending.version)}` : upd.latest ? ` — ${fmtVer(upd.latest.version)}` : ''}
                  </summary>
                  <pre className="px-4 pb-4 pt-1 text-[11px] leading-relaxed font-sans whitespace-pre-wrap text-[#425466] dark:text-slate-400 max-h-56 overflow-y-auto">
                    {upd.pending?.notes || upd.latest?.notes}
                  </pre>
                </details>
              )}

              {/* Preferences */}
              <div className="grid grid-cols-1 md:grid-cols-2 gap-4 items-end">
                <label className="flex items-center gap-3 cursor-pointer select-none">
                  <input
                    type="checkbox"
                    checked={updEnabled ?? upd.enabled}
                    onChange={(e) => {
                      updPrefsDirty.current = true
                      setUpdEnabled(e.target.checked)
                    }}
                    className="h-4 w-4 rounded accent-[#635BFF] cursor-pointer"
                  />
                  <span className="text-xs font-medium text-[#425466] dark:text-slate-300">自动更新（检测到新版本后自动下载并在空闲时安装）</span>
                </label>
                <div className="flex items-center gap-2.5">
                  <span className="text-xs text-[#697386] dark:text-slate-400 shrink-0">检查间隔</span>
                  <input
                    type="number"
                    min={5}
                    max={1440}
                    value={updInterval}
                    onChange={(e) => {
                      updPrefsDirty.current = true
                      setUpdInterval(e.target.value)
                    }}
                    className="w-24 h-9 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-[#0F172A] text-[13px] font-mono text-[#0A2540] dark:text-slate-100 focus:outline-none focus:border-[#635BFF] focus:ring-3 focus:ring-[#635BFF]/15 tabular-nums transition-all"
                  />
                  <span className="text-xs text-[#697386] dark:text-slate-400">分钟（5–1440）</span>
                  <button
                    type="button"
                    onClick={() => void handleUpdatePrefsSave()}
                    disabled={updBusy !== null || updEnabled === null}
                    className="h-9 px-3.5 rounded-lg bg-[#635BFF] hover:bg-[#5851DF] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                  >
                    <Save className="w-3.5 h-3.5" />
                    {updBusy === 'prefs' ? '保存中...' : '保存'}
                  </button>
                </div>
              </div>
              <p className="text-[11px] text-[#697386] dark:text-slate-400 -mt-2">
                关闭自动更新后仍可手动检查；已下载的待安装版本会被取消，不会自动安装。仅安装官方 GitHub Stable Release，SHA256 与发布签名验证失败时拒绝安装。
              </p>

              {/* Recent events */}
              {upd.events && upd.events.length > 0 && (
                <div>
                  <div className="text-[11px] font-medium text-[#697386] dark:text-slate-400 mb-2">最近更新事件</div>
                  <div className="space-y-1">
                    {upd.events.slice(0, 8).map((ev) => (
                      <div key={ev.id} className="flex items-baseline gap-3 text-[11px] font-mono text-[#697386] dark:text-slate-400">
                        <span className="shrink-0">{fmtTs(ev.ts)}</span>
                        <Badge tone={ev.kind === 'error' ? 'red' : ev.kind === 'pending' || ev.kind === 'install' ? 'amber' : 'neutral'}>
                          {UPDATE_KIND_LABEL[ev.kind] || ev.kind}
                        </Badge>
                        <span className="truncate">{ev.version ? `${fmtVer(ev.version)} ` : ''}{ev.detail}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </div>
          </section>
        )}

        {/* Node update status — Hub + Workers through one list */}
        {nodes.length > 0 && nodes.some((n) => n.version || n.update) && (
          <section className="stripe-card overflow-hidden">
            <div className="px-6 py-4 border-b border-[#E3E8EE] dark:border-slate-800 flex items-center gap-2.5">
              <span className="h-7 w-7 rounded-lg bg-[#635BFF]/10 text-[#635BFF] dark:text-[#A5A0FF] flex items-center justify-center">
                <RefreshCw className="w-4 h-4" />
              </span>
              <h2 className="text-sm font-semibold text-[#0A2540] dark:text-white">节点更新状态</h2>
            </div>
            <div className="divide-y divide-[#E3E8EE] dark:divide-slate-800/80">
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
                  <div key={n.id} className="px-6 py-3.5 flex flex-wrap items-center gap-x-5 gap-y-1.5">
                    <div className="min-w-0 flex items-center gap-2">
                      <span className={`h-2 w-2 rounded-full shrink-0 ${n.online ? 'bg-emerald-500' : 'bg-slate-300 dark:bg-slate-600'}`} />
                      <span className="text-[13px] font-medium text-[#0A2540] dark:text-slate-100 truncate">{name}</span>
                      <span className="font-mono text-[10px] text-[#8792A2] dark:text-slate-500">{n.id}</span>
                    </div>
                    <div className="font-mono text-xs text-[#425466] dark:text-slate-300">
                      {version ? (version.startsWith('v') ? version : `v${version}`) : '—'}
                      {u?.target ? <span className="text-[#8792A2] dark:text-slate-500"> → {u.target}</span> : null}
                    </div>
                    <Badge tone={stateTone} dot={stateTone === 'indigo'}>
                      {stateLabel}
                    </Badge>
                    <span className="text-[11px] text-[#697386] dark:text-slate-400">{capability}</span>
                    {detail && (
                      <span className="text-[11px] font-mono text-[#8792A2] dark:text-slate-500 truncate" title={detail}>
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
        <form onSubmit={handleSave} className="stripe-card overflow-hidden">
          <div className="px-6 py-4 border-b border-[#E3E8EE] dark:border-slate-800 flex items-center justify-between gap-4">
            <div className="flex items-center gap-2.5">
              <span className="h-7 w-7 rounded-lg bg-[#635BFF]/10 text-[#635BFF] dark:text-[#A5A0FF] flex items-center justify-center">
                <Cpu className="w-4 h-4" />
              </span>
              <h2 className="text-sm font-semibold text-[#0A2540] dark:text-white">调度与资源预算</h2>
            </div>
            {isDirty && <Badge tone="amber" dot>有未保存更改</Badge>}
          </div>

          {loading ? (
            <div className="p-6 text-xs text-[#697386]">加载配置中...</div>
          ) : (
            <div className="p-6 grid grid-cols-1 md:grid-cols-2 gap-6">
              {SETTING_FIELDS.map((f) => (
                <div key={f.key} className="space-y-1.5">
                  <label className="block text-xs font-medium text-[#425466] dark:text-slate-300">
                    {f.label}
                  </label>
                  <div className="flex items-center gap-2.5">
                    <input
                      type="number"
                      min={1}
                      required
                      value={values[f.key] ?? ''}
                      onChange={(e) => setValues({ ...values, [f.key]: e.target.value })}
                      className="w-full h-9.5 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-[#0F172A] text-[13px] font-mono text-[#0A2540] dark:text-slate-100 shadow-[0_1px_1px_rgba(10,37,64,0.03)] focus:outline-none focus:border-[#635BFF] focus:ring-3 focus:ring-[#635BFF]/15 tabular-nums transition-all"
                    />
                    <span className="text-xs text-[#697386] dark:text-slate-400 shrink-0 w-8">{f.unit}</span>
                  </div>
                  <p className="text-[11px] text-[#697386] dark:text-slate-400">{f.desc}</p>
                </div>
              ))}
            </div>
          )}

          <div className="px-6 py-4 bg-[#F6F9FC]/80 dark:bg-slate-900/50 border-t border-[#E3E8EE] dark:border-slate-800 flex items-center justify-between gap-4">
            <span className="text-xs text-[#697386] dark:text-slate-400">修改后立即对新触发的回合生效，无需重启 daemon。</span>
            <button
              type="submit"
              disabled={saving || loading || !isDirty}
              className="h-9 px-4 rounded-lg bg-[#635BFF] hover:bg-[#5851DF] text-white text-xs font-medium shadow-[0_1px_2px_rgba(99,91,255,0.3)] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
            >
              <Save className="w-3.5 h-3.5" />
              {saving ? '保存中...' : '保存设置'}
            </button>
          </div>
        </form>

        {/* Runtimes inventory */}
        <div className="stripe-card overflow-hidden">
          <div className="px-6 py-4 border-b border-[#E3E8EE] dark:border-slate-800 flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-2.5">
              <span className="h-7 w-7 rounded-lg bg-[#635BFF]/10 text-[#635BFF] dark:text-[#A5A0FF] flex items-center justify-center">
                <Terminal className="w-4 h-4" />
              </span>
              <h2 className="text-sm font-semibold text-[#0A2540] dark:text-white">运行时可用性检测</h2>
            </div>
            <div className="flex items-center gap-2">
              <div className="w-44">
                <SelectField value={selectedNodeId} onValueChange={setSelectedNodeId} options={nodeOptions} />
              </div>
              <button
                type="button"
                disabled={probingAll}
                onClick={() => void probeAllAvailable()}
                className="h-9.5 px-3 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/80 text-xs font-medium text-[#425466] dark:text-slate-200 hover:bg-[#F6F9FC] dark:hover:bg-slate-800 hover:text-[#0A2540] dark:hover:text-white shadow-[0_1px_1px_rgba(10,37,64,0.03)] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors shrink-0"
              >
                <RefreshCw className={`w-3.5 h-3.5 ${probingAll ? 'animate-spin text-[#635BFF]' : ''}`} />
                探测连通性
              </button>
            </div>
          </div>

          <div className="divide-y divide-[#E3E8EE] dark:divide-slate-800/80">
            {effectiveRuntimes.map((rt) => {
              const st = resolveRuntimeBadge(rt)
              const canProbe = rt.available && rt.id !== 'mock'
              const isProbing = probes[probeKey(rt.id)]?.status === 'probing'
              return (
                <div key={rt.id} className="px-6 py-4 space-y-1.5 hover:bg-[#F6F9FC]/60 dark:hover:bg-slate-800/30 transition-colors">
                  <div className="grid grid-cols-[1fr_auto] sm:grid-cols-[1fr_64px_128px_68px] items-center gap-3">
                    <div className="flex items-center gap-3 min-w-0">
                      <span className={`h-2 w-2 rounded-full shrink-0 ${st.dotColor}`} />
                      <div className="min-w-0">
                        <div className="flex items-baseline gap-2.5 min-w-0">
                          <span className="text-[13px] font-semibold text-[#0A2540] dark:text-slate-100 truncate">
                            {rt.name}
                          </span>
                          <span className="font-mono text-xs text-[#697386] dark:text-slate-400 shrink-0">{rt.id}</span>
                        </div>
                        <div className="flex flex-wrap items-center gap-1.5 text-[11px] font-mono text-[#8792A2] dark:text-slate-500">
                          <span className="truncate">{rt.command}</span>
                          {selectedNodeId === 'all' && rt.category === 'cli' && rt.available_nodes && rt.available_nodes.length > 0 && (
                            <span className="inline-flex flex-wrap items-center gap-1">
                              {rt.available_nodes.map((nid) => (
                                <span
                                  key={nid}
                                  className="px-1.5 py-0.5 rounded bg-[#F6F9FC] dark:bg-slate-800 border border-[#E3E8EE] dark:border-slate-700 text-[10px] font-sans text-[#425466] dark:text-slate-300"
                                >
                                  {nodeNameById.get(nid) || nid}
                                </span>
                              ))}
                            </span>
                          )}
                        </div>
                      </div>
                    </div>

                    <div className="hidden sm:flex justify-end">
                      {rt.recommended ? <Badge tone="indigo">推荐</Badge> : null}
                    </div>

                    <div className="flex justify-end">
                      <Badge tone={st.tone} dot>
                        {st.label}
                      </Badge>
                    </div>

                    <div className="hidden sm:flex justify-end">
                      {canProbe ? (
                        <button
                          type="button"
                          disabled={isProbing}
                          onClick={() => void probeOne(rt)}
                          className="h-7 px-2.5 rounded-lg border border-[#D8DEE6] dark:border-slate-700 bg-white dark:bg-slate-800/70 text-[11px] font-medium text-[#425466] dark:text-slate-300 hover:border-[#635BFF]/40 hover:text-[#635BFF] dark:hover:text-[#A5A0FF] cursor-pointer disabled:opacity-40 transition-colors"
                        >
                          {isProbing ? '探测中' : '探测'}
                        </button>
                      ) : (
                        <span className="text-xs text-[#8792A2] dark:text-slate-600">-</span>
                      )}
                    </div>
                  </div>

                  {st.detail && (
                    <div className="pl-5 text-[11px] font-mono text-rose-600 dark:text-rose-400 break-all">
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
