import { useEffect, useMemo, useState, type FormEvent } from 'react'
import { AlertTriangle, Cpu, RefreshCw, Save, Terminal } from 'lucide-react'
import { api } from '../api'
import { Badge, SelectField, type BadgeTone, type SelectOptionItem } from '../components/ui'
import type { NodeInfo, NodeLoad, OverviewResponse, RuntimeInfo, SettingsMap, ToastType } from '../types'

interface SettingsViewProps {
  runtimes: RuntimeInfo[]
  overview: OverviewResponse | null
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

export function SettingsView({ runtimes, overview, onRefresh, toast }: SettingsViewProps) {
  const [values, setValues] = useState<SettingsMap>({})
  const [initial, setInitial] = useState<SettingsMap>({})
  const [loading, setLoading] = useState(true)
  const [saving, setSaving] = useState(false)
  const [nodes, setNodes] = useState<NodeInfo[]>([])
  const [nodeLoads, setNodeLoads] = useState<Record<string, NodeLoad>>({})
  const [selectedNodeId, setSelectedNodeId] = useState<string>('all')
  const [nodeRuntimes, setNodeRuntimes] = useState<RuntimeInfo[] | null>(null)
  const [probes, setProbes] = useState<Record<string, ProbeState>>({})
  const [probingAll, setProbingAll] = useState(false)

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

  useEffect(() => {
    if (typeof api.nodes !== 'function') return
    let cancelled = false
    api
      .nodes()
      .then((list) => {
        if (!cancelled) setNodes(list)
      })
      .catch(() => {
        // ignore if nodes endpoint is unavailable
      })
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
