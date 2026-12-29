import { useEffect, useMemo, useRef, useState, type ChangeEvent, type ClipboardEvent, type DragEvent, type FormEvent } from 'react'
import * as Dialog from '@radix-ui/react-dialog'
import { Bot, Plus, RefreshCw, Save, Search, Shield, Trash2, Upload, X } from 'lucide-react'
import { api } from '../api'
import { Badge, ComboboxField, ConfirmDialog, Drawer, SelectField, Switch, type SelectOptionItem } from '../components/ui'
import type { Agent, Channel, ModelListResult, NodeInfo, RuntimeInfo, ToastType } from '../types'
import { effortLabel, isAPIRuntime, modeLabel } from '../utils'

interface AgentsViewProps {
  agents: Agent[]
  channels: Channel[]
  runtimes: RuntimeInfo[]
  onRefresh: () => Promise<void>
  toast: (msg: string, type?: ToastType) => void
}

interface AgentDraft {
  id: string
  name: string
  role_prompt: string
  runtime: string
  model: string
  effort: string
  mode: 'plan' | 'accept-edits' | 'auto' | string
  api_base_url: string
  api_key: string
  api_key_set: boolean
  clear_api_key: boolean
  avatar_url: string
  enabled: boolean
}

function defaultRuntimeId(runtimes: RuntimeInfo[]): string {
  const rec = runtimes.find((r) => r.available && r.recommended) || runtimes.find((r) => r.available) || runtimes[0]
  return rec?.id || 'acp'
}

function emptyAgentDraft(runtimes: RuntimeInfo[]): AgentDraft {
  return {
    id: '',
    name: '',
    role_prompt: '',
    runtime: defaultRuntimeId(runtimes),
    model: '',
    effort: '',
    mode: 'plan',
    api_base_url: '',
    api_key: '',
    api_key_set: false,
    clear_api_key: false,
    avatar_url: '',
    enabled: true,
  }
}

function draftFromAgent(a: Agent): AgentDraft {
  return {
    id: a.id,
    name: a.name,
    role_prompt: a.role_prompt || '',
    runtime: a.runtime || 'acp',
    model: a.model || '',
    effort: a.effort || '',
    mode: a.mode || 'plan',
    api_base_url: a.api_base_url || '',
    api_key: '',
    api_key_set: Boolean(a.api_key_set),
    clear_api_key: false,
    avatar_url: a.avatar_url || '',
    enabled: a.enabled,
  }
}

function defaultAPIBasePlaceholder(rtId: string): string {
  if (rtId === 'openai') return 'https://api.openai.com/v1'
  if (rtId === 'anthropic') return 'https://api.anthropic.com'
  if (rtId === 'gemini') return 'https://generativelanguage.googleapis.com'
  return ''
}

function resolveEfforts(
  modelId: string,
  modelResult: ModelListResult | undefined,
): { efforts: string[]; defaultEffort: string } {
  if (!modelResult) return { efforts: [], defaultEffort: '' }
  const models = modelResult.models || []
  if (modelId) {
    const matched = models.find((m) => m.id === modelId)
    if (matched) {
      return {
        efforts: matched.efforts || [],
        defaultEffort: matched.default_effort || '',
      }
    }
    return {
      efforts: modelResult.default_efforts || [],
      defaultEffort: modelResult.default_effort || '',
    }
  }
  const defOpt = modelResult.default_model ? models.find((m) => m.id === modelResult.default_model) : undefined
  if (defOpt) {
    return {
      efforts: defOpt.efforts || [],
      defaultEffort: defOpt.default_effort || modelResult.default_effort || '',
    }
  }
  return {
    efforts: modelResult.default_efforts || [],
    defaultEffort: modelResult.default_effort || '',
  }
}

export function AgentsView({ agents, channels, runtimes, onRefresh, toast }: AgentsViewProps) {
  const [search, setSearch] = useState('')
  const [drawerOpen, setDrawerOpen] = useState(false)
  const [editingId, setEditingId] = useState<string | null>(null)
  const [draft, setDraft] = useState<AgentDraft>(() => emptyAgentDraft(runtimes))
  const [baseline, setBaseline] = useState('')

  const [customModelInput, setCustomModelInput] = useState(false)
  const [nodes, setNodes] = useState<NodeInfo[]>([])
  const [probeNodeId, setProbeNodeId] = useState<string>('all')
  const [nodeRuntimes, setNodeRuntimes] = useState<RuntimeInfo[] | null>(null)
  const [cliModelsCache, setCliModelsCache] = useState<Record<string, ModelListResult>>({})
  const [apiModelResult, setApiModelResult] = useState<ModelListResult | undefined>(undefined)
  const [modelsLoading, setModelsLoading] = useState(false)
  const [saving, setSaving] = useState(false)
  const [togglingId, setTogglingId] = useState('')
  const [uploadingAvatar, setUploadingAvatar] = useState(false)
  const [avatarDragOver, setAvatarDragOver] = useState(false)
  const avatarInputRef = useRef<HTMLInputElement | null>(null)

  const [confirmSimpleDelete, setConfirmSimpleDelete] = useState(false)
  const [reassignDialogOpen, setReassignDialogOpen] = useState(false)
  const [reassignTo, setReassignTo] = useState('')
  const [confirmDiscard, setConfirmDiscard] = useState(false)

  const editingAgent = useMemo(
    () => (editingId ? agents.find((a) => a.id === editingId) || null : null),
    [agents, editingId],
  )

  const filteredAgents = useMemo(() => {
    const q = search.trim().toLowerCase()
    if (!q) return agents
    return agents.filter((a) =>
      `${a.name} ${a.id} ${a.runtime} ${a.model} ${a.role_prompt}`.toLowerCase().includes(q),
    )
  }, [agents, search])

  const referencingChannels = useMemo(
    () => (editingAgent ? channels.filter((c) => c.default_agent_id === editingAgent.id) : []),
    [channels, editingAgent],
  )

  useEffect(() => {
    if (!drawerOpen || typeof api.nodes !== 'function') return
    let cancelled = false
    api
      .nodes()
      .then((list) => {
        if (!cancelled) setNodes(list)
      })
      .catch(() => {
        // ignore if nodes endpoint is unavailable
      })
    return () => {
      cancelled = true
    }
  }, [drawerOpen])

  useEffect(() => {
    if (!drawerOpen || typeof api.runtimes !== 'function') return
    let cancelled = false
    const targetNode = probeNodeId && probeNodeId !== 'all' ? probeNodeId : undefined
    api
      .runtimes(targetNode)
      .then((list) => {
        if (!cancelled && Array.isArray(list) && list.length > 0) {
          setNodeRuntimes(list)
        }
      })
      .catch(() => {
        // fall back to props.runtimes / selectedProbeNode.runtimes
      })
    return () => {
      cancelled = true
    }
  }, [drawerOpen, probeNodeId])

  async function probeModels(rtId: string, refresh: boolean, currentDraft: AgentDraft, nodeId = probeNodeId) {
    if (!rtId || rtId === 'mock') return
    const cacheKey = `${nodeId || 'all'}:${rtId}`
    setModelsLoading(true)
    try {
      if (isAPIRuntime(rtId)) {
        const res = await api.probeRuntimeModels(rtId, {
          api_base_url: currentDraft.api_base_url.trim(),
          api_key: currentDraft.api_key.trim(),
          agent_id: editingAgent?.id || undefined,
        })
        setApiModelResult(res)
      } else {
        const res =
          nodeId && nodeId !== 'all'
            ? await api.runtimeModels(rtId, refresh, nodeId)
            : await api.runtimeModels(rtId, refresh)
        setCliModelsCache((prev) => ({ ...prev, [cacheKey]: res }))
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : '获取模型列表失败'
      if (isAPIRuntime(rtId)) {
        setApiModelResult({ runtime: rtId, models: [], cached: false, error: msg })
      } else {
        setCliModelsCache((prev) => ({
          ...prev,
          [cacheKey]: { runtime: rtId, models: [], cached: false, error: msg },
        }))
      }
    } finally {
      setModelsLoading(false)
    }
  }

  const cliCacheKey = `${probeNodeId || 'all'}:${draft.runtime}`

  useEffect(() => {
    if (!drawerOpen || draft.runtime === 'mock') return
    if (isAPIRuntime(draft.runtime)) {
      if (draft.api_key.trim() || (draft.api_key_set && !draft.clear_api_key)) {
        void probeModels(draft.runtime, false, draft, probeNodeId)
      }
    } else if (!cliModelsCache[cliCacheKey]) {
      void probeModels(draft.runtime, false, draft, probeNodeId)
    }
  }, [drawerOpen, draft.runtime, editingId, probeNodeId])

  const activeModelResult = isAPIRuntime(draft.runtime) ? apiModelResult : cliModelsCache[cliCacheKey]
  const { efforts, defaultEffort } = useMemo(
    () => resolveEfforts(draft.model, activeModelResult),
    [draft.model, activeModelResult],
  )

  useEffect(() => {
    if (!activeModelResult) return
    if (efforts.length === 0 && draft.effort) {
      setDraft((d) => ({ ...d, effort: '' }))
    } else if (efforts.length > 0 && draft.effort && !efforts.includes(draft.effort)) {
      setDraft((d) => ({ ...d, effort: '' }))
    }
  }, [efforts, activeModelResult])

  const probeNodeOptions: SelectOptionItem[] = useMemo(() => {
    const items: SelectOptionItem[] = [
      {
        value: 'all',
        label: '全部在线节点',
        meta: '自动选择',
      },
    ]
    const seen = new Set<string>()
    for (const n of nodes) {
      seen.add(n.id)
      items.push({
        value: n.id,
        label: n.is_local ? '本机 (Hub)' : n.name || n.id,
        meta: n.is_local ? 'local' : n.id,
        badge: n.online ? undefined : '离线',
      })
    }
    if (!seen.has('local')) {
      items.push({
        value: 'local',
        label: '本机 (Hub)',
        meta: 'local',
      })
    }
    return items
  }, [nodes])

  const selectedProbeNode = useMemo(
    () => (probeNodeId && probeNodeId !== 'all' ? nodes.find((n) => n.id === probeNodeId) || null : null),
    [nodes, probeNodeId],
  )

  const effectiveRuntimes = nodeRuntimes ?? runtimes

  const runtimeOptions: SelectOptionItem[] = useMemo(() => {
    const selectedNodeLabel = selectedProbeNode
      ? selectedProbeNode.is_local
        ? '本机 (Hub)'
        : selectedProbeNode.name || selectedProbeNode.id
      : probeNodeId
    const cliGroupLabel = probeNodeId && probeNodeId !== 'all' ? `CLI · ${selectedNodeLabel}` : 'CLI 运行时'
    const groupLabel: Record<string, string> = {
      cli: cliGroupLabel,
      api: '直连 API',
      builtin: '内置',
    }
    const nodeNameById = new Map<string, string>()
    for (const n of nodes) {
      nodeNameById.set(n.id, n.is_local ? '本机' : n.name || n.id)
    }
    const mapped = effectiveRuntimes.map((r) => {
      let badge: string | undefined
      let meta = r.command
      let isAvailOnTarget = r.available
      if (r.category === 'cli' && probeNodeId && probeNodeId !== 'all') {
        if (selectedProbeNode && !selectedProbeNode.online) {
          badge = '节点离线'
          isAvailOnTarget = false
        } else if (nodeRuntimes !== null) {
          isAvailOnTarget = Boolean(r.available)
          badge = isAvailOnTarget ? undefined : r.unavailable_label || '未安装'
        } else if (selectedProbeNode?.runtimes) {
          isAvailOnTarget = selectedProbeNode.runtimes.includes(r.id)
          badge = isAvailOnTarget ? undefined : '未安装'
        } else if (r.available_nodes) {
          isAvailOnTarget = r.available_nodes.includes(probeNodeId)
          badge = isAvailOnTarget ? undefined : '未安装'
        } else {
          isAvailOnTarget = Boolean(r.available)
          badge = isAvailOnTarget ? undefined : r.unavailable_label || '未安装'
        }
      } else {
        badge = r.available ? undefined : r.unavailable_label || '未安装'
        if (r.category === 'cli' && r.available && r.available_nodes && r.available_nodes.length > 0 && nodes.length > 1) {
          const labels = r.available_nodes.map((id) => nodeNameById.get(id) || id)
          meta = `${r.command} · ${labels.join(', ')}`
        }
      }
      return {
        category: r.category,
        isAvailOnTarget,
        option: {
          value: r.id,
          label: r.name,
          meta,
          badge,
          group: groupLabel[r.category] || '其他',
        } satisfies SelectOptionItem,
      }
    })
    if (probeNodeId && probeNodeId !== 'all') {
      const cliAvail = mapped.filter((x) => x.category === 'cli' && x.isAvailOnTarget).map((x) => x.option)
      const cliUnavail = mapped.filter((x) => x.category === 'cli' && !x.isAvailOnTarget).map((x) => x.option)
      const nonCli = mapped.filter((x) => x.category !== 'cli').map((x) => x.option)
      return [...cliAvail, ...cliUnavail, ...nonCli]
    }
    return mapped.map((x) => x.option)
  }, [effectiveRuntimes, nodeRuntimes, nodes, probeNodeId, selectedProbeNode])

  const modelOptions = useMemo(
    () =>
      (activeModelResult?.models || []).map((m) => ({
        value: m.id,
        label: m.name,
        meta: m.id !== m.name ? m.id : undefined,
        badge: m.is_default ? '默认' : undefined,
      })),
    [activeModelResult],
  )

  const effortOptions: SelectOptionItem[] = useMemo(
    () => [
      {
        value: '',
        label: '跟随默认',
        meta: defaultEffort ? effortLabel(defaultEffort) : undefined,
      },
      ...efforts.map((lv) => ({
        value: lv,
        label: effortLabel(lv),
        badge: defaultEffort && lv === defaultEffort ? '默认' : undefined,
      })),
    ],
    [efforts, defaultEffort],
  )

  function openEdit(a: Agent) {
    const d = draftFromAgent(a)
    setEditingId(a.id)
    setDraft(d)
    setBaseline(JSON.stringify(d))
    setApiModelResult(undefined)
    setCustomModelInput(false)
    setDrawerOpen(true)
  }

  function openNew() {
    const d = emptyAgentDraft(runtimes)
    setEditingId(null)
    setDraft(d)
    setBaseline(JSON.stringify(d))
    setApiModelResult(undefined)
    setCustomModelInput(false)
    setDrawerOpen(true)
  }

  const isDirty = drawerOpen && JSON.stringify(draft) !== baseline

  function requestCloseDrawer(nextOpen: boolean) {
    if (nextOpen) {
      setDrawerOpen(true)
      return
    }
    if (isDirty) {
      setConfirmDiscard(true)
      return
    }
    setDrawerOpen(false)
  }

  function changeRuntime(rtId: string) {
    setDraft((prev) => ({ ...prev, runtime: rtId, model: '', effort: '' }))
    setApiModelResult(undefined)
    setCustomModelInput(false)
  }

  async function handleAvatarFile(file: File | null | undefined) {
    if (!file) return
    if (!file.type.startsWith('image/')) {
      toast('请选择 PNG / JPG / WebP / GIF 图片文件', 'err')
      return
    }
    if (file.size > 4 * 1024 * 1024) {
      toast('头像图片不能超过 4MB', 'err')
      return
    }
    setUploadingAvatar(true)
    try {
      const res = await api.uploadAvatar(file)
      setDraft((prev) => ({ ...prev, avatar_url: res.url }))
      toast('头像已上传', 'ok')
    } catch (err) {
      toast(err instanceof Error ? err.message : '上传头像失败', 'err')
    } finally {
      setUploadingAvatar(false)
    }
  }

  function handleAvatarInputChange(e: ChangeEvent<HTMLInputElement>) {
    const file = e.target.files?.[0]
    e.target.value = ''
    void handleAvatarFile(file)
  }

  function handleAvatarPaste(e: ClipboardEvent) {
    const items = e.clipboardData?.items
    if (!items) return
    for (const item of items) {
      if (item.type.startsWith('image/')) {
        e.preventDefault()
        const file = item.getAsFile()
        if (file) void handleAvatarFile(file)
        return
      }
    }
  }

  function handleAvatarDrop(e: DragEvent) {
    e.preventDefault()
    setAvatarDragOver(false)
    const file = e.dataTransfer?.files?.[0]
    if (file) void handleAvatarFile(file)
  }

  async function quickToggleEnabled(a: Agent, next: boolean) {
    setTogglingId(a.id)
    try {
      await api.updateAgent(a.id, { ...a, api_key: '', enabled: next })
      toast(next ? `已启用 ${a.name}` : `已停用 ${a.name}`, 'ok')
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '切换状态失败', 'err')
    } finally {
      setTogglingId('')
    }
  }

  async function handleSave(e: FormEvent) {
    e.preventDefault()
    if (!draft.name.trim() || !draft.role_prompt.trim()) {
      toast('请填写名称和角色职责', 'err')
      return
    }
    setSaving(true)
    try {
      const basePayload: Partial<Agent> & { clear_api_key?: boolean } = {
        name: draft.name.trim(),
        role_prompt: draft.role_prompt,
        runtime: draft.runtime,
        model: draft.runtime === 'mock' ? '' : draft.model.trim(),
        effort: draft.runtime === 'mock' ? '' : draft.effort,
        mode: draft.mode,
        api_base_url: isAPIRuntime(draft.runtime) ? draft.api_base_url.trim() : '',
        api_key: isAPIRuntime(draft.runtime) ? draft.api_key.trim() : '',
        avatar_url: draft.avatar_url.trim(),
        enabled: draft.enabled,
      }
      if (editingAgent) {
        basePayload.clear_api_key = draft.clear_api_key
        const updated = await api.updateAgent(editingAgent.id, basePayload)
        const nextDraft = draftFromAgent(updated)
        setDraft(nextDraft)
        setBaseline(JSON.stringify(nextDraft))
        toast('Agent 配置已保存', 'ok')
        await onRefresh()
      } else {
        if (draft.id.trim()) basePayload.id = draft.id.trim()
        const created = await api.createAgent(basePayload)
        toast('Agent 已创建', 'ok')
        await onRefresh()
        setEditingId(created.id)
        const nextDraft = draftFromAgent(created)
        setDraft(nextDraft)
        setBaseline(JSON.stringify(nextDraft))
      }
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  function openDeleteFlow() {
    if (!editingAgent) return
    if (referencingChannels.length > 0) {
      const other = agents.find((a) => a.id !== editingAgent.id)
      setReassignTo(other?.id || '')
      setReassignDialogOpen(true)
    } else {
      setConfirmSimpleDelete(true)
    }
  }

  async function confirmDeleteSimple() {
    if (!editingAgent) return
    setSaving(true)
    try {
      await api.deleteAgent(editingAgent.id)
      toast('Agent 已删除', 'ok')
      setConfirmSimpleDelete(false)
      setDrawerOpen(false)
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '删除失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  async function confirmDeleteWithReassign() {
    if (!editingAgent) return
    setSaving(true)
    try {
      await api.deleteAgent(editingAgent.id, { force: true, reassignTo })
      toast(reassignTo ? '已改绑频道并删除 Agent' : '已删除 Agent', 'ok')
      setReassignDialogOpen(false)
      setDrawerOpen(false)
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '删除失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  const reassignOptions: SelectOptionItem[] = useMemo(() => {
    const others = agents
      .filter((a) => a.id !== editingAgent?.id)
      .map((a) => ({ value: a.id, label: a.name, meta: `@${a.id}` }))
    return [...others, { value: '', label: '清空（仅删除该 Agent）' }]
  }, [agents, editingAgent])

  return (
    <div
      data-testid="agents-view"
      className="overflow-y-visible md:flex-1 md:min-h-0 md:overflow-y-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:flex-none [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible"
    >
      {/* Sticky Header */}
      <div
        data-testid="agents-sticky-header"
        className="app-sticky-bar border-b border-[#E3E8EE] dark:border-[#262B34]"
      >
        <div className="max-w-6xl mx-auto px-4 sm:px-8 py-2 sm:py-2.5 lg:py-3.5 flex flex-wrap sm:flex-nowrap items-center justify-between gap-2 sm:gap-4">
          <h1 className="order-1 text-base sm:text-xl font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0">
            Agent 名册
          </h1>
          <div className="order-3 sm:order-2 relative w-full sm:w-64 sm:ml-auto min-w-0">
            <Search className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="搜索 Agent、模型或运行时..."
              className="w-full h-8 sm:h-9 pl-8.5 pr-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 transition-colors"
            />
          </div>
          <button
            type="button"
            onClick={openNew}
            className="order-2 sm:order-3 h-8 sm:h-9 px-3 sm:px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer shrink-0 whitespace-nowrap transition-colors"
          >
            <Plus className="w-3.5 h-3.5" />
            新建 Agent
          </button>
        </div>
      </div>

      <div className="max-w-6xl mx-auto px-4 sm:px-8 py-5 sm:py-6 md:py-7 space-y-6">
        {/* Cards grid */}
        {filteredAgents.length === 0 ? (
          <div className="stripe-card border-dashed p-12 text-center">
            <div className="text-sm font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
              {agents.length === 0 ? '暂无 Agent' : '没有匹配的 Agent'}
            </div>
          </div>
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
            {filteredAgents.map((a) => {
              const rtObj = runtimes.find((r) => r.id === a.runtime)
              const boundCount = channels.filter((c) => c.default_agent_id === a.id).length
              return (
                <div
                  key={a.id}
                  onClick={() => openEdit(a)}
                  className={`group stripe-card stripe-card-hover p-4 cursor-pointer flex flex-col justify-between gap-3.5 ${
                    a.enabled ? '' : 'opacity-65 hover:opacity-100'
                  }`}
                >
                  <div className="space-y-3">
                    <div className="flex items-start justify-between gap-3">
                      <div className="flex items-center gap-2.5 min-w-0">
                        <div className="h-8 w-8 rounded-md border border-[#E3E8EE] dark:border-[#2C333F] bg-[#F3F5F8] dark:bg-[#1A1E25] flex items-center justify-center shrink-0 overflow-hidden text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                          {a.avatar_url ? (
                            <img src={a.avatar_url} alt={a.name} className="h-full w-full object-cover" />
                          ) : (
                            <span>{(a.name || a.id).slice(0, 1)}</span>
                          )}
                        </div>
                        <div className="min-w-0">
                          <div className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] truncate group-hover:text-[#5469D4] dark:group-hover:text-[#A6B3F7] transition-colors">
                            {a.name}
                          </div>
                          <div className="font-mono text-[11px] text-[#697386] dark:text-[#768191] truncate">@{a.id}</div>
                        </div>
                      </div>

                      <Switch
                        checked={a.enabled}
                        disabled={togglingId === a.id}
                        label={`切换 ${a.name} 启用状态`}
                        onCheckedChange={(next) => void quickToggleEnabled(a, next)}
                      />
                    </div>

                    <p className="text-xs text-[#4F5B76] dark:text-[#A3ADB9] line-clamp-2 leading-relaxed min-h-[2.4rem]">
                      {a.role_prompt}
                    </p>
                  </div>

                  <div className="space-y-2 pt-3 border-t border-[#E3E8EE] dark:border-[#262B34]">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <Badge tone={rtObj?.available === false ? 'amber' : 'indigo'}>
                        {rtObj?.name || a.runtime}
                      </Badge>
                      <Badge tone={a.mode === 'auto' ? 'sky' : a.mode === 'accept-edits' ? 'emerald' : 'neutral'}>
                        <Shield className="w-2.5 h-2.5" />
                        {modeLabel(a.mode)}
                      </Badge>
                      {boundCount > 0 && <Badge>{boundCount} 个默认频道</Badge>}
                    </div>

                    <div className="flex items-center justify-between gap-2 text-[11px] font-mono text-[#697386] dark:text-[#768191]">
                      <span className="truncate">{a.model || '跟随运行时默认模型'}</span>
                      {a.effort && <span className="shrink-0">{a.effort}</span>}
                    </div>
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </div>

      {/* Right Slide-over Drawer */}
      <Drawer
        open={drawerOpen}
        onOpenChange={requestCloseDrawer}
        title={editingAgent ? `编辑 · ${editingAgent.name}` : '新建 Agent'}
        headerActions={
          editingAgent && (
            <button
              type="button"
              onClick={openDeleteFlow}
              title="删除 Agent"
              className="h-8 w-8 rounded-md border border-rose-200 dark:border-rose-500/30 text-rose-600 dark:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 inline-flex items-center justify-center cursor-pointer transition-colors"
            >
              <Trash2 className="w-3.5 h-3.5" />
            </button>
          )
        }
      >
        <form onSubmit={handleSave} className="space-y-4">
          <div className="flex items-center justify-between rounded-md border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25] px-4 py-2.5">
            <div className="text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6]">启用状态</div>
            <Switch checked={draft.enabled} onCheckedChange={(next) => setDraft({ ...draft, enabled: next })} />
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
            <div>
              <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                名称 <span className="text-rose-500">*</span>
              </label>
              <input
                type="text"
                required
                value={draft.name}
                onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                placeholder="例如：架构规划者"
                className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
              />
            </div>
            <div>
              <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">ID</label>
              <input
                type="text"
                disabled={Boolean(editingAgent)}
                value={draft.id}
                onChange={(e) => setDraft({ ...draft, id: e.target.value })}
                placeholder="留空自动生成"
                className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] disabled:opacity-50 focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
              />
            </div>
          </div>

          <div className="grid grid-cols-1 sm:grid-cols-[1fr_1.5fr] gap-4">
            <div>
              <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">探测机器</label>
              <SelectField value={probeNodeId} onValueChange={setProbeNodeId} options={probeNodeOptions} />
            </div>
            <div>
              <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">执行运行时</label>
              <SelectField value={draft.runtime} onValueChange={changeRuntime} options={runtimeOptions} />
            </div>
          </div>

          {isAPIRuntime(draft.runtime) && (
            <div className="rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 p-4 space-y-3">
              <div className="flex items-center justify-between">
                <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">直连接口凭据</span>
                <button
                  type="button"
                  disabled={modelsLoading}
                  onClick={() => void probeModels(draft.runtime, true, draft)}
                  className="text-xs font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline inline-flex items-center gap-1 cursor-pointer disabled:opacity-50"
                >
                  <RefreshCw className={`w-3 h-3 ${modelsLoading ? 'animate-spin' : ''}`} />
                  拉取模型
                </button>
              </div>
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                <div>
                  <label className="block text-xs text-[#697386] dark:text-[#A3ADB9] mb-1">接口地址</label>
                  <input
                    type="text"
                    value={draft.api_base_url}
                    onChange={(e) => setDraft({ ...draft, api_base_url: e.target.value })}
                    placeholder={defaultAPIBasePlaceholder(draft.runtime)}
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
                <div>
                  <div className="flex items-center justify-between mb-1">
                    <label className="text-xs text-[#697386] dark:text-[#A3ADB9]">API Key</label>
                    {editingAgent && draft.api_key_set && !draft.clear_api_key && (
                      <button
                        type="button"
                        onClick={() => setDraft({ ...draft, api_key: '', clear_api_key: true })}
                        className="text-[11px] text-rose-600 dark:text-rose-400 hover:underline cursor-pointer"
                      >
                        清空已保存密钥
                      </button>
                    )}
                  </div>
                  <input
                    type="password"
                    value={draft.api_key}
                    onChange={(e) => setDraft({ ...draft, api_key: e.target.value, clear_api_key: false })}
                    placeholder={
                      draft.clear_api_key
                        ? '将在保存后清空'
                        : draft.api_key_set
                          ? '已保存密钥（留空保持不变）'
                          : '输入密钥'
                    }
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
              </div>
            </div>
          )}

          {draft.runtime !== 'mock' && (
            <div className="grid grid-cols-1 sm:grid-cols-[1.5fr_1fr] gap-4">
              <div className={efforts.length === 0 ? 'sm:col-span-2' : ''}>
                <div className="flex items-center justify-between mb-1.5">
                  <label className="text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">模型</label>
                  <div className="flex items-center gap-3">
                    {customModelInput && (
                      <button
                        type="button"
                        onClick={() => setCustomModelInput(false)}
                        className="text-[11px] font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline cursor-pointer"
                      >
                        返回列表
                      </button>
                    )}
                    <button
                      type="button"
                      disabled={modelsLoading}
                      onClick={() => void probeModels(draft.runtime, true, draft)}
                      className="text-[11px] font-medium text-[#5469D4] dark:text-[#A6B3F7] hover:underline inline-flex items-center gap-1 cursor-pointer disabled:opacity-50"
                    >
                      <RefreshCw className={`w-3 h-3 ${modelsLoading ? 'animate-spin' : ''}`} />
                      刷新
                    </button>
                  </div>
                </div>

                {customModelInput ? (
                  <input
                    type="text"
                    value={draft.model}
                    onChange={(e) => setDraft({ ...draft, model: e.target.value })}
                    placeholder="输入模型 ID（留空跟随默认）"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                ) : (
                  <ComboboxField
                    value={draft.model}
                    onValueChange={(v) => setDraft({ ...draft, model: v })}
                    options={modelOptions}
                    defaultOptionLabel="跟随默认"
                    defaultOptionMeta={activeModelResult?.default_model}
                    loading={modelsLoading}
                    loadingText="正在读取模型列表..."
                    placeholder="筛选模型..."
                    onSelectManual={() => setCustomModelInput(true)}
                  />
                )}
                {activeModelResult?.error && (
                  <div className="mt-1.5 text-[11px] text-rose-600 dark:text-rose-400">{activeModelResult.error}</div>
                )}
              </div>

              {efforts.length > 0 && (
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">思考强度</label>
                  <SelectField
                    value={draft.effort}
                    onValueChange={(v) => setDraft({ ...draft, effort: v })}
                    options={effortOptions}
                  />
                </div>
              )}
            </div>
          )}

          <div>
            <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">权限模式</label>
            <div className="grid grid-cols-3 rounded-xl border border-[#E3E8EE] dark:border-[#323946]/80 p-1 bg-[#F7F8FA] dark:bg-[#1A1E25]">
              {(['plan', 'accept-edits', 'auto'] as const).map((m) => {
                const active = draft.mode === m
                return (
                  <button
                    key={m}
                    type="button"
                    onClick={() => setDraft({ ...draft, mode: m })}
                    className={`h-8 rounded-lg text-xs font-medium transition-all cursor-pointer ${
                      active
                        ? 'bg-white dark:bg-[#14171C] text-[#4356B8] dark:text-[#A6B3F7] shadow-xs'
                        : 'text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
                    }`}
                  >
                    {modeLabel(m)}
                  </button>
                )
              })}
            </div>
            {runtimes.find((r) => r.id === draft.runtime)?.mode_hint && (
              <div className="mt-1.5 text-[11px] text-[#697386] dark:text-[#768191]">
                {runtimes.find((r) => r.id === draft.runtime)?.mode_hint}
              </div>
            )}
          </div>

          <div>
            <div className="flex items-center justify-between mb-1.5">
              <label className="text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">
                角色职责 <span className="text-rose-500">*</span>
              </label>
              <span
                className={`font-mono text-[11px] tabular-nums ${
                  draft.role_prompt.length > 500 ? 'text-amber-600 dark:text-amber-400 font-semibold' : 'text-[#697386]'
                }`}
              >
                {draft.role_prompt.length}/500
              </span>
            </div>
            <textarea
              required
              rows={5}
              value={draft.role_prompt}
              onChange={(e) => setDraft({ ...draft, role_prompt: e.target.value })}
              placeholder="定义该 Agent 的专长、工作流程、约束和回复风格..."
              className="w-full p-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
            />
          </div>

          <div>
            <div className="flex items-center justify-between mb-1.5">
              <label className="text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9]">头像（可选）</label>
              {draft.avatar_url && (
                <button
                  type="button"
                  onClick={() => setDraft({ ...draft, avatar_url: '' })}
                  className="text-[11px] text-rose-600 dark:text-rose-400 hover:underline cursor-pointer"
                >
                  清除头像
                </button>
              )}
            </div>

            <div
              onPaste={handleAvatarPaste}
              onDragOver={(e) => {
                e.preventDefault()
                setAvatarDragOver(true)
              }}
              onDragLeave={() => setAvatarDragOver(false)}
              onDrop={handleAvatarDrop}
              className={`rounded-xl border p-3.5 transition-all space-y-3 ${
                avatarDragOver
                  ? 'border-[#5469D4] bg-[#5469D4]/[0.06] dark:bg-[#5469D4]/15'
                  : 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/70 dark:bg-[#1A1E25]/50'
              }`}
            >
              <div className="flex items-center gap-3.5">
                <div className="h-11 w-11 rounded-md border border-[#E3E8EE] dark:border-[#2C333F] bg-white dark:bg-[#0D0F12] flex items-center justify-center shrink-0 overflow-hidden">
                  {draft.avatar_url ? (
                    <img src={draft.avatar_url} alt={draft.name || 'avatar'} className="h-full w-full object-cover" />
                  ) : (
                    <Bot className="w-5 h-5 text-[#697386] dark:text-[#768191]" />
                  )}
                </div>

                <div className="flex-1 min-w-0 space-y-1.5">
                  <div className="flex flex-wrap items-center gap-2">
                    <input
                      ref={avatarInputRef}
                      type="file"
                      accept="image/png,image/jpeg,image/webp,image/gif"
                      onChange={handleAvatarInputChange}
                      className="hidden"
                    />
                    <button
                      type="button"
                      disabled={uploadingAvatar}
                      onClick={() => avatarInputRef.current?.click()}
                      className="h-8 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6] hover:border-[#5469D4]/50 hover:text-[#5469D4] dark:hover:text-[#A6B3F7] inline-flex items-center gap-1.5  cursor-pointer disabled:opacity-50 transition-colors"
                    >
                      <Upload className="w-3.5 h-3.5" />
                      {uploadingAvatar ? '上传中...' : '上传图片'}
                    </button>
                    <span className="text-[11px] text-[#697386] dark:text-[#A3ADB9]">
                      支持拖拽图片，或在下方输入框直接 Ctrl+V 粘贴截图
                    </span>
                  </div>
                </div>
              </div>

              <input
                type="text"
                value={draft.avatar_url}
                onChange={(e) => setDraft({ ...draft, avatar_url: e.target.value })}
                placeholder="输入图片 URL（https://...），或直接粘贴剪贴板图片"
                className="w-full h-9 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
              />

              {draft.avatar_url.startsWith('/avatars/') && (
                <p className="text-[11px] text-[#697386] dark:text-[#A3ADB9]">
                  已保存到本地服务端，WebUI 立即生效；Discord 端如需显示本地头像，需配置可公网访问的 <code className="font-mono">webui_public_url</code>（或改填公网图片 URL）。
                </p>
              )}
            </div>
          </div>

          <div className="pt-4 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end">
            <button
              type="submit"
              disabled={saving}
              className="h-9.5 px-4 rounded-lg bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium  inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
            >
              <Save className="w-3.5 h-3.5" />
              {saving ? '保存中...' : editingAgent ? '保存更改' : '创建 Agent'}
            </button>
          </div>
        </form>
      </Drawer>

      <ConfirmDialog
        open={confirmSimpleDelete}
        onOpenChange={setConfirmSimpleDelete}
        title="删除 Agent"
        description={`确定要删除「${editingAgent?.name}」(@${editingAgent?.id}) 吗？此操作不可撤销。`}
        confirmText="确认删除"
        danger
        busy={saving}
        onConfirm={confirmDeleteSimple}
      />

      <Dialog.Root open={reassignDialogOpen} onOpenChange={setReassignDialogOpen}>
        <Dialog.Portal>
          <Dialog.Overlay className="fixed inset-0 z-[60] bg-[#1A1F36]/35 dark:bg-black/65" />
          <Dialog.Content className="fixed left-1/2 top-1/2 z-[60] w-[min(92vw,460px)] -translate-x-1/2 -translate-y-1/2 rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] p-6 shadow-[0_16px_48px_rgba(16,24,40,0.18)] focus:outline-none">
            <div className="flex items-center justify-between gap-3">
              <Dialog.Title className="text-[15px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
                删除 Agent（{editingAgent?.name}）
              </Dialog.Title>
              <Dialog.Close asChild>
                <button
                  type="button"
                  aria-label="关闭"
                  className="rounded-lg p-1 text-[#697386] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] cursor-pointer"
                >
                  <X className="w-4 h-4" />
                </button>
              </Dialog.Close>
            </div>
            <Dialog.Description className="mt-2 text-xs text-[#4F5B76] dark:text-[#A3ADB9]">
              当前被以下频道设为默认响应角色：
              <strong className="text-[#1A1F36] dark:text-[#F1F3F6] ml-1">
                {referencingChannels.map((c) => c.name || c.discord_channel_id).join('、')}
              </strong>
            </Dialog.Description>
            <div className="mt-4">
              <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">将这些频道改绑到</label>
              <SelectField value={reassignTo} onValueChange={setReassignTo} options={reassignOptions} />
            </div>
            <div className="mt-6 pt-4 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end gap-2.5">
              <Dialog.Close asChild>
                <button
                  type="button"
                  disabled={saving}
                  className="h-9 px-3.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#F1F3F6] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] cursor-pointer"
                >
                  取消
                </button>
              </Dialog.Close>
              <button
                type="button"
                disabled={saving}
                onClick={confirmDeleteWithReassign}
                className="h-9 px-4 rounded-lg bg-rose-600 text-white text-xs font-medium hover:bg-rose-500 cursor-pointer disabled:opacity-50"
              >
                {saving ? '处理中...' : '确认删除并改绑'}
              </button>
            </div>
          </Dialog.Content>
        </Dialog.Portal>
      </Dialog.Root>

      <ConfirmDialog
        open={confirmDiscard}
        onOpenChange={setConfirmDiscard}
        title="放弃未保存的更改？"
        description="当前表单中有尚未保存的修改，关闭抽屉将会丢失这些改动。"
        confirmText="放弃更改"
        danger
        onConfirm={() => {
          setConfirmDiscard(false)
          setDrawerOpen(false)
        }}
      />
    </div>
  )
}
