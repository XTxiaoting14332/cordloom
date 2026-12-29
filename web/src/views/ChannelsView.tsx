import { useCallback, useEffect, useMemo, useState, type FormEvent } from 'react'
import * as Tabs from '@radix-ui/react-tabs'
import { AlertCircle, Bot, CheckCircle2, Folder, FolderGit2, GitBranch, ListChecks, Plus, RefreshCw, RotateCcw, Save, Search, Server, ShieldCheck, Terminal, Trash2 } from 'lucide-react'
import { api } from '../api'
import { Badge, ConfirmDialog, Drawer, SelectField, Switch, type BadgeTone } from '../components/ui'
import type { Agent, Channel, NodeInfo, ToastType, VerifyTask, WorkspaceInspectResult } from '../types'

interface ChannelsViewProps {
  channels: Channel[]
  agents: Agent[]
  onRefresh: () => Promise<void>
  toast: (msg: string, type?: ToastType) => void
}

interface ChannelDraft {
  name: string
  discord_channel_id: string
  default_agent_id: string
  node_id: string
  repo_path: string
  repo_url: string
  auto_push_branch: boolean
  local_worktree_enabled: boolean
  turn_budget: number
  setup_cmd: string
  copy_files: string
  channel_prompt: string
  verify_tasks: VerifyTask[]
  verify_max_concurrent: number
}

function emptyVerifyTask(): VerifyTask {
  return { name: '', command: '', enabled: true, timeout_sec: 0, trigger: 'handoff', required: false, max_concurrent: 0 }
}

function normalizeVerifyTasks(tasks: VerifyTask[] | undefined): VerifyTask[] {
  return (tasks || []).map((t) => ({
    name: (t.name || '').trim(),
    command: (t.command || '').trim(),
    enabled: Boolean(t.enabled),
    timeout_sec: Number(t.timeout_sec) || 0,
    trigger: t.trigger === 'always' ? 'always' : 'handoff',
    required: Boolean(t.required),
    max_concurrent: Number(t.max_concurrent) || 0,
  }))
}

function emptyDraft(agents: Agent[]): ChannelDraft {
  return {
    name: '',
    discord_channel_id: '',
    default_agent_id: agents[0]?.id || '',
    node_id: 'local',
    repo_path: '',
    repo_url: '',
    auto_push_branch: false,
    local_worktree_enabled: false,
    turn_budget: 0,
    setup_cmd: '',
    copy_files: '',
    channel_prompt: '',
    verify_tasks: [],
    verify_max_concurrent: 0,
  }
}

function draftFromChannel(ch: Channel): ChannelDraft {
  return {
    name: ch.name || '',
    discord_channel_id: ch.discord_channel_id || '',
    default_agent_id: ch.default_agent_id || '',
    node_id: ch.node_id || 'local',
    repo_path: ch.repo_path || '',
    repo_url: ch.repo_url || '',
    auto_push_branch: Boolean(ch.auto_push_branch),
    local_worktree_enabled: Boolean(ch.local_worktree_enabled),
    turn_budget: ch.turn_budget || 0,
    setup_cmd: ch.setup_cmd || '',
    copy_files: ch.copy_files || '',
    channel_prompt: ch.channel_prompt || '',
    verify_tasks: normalizeVerifyTasks(ch.verify_tasks),
    verify_max_concurrent: ch.verify_max_concurrent || 0,
  }
}

function workspaceModeBadge(mode?: string): { label: string; tone: BadgeTone } | null {
  switch (mode) {
    case 'local':
      return { label: '本地路径', tone: 'neutral' }
    case 'remote':
      return { label: '远程仓库', tone: 'indigo' }
    case 'empty':
      return { label: '空工作区', tone: 'neutral' }
    default:
      return null
  }
}

export function ChannelsView({ channels, agents, onRefresh, toast }: ChannelsViewProps) {
  const [search, setSearch] = useState('')
  const [drawerOpen, setDrawerOpen] = useState(false)
  const [editingId, setEditingId] = useState<string | null>(null)
  const [draft, setDraft] = useState<ChannelDraft>(() => emptyDraft(agents))
  const [baseline, setBaseline] = useState<string>('')
  const [subTab, setSubTab] = useState<'config' | 'memory'>('config')

  const [memoryContent, setMemoryContent] = useState('')
  const [memoryBaseline, setMemoryBaseline] = useState('')
  const [memoryLimit, setMemoryLimit] = useState(4096)
  const [memoryLoading, setMemoryLoading] = useState(false)

  const [saving, setSaving] = useState(false)
  const [confirmDelete, setConfirmDelete] = useState(false)
  const [confirmWebhook, setConfirmWebhook] = useState(false)
  const [confirmDiscard, setConfirmDiscard] = useState(false)
  const [pathInspect, setPathInspect] = useState<WorkspaceInspectResult | null>(null)
  const [pathInspecting, setPathInspecting] = useState(false)
  const [nodes, setNodes] = useState<NodeInfo[]>([])
  const [nodesLoading, setNodesLoading] = useState(false)

  const refreshNodes = useCallback(async () => {
    setNodesLoading(true)
    try {
      const list = await api.nodes()
      setNodes(list)
    } catch {
      // keep existing list if fetch fails
    } finally {
      setNodesLoading(false)
    }
  }, [])

  useEffect(() => {
    void refreshNodes()
  }, [refreshNodes])

  const editingChannel = useMemo(
    () => (editingId ? channels.find((c) => c.id === editingId) || null : null),
    [channels, editingId],
  )

  const filteredChannels = useMemo(() => {
    const q = search.trim().toLowerCase()
    if (!q) return channels
    return channels.filter((c) =>
      `${c.name} ${c.discord_channel_id} ${c.node_id || 'local'} ${c.repo_path} ${c.repo_url}`.toLowerCase().includes(q),
    )
  }, [channels, search])

  const agentOptions = useMemo(
    () =>
      agents.map((a) => ({
        value: a.id,
        label: a.name,
        meta: `@${a.id}`,
        badge: a.enabled ? undefined : '已停用',
      })),
    [agents],
  )

  const nodeMap = useMemo(() => {
    const m = new Map<string, NodeInfo>()
    for (const n of nodes) m.set(n.id, n)
    return m
  }, [nodes])

  const missingAgentRuntimes = useMemo(() => {
    const targetNodeId = (draft.node_id || 'local').trim()
    const info = nodeMap.get(targetNodeId)
    if (!info || !info.online || !info.runtimes) return []
    const installed = new Set(info.runtimes)
    const cliRuntimes = new Set(['acp', 'codex', 'claude', 'devin', 'opencode', 'kimi', 'pi'])
    const missing: Array<{ agentName: string; runtime: string; isDefault: boolean }> = []
    for (const ag of agents) {
      if (!ag.enabled) continue
      if (!cliRuntimes.has(ag.runtime)) continue
      if (!installed.has(ag.runtime)) {
        missing.push({
          agentName: ag.name || ag.id,
          runtime: ag.runtime,
          isDefault: ag.id === draft.default_agent_id,
        })
      }
    }
    return missing
  }, [draft.node_id, draft.default_agent_id, nodeMap, agents])

  const nodeOptions = useMemo(() => {
    const opts: Array<{ value: string; label: string; meta?: string; badge?: string }> = []
    const seen = new Set<string>()
    for (const n of nodes) {
      seen.add(n.id)
      opts.push({
        value: n.id,
        label: n.is_local ? `${n.name || '本机 (Hub)'}` : `${n.name || n.id}`,
        meta: n.is_local ? 'local' : `${n.id}${n.hostname ? ` · ${n.hostname}` : ''}`,
        badge: n.online ? '在线' : '离线',
      })
    }
    if (!seen.has('local')) {
      seen.add('local')
      opts.unshift({ value: 'local', label: '本机 (Hub)', meta: 'local', badge: '在线' })
    }
    const cur = (draft.node_id || 'local').trim()
    if (cur && !seen.has(cur)) {
      opts.push({ value: cur, label: cur, meta: cur, badge: '离线' })
    }
    return opts
  }, [nodes, draft.node_id])

  useEffect(() => {
    if (drawerOpen && editingChannel && subTab === 'memory') {
      setMemoryLoading(true)
      api
        .channelMemory(editingChannel.id)
        .then((res) => {
          const content = res.content || ''
          setMemoryContent(content)
          setMemoryBaseline(content)
          setMemoryLimit(res.prompt_limit || 4096)
        })
        .catch((err) => {
          toast(err instanceof Error ? err.message : '读取频道记忆失败', 'err')
        })
        .finally(() => setMemoryLoading(false))
    }
  }, [drawerOpen, editingChannel?.id, subTab, toast])

  useEffect(() => {
    if (!drawerOpen || subTab !== 'config') return
    const trimmed = draft.repo_path.trim()
    if (!trimmed) {
      setPathInspect(null)
      setPathInspecting(false)
      return
    }
    let cancelled = false
    setPathInspecting(true)
    const timer = window.setTimeout(() => {
      api
        .inspectWorkspacePath(trimmed, draft.node_id || 'local', draft.local_worktree_enabled)
        .then((res) => {
          if (!cancelled) setPathInspect(res)
        })
        .catch(() => {
          if (!cancelled) setPathInspect(null)
        })
        .finally(() => {
          if (!cancelled) setPathInspecting(false)
        })
    }, 280)
    return () => {
      cancelled = true
      window.clearTimeout(timer)
    }
  }, [drawerOpen, subTab, draft.repo_path, draft.node_id, draft.local_worktree_enabled])

  function openEdit(ch: Channel) {
    const d = draftFromChannel(ch)
    setEditingId(ch.id)
    setDraft(d)
    setBaseline(JSON.stringify(d))
    setSubTab('config')
    setDrawerOpen(true)
    void refreshNodes()
  }

  function openNew() {
    const d = emptyDraft(agents)
    setEditingId(null)
    setDraft(d)
    setBaseline(JSON.stringify(d))
    setSubTab('config')
    setDrawerOpen(true)
    void refreshNodes()
  }

  const isDirty = useMemo(() => {
    if (!drawerOpen) return false
    if (subTab === 'memory' && editingChannel) return memoryContent !== memoryBaseline
    return JSON.stringify(draft) !== baseline
  }, [drawerOpen, subTab, editingChannel, memoryContent, memoryBaseline, draft, baseline])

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

  async function handleSave(e: FormEvent) {
    e.preventDefault()
    if (!draft.discord_channel_id.trim()) {
      toast('请填写 Discord 频道 ID', 'err')
      return
    }
    if (!draft.default_agent_id) {
      toast('请选择默认响应 Agent', 'err')
      return
    }
    setSaving(true)
    try {
      const payload = {
        name: draft.name.trim(),
        discord_channel_id: draft.discord_channel_id.trim(),
        default_agent_id: draft.default_agent_id,
        node_id: draft.node_id.trim() || 'local',
        repo_path: draft.repo_path.trim(),
        repo_url: draft.repo_url.trim(),
        auto_push_branch: draft.auto_push_branch,
        local_worktree_enabled: Boolean(draft.local_worktree_enabled),
        turn_budget: Number(draft.turn_budget) || 0,
        setup_cmd: draft.setup_cmd.trim(),
        copy_files: draft.copy_files.trim(),
        channel_prompt: draft.channel_prompt,
        verify_tasks: normalizeVerifyTasks(draft.verify_tasks).filter((t) => t.name || t.command),
        verify_max_concurrent: Number(draft.verify_max_concurrent) || 0,
      }
      if (editingChannel) {
        const updated = await api.updateChannel(editingChannel.id, payload)
        const nextDraft = draftFromChannel(updated)
        setDraft(nextDraft)
        setBaseline(JSON.stringify(nextDraft))
        toast('频道配置已保存', 'ok')
        await onRefresh()
      } else {
        const created = await api.createChannel(payload)
        toast('频道已创建', 'ok')
        await onRefresh()
        setEditingId(created.id)
        const nextDraft = draftFromChannel(created)
        setDraft(nextDraft)
        setBaseline(JSON.stringify(nextDraft))
      }
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  async function handleDelete() {
    if (!editingChannel) return
    setSaving(true)
    try {
      await api.deleteChannel(editingChannel.id)
      toast('频道已删除', 'ok')
      setConfirmDelete(false)
      setDrawerOpen(false)
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '删除失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  async function handleResetWebhook() {
    if (!editingChannel) return
    setSaving(true)
    try {
      await api.resetWebhook(editingChannel.id)
      toast('Webhook 缓存已清空，下次发送消息时自动重建', 'ok')
      setConfirmWebhook(false)
      await onRefresh()
    } catch (err) {
      toast(err instanceof Error ? err.message : '重置失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  async function handleSaveMemory() {
    if (!editingChannel) return
    setSaving(true)
    try {
      await api.saveChannelMemory(editingChannel.id, memoryContent)
      setMemoryBaseline(memoryContent)
      toast('频道记忆已保存', 'ok')
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存记忆失败', 'err')
    } finally {
      setSaving(false)
    }
  }

  return (
    <div
      data-testid="channels-view"
      className="overflow-y-visible md:flex-1 md:min-h-0 md:overflow-y-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:flex-none [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible"
    >
      {/* Sticky Header + Toolbar */}
      <div
        data-testid="channels-sticky-header"
        className="app-sticky-bar border-b border-[#E3E8EE] dark:border-[#262B34]"
      >
        <div className="max-w-6xl mx-auto px-4 sm:px-8 py-2 sm:py-2.5 lg:py-3.5 flex flex-wrap sm:flex-nowrap items-center justify-between gap-2 sm:gap-4">
          <h1 className="order-1 text-base sm:text-xl font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0">
            频道绑定
          </h1>
          <div className="order-3 sm:order-2 relative w-full sm:w-64 sm:ml-auto min-w-0">
            <Search className="w-3.5 h-3.5 text-[#697386] dark:text-[#768191] absolute left-3 top-1/2 -translate-y-1/2 pointer-events-none" />
            <input
              type="text"
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder="搜索频道名称或仓库..."
              className="w-full h-8 sm:h-9 pl-8.5 pr-3 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] dark:focus:border-[#7A8CF0] focus:ring-2 focus:ring-[#5469D4]/15 transition-colors"
            />
          </div>
          <button
            type="button"
            onClick={openNew}
            className="order-2 sm:order-3 h-8 sm:h-9 px-3 sm:px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer shrink-0 whitespace-nowrap transition-colors"
          >
            <Plus className="w-3.5 h-3.5" />
            绑定频道
          </button>
        </div>
      </div>

      <div className="max-w-6xl mx-auto px-4 sm:px-8 py-5 sm:py-6 md:py-7 space-y-6">
        {/* Execution Nodes Bar */}
        <div className="stripe-card px-4 py-2.5 flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2 min-w-0">
            <span className="text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] inline-flex items-center gap-1.5 mr-1 leading-none">
              <Server className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0]" />
              执行节点
            </span>
            {nodes.length === 0 ? (
              <span className="text-xs text-[#697386] dark:text-[#768191]">本机 (local)</span>
            ) : (
              nodes.map((n) => (
                <span
                  key={n.id}
                  title={`${n.hostname || n.id} ${n.os}/${n.arch}${n.runtimes?.length ? ` | Runtimes: ${n.runtimes.join(', ')}` : ''}`}
                  className={`inline-flex items-center gap-1.5 h-6 px-2 rounded-[5px] border text-[11px] leading-none ${
                    n.online
                      ? 'border-[#E3E8EE] dark:border-[#2C333F] bg-[#F3F5F8] dark:bg-[#1A1E25] text-[#1A1F36] dark:text-[#F1F3F6]'
                      : 'border-rose-200 dark:border-rose-500/30 bg-rose-50 dark:bg-rose-500/10 text-rose-700 dark:text-rose-300'
                  }`}
                >
                  <span className="font-medium">{n.is_local ? '本机 (Hub)' : n.name || n.id}</span>
                  <span className="font-mono text-[10px] text-[#697386] dark:text-[#768191]">
                    {n.is_local ? 'local' : n.id}
                  </span>
                  {!n.online && <span className="text-[10px]">离线</span>}
                </span>
              ))
            )}
          </div>
          <button
            type="button"
            onClick={() => void refreshNodes()}
            disabled={nodesLoading}
            title="刷新节点在线状态"
            className="h-7 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F3F5F8] dark:hover:bg-[#222730] inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-50 transition-colors"
          >
            <RefreshCw className={`w-3 h-3 ${nodesLoading ? 'animate-spin' : ''}`} />
            刷新节点
          </button>
        </div>

        {/* Grid of channel cards */}
        {filteredChannels.length === 0 ? (
          <div className="stripe-card border-dashed p-12 text-center">
            <div className="text-sm font-medium text-[#1A1F36] dark:text-[#F1F3F6]">
              {channels.length === 0 ? '尚未绑定任何 Discord 频道' : '没有匹配的频道'}
            </div>
          </div>
        ) : (
          <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-4">
            {filteredChannels.map((ch) => {
              const ag = agents.find((a) => a.id === ch.default_agent_id)
              const wsBadge = workspaceModeBadge(ch.workspace_mode)
              const chNodeId = ch.node_id || 'local'
              const nodeInfo = nodeMap.get(chNodeId)
              const nodeOnline = chNodeId === 'local' ? true : Boolean(nodeInfo?.online)
              const nodeLabel = chNodeId === 'local' ? '本机 (local)' : nodeInfo?.name ? `${nodeInfo.name} (${chNodeId})` : chNodeId
              return (
                <div
                  key={ch.id}
                  onClick={() => openEdit(ch)}
                  className="group stripe-card stripe-card-hover p-5 cursor-pointer flex flex-col justify-between gap-4"
                >
                  <div className="space-y-3.5">
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <div className="text-sm font-semibold text-[#1A1F36] dark:text-white truncate group-hover:text-[#5469D4] dark:group-hover:text-[#A6B3F7] transition-colors">
                          # {ch.name || ch.discord_channel_id}
                        </div>
                        <div className="mt-0.5 font-mono text-[11px] text-[#697386] dark:text-[#A3ADB9] truncate">
                          ID: {ch.discord_channel_id}
                        </div>
                      </div>
                      <div className="flex items-center gap-1.5 shrink-0">
                        {wsBadge && (
                          <Badge tone={wsBadge.tone} title={ch.workspace_note || undefined}>
                            {wsBadge.label}
                          </Badge>
                        )}
                      </div>
                    </div>

                    <div className="space-y-2 text-xs text-[#4F5B76] dark:text-[#A3ADB9]">
                      <div className="flex items-center gap-2 min-w-0">
                        {ch.workspace_mode === 'remote' ? (
                          <FolderGit2 className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                        ) : (
                          <Folder className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                        )}
                        <span className="font-mono text-[11px] truncate">
                          {ch.repo_path || ch.repo_url || '未绑定仓库（空工作区）'}
                        </span>
                      </div>
                      <div className="flex items-center gap-2 min-w-0">
                        <Bot className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                        <span className="truncate">
                          默认角色：<span className="text-[#1A1F36] dark:text-[#F1F3F6] font-medium">{ag?.name || ch.default_agent_id}</span>
                        </span>
                      </div>
                      <div className="flex items-center gap-2 min-w-0">
                        <Server className="w-3.5 h-3.5 text-[#697386] shrink-0" />
                        <span className="truncate inline-flex items-center gap-1.5">
                          执行节点：
                          <span className={`font-medium truncate ${nodeOnline ? 'text-[#1A1F36] dark:text-[#F1F3F6]' : 'text-rose-600 dark:text-rose-400'}`}>
                            {nodeLabel}{nodeOnline ? '' : '（离线）'}
                          </span>
                        </span>
                      </div>
                    </div>
                  </div>

                  <div className="pt-3.5 border-t border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap items-center justify-between gap-2 text-[11px] text-[#697386] dark:text-[#A3ADB9]">
                    <div className="flex items-center gap-1.5">
                      {ch.local_worktree_enabled && <Badge tone="sky">托管隔离</Badge>}
                      {ch.auto_push_branch && !ch.local_worktree_enabled && <Badge tone="emerald">自动推送</Badge>}
                      {ch.setup_cmd && (
                        <Badge tone="indigo">
                          <Terminal className="w-2.5 h-2.5" />
                          Setup Hook
                        </Badge>
                      )}
                      {ch.copy_files && <Badge>同步配置</Badge>}
                      {(() => {
                        const vt = (ch.verify_tasks || []).filter((t) => t.enabled).length
                        return vt > 0 ? <Badge tone="sky">验证×{vt}</Badge> : null
                      })()}
                      {!ch.local_worktree_enabled && !ch.auto_push_branch && !ch.setup_cmd && !ch.copy_files && !(ch.verify_tasks || []).some((t) => t.enabled) && <span>无预热钩子</span>}
                    </div>
                    <span className="font-mono tabular-nums">
                      预算 {ch.turn_budget > 0 ? `${ch.turn_budget} 轮` : '全局默认'}
                    </span>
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
        title={editingChannel ? `# ${editingChannel.name || editingChannel.discord_channel_id}` : '绑定新频道'}
        headerActions={
          editingChannel && (
            <div className="flex items-center gap-1.5">
              <button
                type="button"
                onClick={() => setConfirmWebhook(true)}
                title="清空 Webhook 缓存"
                className="h-8 px-2.5 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#1A1E25]/80 text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] inline-flex items-center gap-1.5 cursor-pointer transition-colors"
              >
                <RotateCcw className="w-3 h-3" />
                <span className="hidden sm:inline">重置 Webhook</span>
              </button>
              <button
                type="button"
                onClick={() => setConfirmDelete(true)}
                title="删除频道"
                className="h-8 w-8 rounded-lg border border-rose-200 dark:border-rose-500/30 text-rose-600 dark:text-rose-400 hover:bg-rose-50 dark:hover:bg-rose-500/10 inline-flex items-center justify-center cursor-pointer transition-colors"
              >
                <Trash2 className="w-3.5 h-3.5" />
              </button>
            </div>
          )
        }
      >
        <Tabs.Root value={editingChannel ? subTab : 'config'} onValueChange={(v) => setSubTab(v as 'config' | 'memory')}>
          {editingChannel && (
            <Tabs.List className="inline-flex items-center gap-1 p-1 rounded-xl bg-[#F7F8FA] dark:bg-[#1A1E25]/70 border border-[#E3E8EE] dark:border-[#323946]/80 mb-5">
              <Tabs.Trigger
                value="config"
                className="px-3.5 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer transition-all"
              >
                基础配置
              </Tabs.Trigger>
              <Tabs.Trigger
                value="memory"
                className="px-3.5 py-1.5 rounded-lg text-xs font-medium text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] data-[state=active]:bg-white dark:data-[state=active]:bg-[#111827] data-[state=active]:text-[#4356B8] dark:data-[state=active]:text-[#A6B3F7] data-[state=active]:shadow-xs cursor-pointer transition-all"
              >
                频道记忆 (MEMORY.md)
              </Tabs.Trigger>
            </Tabs.List>
          )}

          <Tabs.Content value="config" className="focus:outline-none">
            <form onSubmit={handleSave} className="space-y-4">
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">频道名称</label>
                  <input
                    type="text"
                    value={draft.name}
                    onChange={(e) => setDraft({ ...draft, name: e.target.value })}
                    placeholder="例如：核心后端"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                    Discord 频道 ID <span className="text-rose-500">*</span>
                  </label>
                  <input
                    type="text"
                    required
                    value={draft.discord_channel_id}
                    onChange={(e) => setDraft({ ...draft, discord_channel_id: e.target.value })}
                    placeholder="18-20 位数字 ID"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
              </div>

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                    默认响应 Agent <span className="text-rose-500">*</span>
                  </label>
                  <SelectField
                    value={draft.default_agent_id}
                    onValueChange={(v) => setDraft({ ...draft, default_agent_id: v })}
                    options={agentOptions}
                    placeholder="选择默认 Agent"
                  />
                </div>
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                    执行节点（机器）
                  </label>
                  <SelectField
                    value={draft.node_id || 'local'}
                    onValueChange={(v) => setDraft({ ...draft, node_id: v || 'local' })}
                    options={nodeOptions}
                    placeholder="选择执行节点"
                  />
                </div>
              </div>

              {missingAgentRuntimes.length > 0 && (
                <div className="rounded-xl border border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 px-3.5 py-2.5 text-xs text-amber-800 dark:text-amber-200 flex items-start gap-2.5">
                  <AlertCircle className="w-4 h-4 shrink-0 mt-0.5 text-amber-600 dark:text-amber-400" />
                  <div className="min-w-0 leading-relaxed">
                    <span className="font-semibold">节点 Runtime 兼容性提醒：</span>
                    节点 <span className="font-mono">{draft.node_id || 'local'}</span> 未检测到以下已启用 Agent 所需的 CLI：
                    {missingAgentRuntimes
                      .map((m) => `${m.agentName}${m.isDefault ? '(默认)' : ''}[${m.runtime}]`)
                      .join('、')}
                    。在此频道触发这些角色时将执行失败。
                  </div>
                </div>
              )}

              <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">本地仓库 / 目录路径</label>
                  <input
                    type="text"
                    value={draft.repo_path}
                    onChange={(e) => setDraft({ ...draft, repo_path: e.target.value })}
                    placeholder="/path/to/repo"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">远程仓库地址</label>
                  <input
                    type="text"
                    value={draft.repo_url}
                    onChange={(e) => setDraft({ ...draft, repo_url: e.target.value })}
                    placeholder="https://github.com/owner/repo"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
              </div>

              {draft.repo_path.trim() && (
                <div
                  className={`rounded-xl border px-3.5 py-2.5 text-xs flex items-start gap-2.5 ${
                    pathInspecting
                      ? 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25]/50 text-[#697386] dark:text-[#A3ADB9]'
                      : pathInspect?.mode === 'worktree'
                        ? 'border-indigo-200/80 dark:border-indigo-500/30 bg-indigo-50/60 dark:bg-indigo-500/10 text-indigo-800 dark:text-indigo-200'
                        : pathInspect?.mode === 'dir'
                          ? 'border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 text-amber-800 dark:text-amber-200'
                          : pathInspect?.mode === 'invalid' || pathInspect?.mode === 'unsupported'
                            ? 'border-rose-200/80 dark:border-rose-500/30 bg-rose-50/70 dark:bg-rose-500/10 text-rose-700 dark:text-rose-300'
                            : 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA] dark:bg-[#1A1E25]/50 text-[#697386] dark:text-[#A3ADB9]'
                  }`}
                >
                  {pathInspect?.mode === 'worktree' ? (
                    <CheckCircle2 className="w-4 h-4 shrink-0 mt-0.5 text-indigo-600 dark:text-indigo-400" />
                  ) : pathInspect?.mode === 'dir' ? (
                    <Folder className="w-4 h-4 shrink-0 mt-0.5 text-amber-600 dark:text-amber-400" />
                  ) : (
                    <AlertCircle className="w-4 h-4 shrink-0 mt-0.5" />
                  )}
                  <div className="min-w-0 leading-relaxed">
                    {pathInspecting ? (
                      <span>正在检测本地路径模式...</span>
                    ) : pathInspect ? (
                      <>
                        <span className="font-semibold mr-1.5">
                          {pathInspect.mode === 'worktree'
                            ? pathInspect.can_local_worktree && pathInspect.local_worktree_enabled
                              ? '托管本地工作树模式'
                              : 'Git 工作树模式'
                            : pathInspect.mode === 'dir'
                              ? '本地目录直连模式'
                              : pathInspect.mode === 'offline'
                                ? '节点离线（暂跳过校验）'
                                : pathInspect.mode === 'unsupported'
                                  ? '节点不支持托管隔离'
                                  : '路径无效'}
                        </span>
                        <span className="opacity-90">{pathInspect.reason}</span>
                      </>
                    ) : (
                      <span>将在保存时校验本地路径。</span>
                    )}
                  </div>
                </div>
              )}

              <div className="rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 p-4 space-y-4">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6] inline-flex items-center gap-1.5">
                    <GitBranch className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0]" />
                    工作区环境与预算
                  </span>
                  <label
                    className={`inline-flex items-center gap-2 text-xs select-none ${
                      draft.local_worktree_enabled
                        ? 'text-[#94A3B8] dark:text-[#64748B] cursor-not-allowed'
                        : 'text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer'
                    }`}
                  >
                    <input
                      type="checkbox"
                      checked={draft.auto_push_branch}
                      disabled={draft.local_worktree_enabled}
                      onChange={(e) => setDraft({ ...draft, auto_push_branch: e.target.checked })}
                      className="rounded border-[#CBD5E1] accent-[#5469D4] disabled:cursor-not-allowed"
                    />
                    <span>自动推送分支</span>
                  </label>
                </div>

                {/* Local managed worktree isolation toggle */}
                <div className="rounded-lg border border-[#E3E8EE] dark:border-[#323946]/80 bg-white dark:bg-[#14171C] p-3.5 space-y-2.5">
                  <div className="flex items-start justify-between gap-3">
                    <div className="min-w-0 space-y-0.5">
                      <div className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6] inline-flex items-center gap-1.5">
                        <ShieldCheck className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0] shrink-0" />
                        <span>启用本地托管工作树隔离</span>
                        <Badge tone={draft.local_worktree_enabled ? 'sky' : 'neutral'}>
                          {draft.local_worktree_enabled ? '托管隔离' : '普通目录直连'}
                        </Badge>
                      </div>
                      <p className="text-[11px] leading-relaxed text-[#697386] dark:text-[#768191]">
                        默认关闭，仅对普通本地目录和尚无提交的空仓库生效（已有提交的仓库默认使用独立工作树）。
                      </p>
                    </div>
                    <Switch
                      checked={draft.local_worktree_enabled}
                      onCheckedChange={(next) => setDraft({ ...draft, local_worktree_enabled: next })}
                      label="启用本地托管工作树隔离"
                    />
                  </div>

                  <div className="grid grid-cols-1 sm:grid-cols-2 gap-2 pt-1 text-[11px] leading-relaxed">
                    <div
                      className={`rounded-md border px-2.5 py-2 ${
                        !draft.local_worktree_enabled
                          ? 'border-[#5469D4]/30 bg-[#5469D4]/[0.05] text-[#1A1F36] dark:border-[#7A8CF0]/35 dark:bg-[#7A8CF0]/[0.1] dark:text-[#F1F3F6]'
                          : 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/70 dark:bg-[#1A1E25]/40 text-[#697386] dark:text-[#768191]'
                      }`}
                    >
                      <div className="font-medium mb-0.5">普通目录直连（默认）</div>
                      <div>直接在原目录中读写文件，修改立即生效。</div>
                    </div>
                    <div
                      className={`rounded-md border px-2.5 py-2 ${
                        draft.local_worktree_enabled
                          ? 'border-sky-300/80 bg-sky-50/70 text-sky-900 dark:border-sky-500/35 dark:bg-sky-500/12 dark:text-sky-100'
                          : 'border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/70 dark:bg-[#1A1E25]/40 text-[#697386] dark:text-[#768191]'
                      }`}
                    >
                      <div className="font-medium mb-0.5">托管隔离</div>
                      <div>为每个会话创建独立本地工作树，与原目录隔离。</div>
                    </div>
                  </div>

                  <div className="rounded-md border border-amber-200/70 dark:border-amber-500/25 bg-amber-50/60 dark:bg-amber-500/[0.08] px-2.5 py-1.5 text-[11px] leading-relaxed text-amber-800 dark:text-amber-200">
                    改动仅作用于隔离目录，不自动推送；如需应用回原目录，请到「存储管理」手动回源。
                  </div>

                  {!draft.repo_path.trim() && draft.repo_url.trim() && (
                    <div className="text-[11px] text-[#697386] dark:text-[#768191]">
                      当前仅填写了远程仓库地址；本地托管工作树开关仅在填写本地仓库路径时生效。
                    </div>
                  )}
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                  <div>
                    <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                      轮次上限（0 为全局默认）
                    </label>
                    <input
                      type="number"
                      min={0}
                      value={draft.turn_budget}
                      onChange={(e) => setDraft({ ...draft, turn_budget: Number(e.target.value) || 0 })}
                      className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                    />
                  </div>
                  <div>
                    <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                      需同步复制的文件
                    </label>
                    <input
                      type="text"
                      value={draft.copy_files}
                      onChange={(e) => setDraft({ ...draft, copy_files: e.target.value })}
                      placeholder=".env,.env.local"
                      className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                    />
                  </div>
                </div>

                <div>
                  <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">
                    Worktree 初始化命令 (Setup Hook)
                  </label>
                  <input
                    type="text"
                    value={draft.setup_cmd}
                    onChange={(e) => setDraft({ ...draft, setup_cmd: e.target.value })}
                    placeholder="例如：npm ci 或 go mod download"
                    className="w-full h-9.5 px-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                  />
                </div>
              </div>

              <div className="rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 p-4 space-y-3.5">
                <div className="flex items-center justify-between gap-3">
                  <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6] inline-flex items-center gap-1.5">
                    <ListChecks className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0]" />
                    自动化验证任务
                  </span>
                </div>

                {draft.verify_tasks.map((task, idx) => (
                  <div
                    key={idx}
                    className="rounded-lg border border-[#E3E8EE] dark:border-[#323946]/70 bg-white dark:bg-[#14171C] p-3 space-y-2.5"
                  >
                    <div className="grid grid-cols-1 sm:grid-cols-[1fr_1.4fr_auto] gap-2">
                      <input
                        type="text"
                        value={task.name}
                        onChange={(e) => {
                          const next = [...draft.verify_tasks]
                          next[idx] = { ...task, name: e.target.value }
                          setDraft({ ...draft, verify_tasks: next })
                        }}
                        placeholder="任务名（如 tests）"
                        className="h-8.5 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 text-xs font-medium text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] transition-all"
                      />
                      <input
                        type="text"
                        value={task.command}
                        onChange={(e) => {
                          const next = [...draft.verify_tasks]
                          next[idx] = { ...task, command: e.target.value }
                          setDraft({ ...draft, verify_tasks: next })
                        }}
                        placeholder="验证命令（如 go test ./...）"
                        className="h-8.5 px-2.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 text-xs font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] transition-all"
                      />
                      <button
                        type="button"
                        onClick={() => setDraft({ ...draft, verify_tasks: draft.verify_tasks.filter((_, i) => i !== idx) })}
                        title="删除任务"
                        className="h-8.5 w-8.5 rounded-md border border-rose-200 dark:border-rose-500/30 text-rose-500 hover:bg-rose-50 dark:hover:bg-rose-500/10 inline-flex items-center justify-center cursor-pointer transition-colors"
                      >
                        <Trash2 className="w-3.5 h-3.5" />
                      </button>
                    </div>
                    <div className="flex flex-wrap items-center gap-x-4 gap-y-2 text-[11px] text-[#4F5B76] dark:text-[#A3ADB9]">
                      <label className="inline-flex items-center gap-1.5 cursor-pointer select-none">
                        <input
                          type="checkbox"
                          checked={task.enabled}
                          onChange={(e) => {
                            const next = [...draft.verify_tasks]
                            next[idx] = { ...task, enabled: e.target.checked }
                            setDraft({ ...draft, verify_tasks: next })
                          }}
                          className="rounded border-[#CBD5E1] accent-[#5469D4]"
                        />
                        启用
                      </label>
                      <label className="inline-flex items-center gap-1.5 cursor-pointer select-none" title="必需验证未通过时阻止自动推送/最终验收">
                        <input
                          type="checkbox"
                          checked={task.required}
                          onChange={(e) => {
                            const next = [...draft.verify_tasks]
                            next[idx] = { ...task, required: e.target.checked }
                            setDraft({ ...draft, verify_tasks: next })
                          }}
                          className="rounded border-[#CBD5E1] accent-[#5469D4]"
                        />
                        必需（阻止推送）
                      </label>
                      <label className="inline-flex items-center gap-1.5">
                        触发
                        <select
                          value={task.trigger}
                          onChange={(e) => {
                            const next = [...draft.verify_tasks]
                            next[idx] = { ...task, trigger: e.target.value }
                            setDraft({ ...draft, verify_tasks: next })
                          }}
                          className="h-7 px-1.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 text-[11px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4]"
                        >
                          <option value="handoff">交棒时</option>
                          <option value="always">每次交棒</option>
                        </select>
                      </label>
                      <label className="inline-flex items-center gap-1.5">
                        超时(秒)
                        <input
                          type="number"
                          min={0}
                          value={task.timeout_sec}
                          onChange={(e) => {
                            const next = [...draft.verify_tasks]
                            next[idx] = { ...task, timeout_sec: Number(e.target.value) || 0 }
                            setDraft({ ...draft, verify_tasks: next })
                          }}
                          placeholder="300"
                          className="h-7 w-16 px-1.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 text-[11px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4]"
                        />
                      </label>
                      <label className="inline-flex items-center gap-1.5">
                        并发上限
                        <input
                          type="number"
                          min={0}
                          value={task.max_concurrent}
                          onChange={(e) => {
                            const next = [...draft.verify_tasks]
                            next[idx] = { ...task, max_concurrent: Number(e.target.value) || 0 }
                            setDraft({ ...draft, verify_tasks: next })
                          }}
                          placeholder="默认"
                          className="h-7 w-16 px-1.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-[#F7F8FA] dark:bg-[#1A1E25]/60 text-[11px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4]"
                        />
                      </label>
                    </div>
                  </div>
                ))}

                <div className="flex items-center justify-between gap-3">
                  <button
                    type="button"
                    onClick={() => setDraft({ ...draft, verify_tasks: [...draft.verify_tasks, emptyVerifyTask()] })}
                    className="h-8 px-3 rounded-lg border border-dashed border-[#C7D2E0] dark:border-[#424B5C] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:border-[#5469D4]/50 hover:text-[#5469D4] dark:hover:text-[#A6B3F7] inline-flex items-center gap-1.5 cursor-pointer transition-colors"
                  >
                    <Plus className="w-3 h-3" />
                    添加验证任务
                  </button>
                  {draft.verify_tasks.length > 0 && (
                    <label className="inline-flex items-center gap-1.5 text-[11px] text-[#4F5B76] dark:text-[#A3ADB9]">
                      批次并发上限
                      <input
                        type="number"
                        min={0}
                        value={draft.verify_max_concurrent}
                        onChange={(e) => setDraft({ ...draft, verify_max_concurrent: Number(e.target.value) || 0 })}
                        placeholder="4"
                        className="h-7 w-16 px-1.5 rounded-md border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[11px] font-mono text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4]"
                      />
                    </label>
                  )}
                </div>
              </div>

              <div>
                <label className="block text-xs font-medium text-[#4F5B76] dark:text-[#A3ADB9] mb-1.5">频道背景说明</label>
                <textarea
                  rows={4}
                  value={draft.channel_prompt}
                  onChange={(e) => setDraft({ ...draft, channel_prompt: e.target.value })}
                  placeholder="每次该频道下的 Thread 运行时都会附加这段项目背景说明..."
                  className="w-full p-3 rounded-lg border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[13px] text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                />
              </div>

              <div className="pt-4 border-t border-[#E3E8EE] dark:border-[#262B34] flex items-center justify-end gap-2">
                <button
                  type="submit"
                  disabled={saving}
                  className="h-9.5 px-4 rounded-lg bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium  inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                >
                  <Save className="w-3.5 h-3.5" />
                  {saving ? '保存中...' : editingChannel ? '保存配置' : '创建绑定'}
                </button>
              </div>
            </form>
          </Tabs.Content>

          <Tabs.Content value="memory" className="space-y-4 focus:outline-none">
            <div className="rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/80 dark:bg-[#1A1E25]/50 p-3.5 flex items-center justify-between text-xs text-[#697386] dark:text-[#A3ADB9]">
              <span>跨 Thread 持久化生效，也可在 Discord 中发送 <code className="font-mono text-[#1A1F36] dark:text-[#F1F3F6]">!remember 内容</code> 追加。</span>
              <span className="font-mono shrink-0 ml-2 tabular-nums">
                {memoryContent.length}/{memoryLimit}
              </span>
            </div>

            {memoryLoading ? (
              <div className="py-10 text-center text-xs text-[#697386]">正在加载频道记忆...</div>
            ) : (
              <>
                <textarea
                  rows={14}
                  value={memoryContent}
                  onChange={(e) => setMemoryContent(e.target.value)}
                  placeholder="# 项目长期记忆&#10;- 例如：运行单测必须加 -tags=sqlite_fts5..."
                  className="w-full p-3.5 rounded-xl border border-[#D4DBE3] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs font-mono leading-relaxed text-[#1A1F36] dark:text-[#F1F3F6] focus:outline-none focus:border-[#5469D4] focus:ring-2 focus:ring-[#5469D4]/15 transition-all"
                />
                <div className="flex justify-end">
                  <button
                    type="button"
                    disabled={saving}
                    onClick={handleSaveMemory}
                    className="h-9.5 px-4 rounded-lg bg-[#5469D4] hover:bg-[#4356B8] text-white text-xs font-medium  inline-flex items-center gap-1.5 cursor-pointer disabled:opacity-40 transition-colors"
                  >
                    <Save className="w-3.5 h-3.5" />
                    {saving ? '保存中...' : '保存记忆'}
                  </button>
                </div>
              </>
            )}
          </Tabs.Content>
        </Tabs.Root>
      </Drawer>

      <ConfirmDialog
        open={confirmDelete}
        onOpenChange={setConfirmDelete}
        title="删除频道绑定"
        description={`确定要解绑频道「${editingChannel?.name || editingChannel?.discord_channel_id}」吗？关联的历史 Thread 与日志会被保留。`}
        confirmText="确认删除"
        danger
        busy={saving}
        onConfirm={handleDelete}
      />

      <ConfirmDialog
        open={confirmWebhook}
        onOpenChange={setConfirmWebhook}
        title="重置频道 Webhook"
        description="将清空当前缓存的 Discord Webhook 地址，下次有 Agent 发言时会自动重新创建。"
        confirmText="确认重置"
        busy={saving}
        onConfirm={handleResetWebhook}
      />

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
