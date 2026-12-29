import { useCallback, useEffect, useMemo, useState } from 'react'
import { AlertTriangle, AtSign, RefreshCw, Server } from 'lucide-react'
import { api } from '../api'
import { Badge, SelectField, Switch, type BadgeTone, type SelectOptionItem } from '../components/ui'
import type { Agent, AgentRoleBinding, DiscordRolesOverview, GuildSyncResult, RemoteRoleInfo, RoleSyncEntry, ToastType } from '../types'

interface DiscordRolesViewProps {
  agents: Agent[]
  toast: (msg: string, type?: ToastType) => void
}

const ACTION_LABEL: Record<string, { label: string; tone: BadgeTone }> = {
  created: { label: '已创建', tone: 'emerald' },
  recreated: { label: '已重建', tone: 'emerald' },
  renamed: { label: '已改名', tone: 'sky' },
  updated: { label: '已更新', tone: 'sky' },
  unchanged: { label: '无变化', tone: 'neutral' },
  skipped: { label: '已跳过', tone: 'neutral' },
  error: { label: '失败', tone: 'red' },
}

function bindingFor(bindings: AgentRoleBinding[], agentId: string, guildId: string): AgentRoleBinding | undefined {
  return bindings.find((b) => b.agent_id === agentId && b.guild_id === guildId)
}

function entryFor(result: GuildSyncResult | undefined, agentId: string): RoleSyncEntry | undefined {
  return result?.entries.find((e) => e.agent_id === agentId)
}

export function DiscordRolesView({ agents, toast }: DiscordRolesViewProps) {
  const [overview, setOverview] = useState<DiscordRolesOverview | null>(null)
  const [loading, setLoading] = useState(true)
  const [syncing, setSyncing] = useState(false)
  const [toggling, setToggling] = useState(false)
  const [rolesByGuild, setRolesByGuild] = useState<Record<string, RemoteRoleInfo[]>>({})
  const [rolesError, setRolesError] = useState<Record<string, string>>({})
  const [savingKey, setSavingKey] = useState('')

  const load = useCallback(async () => {
    setLoading(true)
    try {
      const ov = await api.discordRoles()
      setOverview(ov)
      // Prefetch remote role lists for every guild so bind selectors are ready.
      const guilds = ov.guilds || []
      const results = await Promise.allSettled(guilds.map((g) => api.guildRoles(g.guild_id)))
      const nextRoles: Record<string, RemoteRoleInfo[]> = {}
      const nextErr: Record<string, string> = {}
      results.forEach((r, i) => {
        const gid = guilds[i].guild_id
        if (r.status === 'fulfilled') {
          nextRoles[gid] = r.value
        } else {
          nextErr[gid] = r.reason instanceof Error ? r.reason.message : '加载失败'
        }
      })
      setRolesByGuild(nextRoles)
      setRolesError(nextErr)
    } catch (err) {
      toast(err instanceof Error ? err.message : '加载身份组状态失败', 'err')
    } finally {
      setLoading(false)
    }
  }, [toast])

  useEffect(() => {
    void load()
  }, [load])

  const lastResultByGuild = useMemo(() => {
    const map = new Map<string, GuildSyncResult>()
    for (const r of overview?.last_results || []) map.set(r.guild_id, r)
    return map
  }, [overview])

  async function handleToggleEnabled(next: boolean) {
    setToggling(true)
    try {
      await api.saveSettings({ role_sync_enabled: next ? '1' : '0' })
      setOverview((prev) => (prev ? { ...prev, enabled: next } : prev))
      toast(next ? '身份组自动同步已开启' : '身份组自动同步已关闭（手动同步仍可用）', 'ok')
      if (next) void load()
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存设置失败', 'err')
    } finally {
      setToggling(false)
    }
  }

  async function handleSyncNow() {
    setSyncing(true)
    try {
      const res = await api.syncDiscordRoles()
      let created = 0
      let errors = 0
      for (const g of res.results || []) {
        for (const e of g.entries || []) {
          if (e.action === 'created' || e.action === 'recreated') created++
          if (e.action === 'error') errors++
        }
      }
      toast(errors > 0 ? `同步完成：${created} 个新建，${errors} 个失败` : `同步完成：${created} 个新建/更新`, errors > 0 ? 'err' : 'ok')
      await load()
    } catch (err) {
      toast(err instanceof Error ? err.message : '同步失败', 'err')
    } finally {
      setSyncing(false)
    }
  }

  async function handleBind(agentId: string, guildId: string, roleId: string) {
    const key = `${agentId}:${guildId}`
    setSavingKey(key)
    try {
      await api.setAgentRoleBinding(agentId, { guild_id: guildId, role_id: roleId })
      toast(roleId === '' ? '已恢复自动同步' : '身份组绑定已保存', 'ok')
      await load()
    } catch (err) {
      toast(err instanceof Error ? err.message : '保存绑定失败', 'err')
    } finally {
      setSavingKey('')
    }
  }

  function roleOptions(guildId: string): SelectOptionItem[] {
    const opts: SelectOptionItem[] = [
      { value: 'auto', label: '自动创建同名身份组', meta: 'managed' },
    ]
    for (const r of rolesByGuild[guildId] || []) {
      opts.push({
        value: r.id,
        label: `@${r.name}`,
        meta: r.id,
        badge: r.managed ? 'Discord 托管' : r.mentionable ? '可提及' : undefined,
      })
    }
    return opts
  }

  function bindingLabel(b: AgentRoleBinding | undefined): string {
    if (!b) return '自动'
    return b.managed ? `自动 · ${b.role_name || b.role_id}` : `手动 · ${b.role_name || b.role_id}`
  }

  if (loading && !overview) {
    return <div className="flex-1 flex items-center justify-center text-xs text-[#697386] dark:text-[#768191]">加载身份组状态...</div>
  }

  const configured = overview?.configured ?? false
  const enabled = overview?.enabled ?? true
  const guilds = overview?.guilds || []
  const bindings = overview?.bindings || []
  const lastSyncAt = overview?.last_sync_at || 0

  return (
    <div
      data-testid="discord-roles-view"
      className="overflow-y-visible md:flex-1 md:min-h-0 md:overflow-y-auto [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:flex-none [@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible"
    >
      {/* Sticky Header */}
      <div
        data-testid="discord-roles-sticky-header"
        className="app-sticky-bar border-b border-[#E3E8EE] dark:border-[#262B34]"
      >
        <div className="max-w-6xl mx-auto px-4 sm:px-8 py-2 sm:py-2.5 lg:py-3.5 flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
          <h1 className="text-base sm:text-xl font-semibold tracking-tight text-[#1A1F36] dark:text-[#F1F3F6] truncate min-w-0">
            Discord 身份组
          </h1>
          <div className="flex items-center gap-2.5 sm:gap-3 shrink-0">
            <div className="flex items-center gap-1.5 sm:gap-2 whitespace-nowrap">
              <Switch checked={enabled} disabled={toggling} label="切换身份组自动同步" onCheckedChange={(v) => void handleToggleEnabled(v)} />
              <span className="text-xs text-[#4F5B76] dark:text-[#A3ADB9]">自动同步</span>
            </div>
            <button
              type="button"
              onClick={() => void handleSyncNow()}
              disabled={syncing || !configured}
              className="h-8 sm:h-9 px-3 sm:px-3.5 rounded-md bg-[#5469D4] hover:bg-[#4356B8] disabled:opacity-50 text-white text-xs font-medium inline-flex items-center gap-1.5 cursor-pointer shrink-0 whitespace-nowrap transition-colors"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${syncing ? 'animate-spin' : ''}`} />
              {syncing ? '同步中...' : '立即同步'}
            </button>
          </div>
        </div>
      </div>

      <div className="max-w-6xl mx-auto px-4 sm:px-8 py-5 sm:py-6 md:py-7 space-y-6">
        {!configured && (
          <div className="stripe-card border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 p-3.5 flex items-center gap-2.5">
            <AlertTriangle className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0" />
            <div className="text-xs text-amber-800 dark:text-amber-200">
              未检测到 Discord Bot（未配置 <code className="font-mono">bot_token</code>），身份组同步不可用。
            </div>
          </div>
        )}
        {configured && !enabled && (
          <div className="stripe-card border-amber-200/80 dark:border-amber-500/30 bg-amber-50/70 dark:bg-amber-500/10 p-3.5 flex items-center gap-2.5">
            <AlertTriangle className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0" />
            <div className="text-xs text-amber-800 dark:text-amber-200">
              自动同步已关闭，可点击「立即同步」手动执行。
            </div>
          </div>
        )}

        {lastSyncAt > 0 && (
          <div className="text-[11px] text-[#697386] dark:text-[#768191]">
            最近同步：{new Date(lastSyncAt * 1000).toLocaleString()}
          </div>
        )}

        {guilds.length === 0 ? (
          <div className="stripe-card border-dashed p-12 text-center">
            <Server className="w-7 h-7 mx-auto text-[#697386] dark:text-[#768191]" />
            <div className="mt-3 text-sm font-medium text-[#1A1F36] dark:text-[#F1F3F6]">暂无可管理的 Discord 服务器</div>
          </div>
        ) : (
          guilds.map((g) => {
            const result = lastResultByGuild.get(g.guild_id)
            const roleErr = rolesError[g.guild_id]
            return (
              <div key={g.guild_id} className="stripe-card overflow-hidden">
                <div className="px-5 py-3.5 border-b border-[#E3E8EE] dark:border-[#262B34] flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2 min-w-0">
                    <Server className="w-4 h-4 text-[#5469D4] dark:text-[#7A8CF0] shrink-0" />
                    <span className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] truncate">{g.name || g.guild_id}</span>
                    <span className="font-mono text-[11px] text-[#697386] dark:text-[#768191]">{g.guild_id}</span>
                  </div>
                  {result?.err && (
                    <Badge tone="red">
                      <AlertTriangle className="w-2.5 h-2.5" />
                      {result.err}
                    </Badge>
                  )}
                </div>

                {roleErr && (
                  <div className="px-5 py-2 text-[11px] text-amber-700 dark:text-amber-300 border-b border-[#E3E8EE] dark:border-[#262B34] bg-amber-50/50 dark:bg-amber-500/5">
                    身份组列表加载失败（{roleErr}）
                  </div>
                )}

                <div className="overflow-x-auto">
                  <table className="w-full text-xs">
                    <thead>
                      <tr className="text-left text-[#697386] dark:text-[#768191] bg-[#F7F8FA] dark:bg-[#1A1E25] border-b border-[#E3E8EE] dark:border-[#262B34]">
                        <th className="py-2.5 pl-5 pr-4 font-medium">Agent</th>
                        <th className="py-2.5 pr-4 font-medium">绑定</th>
                        <th className="py-2.5 pr-4 font-medium">最近同步</th>
                        <th className="py-2.5 pr-5 font-medium w-56">操作</th>
                      </tr>
                    </thead>
                    <tbody>
                      {agents.map((a) => {
                        const b = bindingFor(bindings, a.id, g.guild_id)
                        const entry = entryFor(result, a.id)
                        const actionInfo = entry ? ACTION_LABEL[entry.action] : undefined
                        const selKey = `${a.id}:${g.guild_id}`
                        return (
                          <tr key={a.id} className="border-b border-[#E3E8EE] dark:border-[#262B34] last:border-0 hover:bg-[#F7F8FA]/60 dark:hover:bg-[#1A1E25]/40 transition-colors">
                            <td className="py-2.5 pl-5 pr-4">
                              <div className="flex items-center gap-2">
                                <AtSign className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0] shrink-0" />
                                <span className="font-medium text-[#1A1F36] dark:text-[#F1F3F6]">{a.name}</span>
                                {!a.enabled && <Badge tone="neutral">停用</Badge>}
                              </div>
                              <div className="font-mono text-[10px] text-[#697386] dark:text-[#768191] pl-5">@{a.id}</div>
                            </td>
                            <td className="py-2.5 pr-4">
                              <Badge tone={b ? (b.managed ? 'indigo' : 'sky') : 'neutral'}>
                                {bindingLabel(b)}
                              </Badge>
                            </td>
                            <td className="py-2.5 pr-4">
                              {actionInfo ? (
                                <span className="inline-flex flex-col gap-0.5">
                                  <Badge tone={actionInfo.tone}>{actionInfo.label}</Badge>
                                  {entry?.err && (
                                    <span className="text-[10px] text-rose-600 dark:text-rose-400 max-w-56 truncate" title={entry.err}>
                                      {entry.err}
                                    </span>
                                  )}
                                </span>
                              ) : (
                                <span className="text-[#697386] dark:text-[#768191]">—</span>
                              )}
                            </td>
                            <td className="py-2.5 pr-5">
                              <SelectField
                                value={b?.role_id || 'auto'}
                                disabled={savingKey === selKey || Boolean(roleErr)}
                                options={roleOptions(g.guild_id)}
                                onValueChange={(v) => void handleBind(a.id, g.guild_id, v === 'auto' ? '' : v)}
                              />
                            </td>
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                </div>
                {agents.length === 0 && (
                  <div className="text-xs text-[#697386] dark:text-[#768191] py-6 text-center">暂无 Agent</div>
                )}
              </div>
            )
          })
        )}
      </div>
    </div>
  )
}
