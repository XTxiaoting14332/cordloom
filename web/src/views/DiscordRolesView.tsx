import { useCallback, useEffect, useMemo, useState } from 'react'
import { AlertTriangle, AtSign, RefreshCw, Server, ShieldCheck } from 'lucide-react'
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
    return <div className="flex-1 flex items-center justify-center text-xs text-[#697386] dark:text-slate-400">加载身份组状态...</div>
  }

  const configured = overview?.configured ?? false
  const enabled = overview?.enabled ?? true
  const guilds = overview?.guilds || []
  const bindings = overview?.bindings || []
  const lastSyncAt = overview?.last_sync_at || 0

  return (
    <div className="flex-1 overflow-y-auto">
      <div className="max-w-6xl mx-auto px-5 sm:px-8 py-8 space-y-6">
        {/* Header */}
        <div className="flex flex-wrap items-center justify-between gap-4">
          <div>
            <h1 className="text-2xl font-semibold tracking-tight text-[#0A2540] dark:text-white">Discord 身份组</h1>
            <p className="mt-1.5 text-xs text-[#697386] dark:text-slate-400">
              将 Agent 绑定到 Discord 服务器身份组，用户在 <code className="font-mono text-[#5851DF] dark:text-[#A5A0FF]">@</code> 面板中直接选择点名；Bot 需要 <code className="font-mono">Manage Roles</code> 权限。
            </p>
          </div>
          <div className="flex items-center gap-3">
            <div className="flex items-center gap-2">
              <Switch checked={enabled} disabled={toggling} label="切换身份组自动同步" onCheckedChange={(v) => void handleToggleEnabled(v)} />
              <span className="text-xs text-[#425466] dark:text-slate-300">自动同步</span>
            </div>
            <button
              type="button"
              onClick={() => void handleSyncNow()}
              disabled={syncing || !configured}
              className="h-9.5 px-4 rounded-lg bg-[#635BFF] hover:bg-[#5851DF] disabled:opacity-50 text-white text-xs font-medium inline-flex items-center gap-1.5 shadow-[0_1px_2px_rgba(99,91,255,0.3)] cursor-pointer transition-colors"
            >
              <RefreshCw className={`w-3.5 h-3.5 ${syncing ? 'animate-spin' : ''}`} />
              {syncing ? '同步中...' : '立即同步'}
            </button>
          </div>
        </div>

        {!configured && (
          <div className="stripe-card border-amber-200 dark:border-amber-500/30 bg-amber-50/60 dark:bg-amber-500/10 p-4 flex items-start gap-2.5">
            <AlertTriangle className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0 mt-0.5" />
            <div className="text-xs text-amber-800 dark:text-amber-200">
              未检测到 Discord Bot（未配置 <code className="font-mono">bot_token</code>），身份组同步不可用；已有绑定记录仍会保留。
            </div>
          </div>
        )}
        {configured && !enabled && (
          <div className="stripe-card border-amber-200 dark:border-amber-500/30 bg-amber-50/60 dark:bg-amber-500/10 p-4 flex items-start gap-2.5">
            <AlertTriangle className="w-4 h-4 text-amber-600 dark:text-amber-400 shrink-0 mt-0.5" />
            <div className="text-xs text-amber-800 dark:text-amber-200">
              自动同步已关闭：Agent 增删改不会自动创建/更新身份组，可点击「立即同步」手动执行。
            </div>
          </div>
        )}

        {lastSyncAt > 0 && (
          <div className="text-[11px] text-[#8792A2] dark:text-slate-500">
            最近同步：{new Date(lastSyncAt * 1000).toLocaleString()}
          </div>
        )}

        {guilds.length === 0 ? (
          <div className="stripe-card border-dashed p-12 text-center">
            <Server className="w-8 h-8 mx-auto text-[#8792A2] dark:text-slate-500" />
            <div className="mt-3 text-sm font-semibold text-[#0A2540] dark:text-slate-200">暂无可管理的 Discord 服务器</div>
            <p className="mt-1.5 text-xs text-[#697386] dark:text-slate-400">
              请先在「频道绑定」中配置频道的 Discord Channel ID，身份组按服务器维度管理。
            </p>
          </div>
        ) : (
          guilds.map((g) => {
            const result = lastResultByGuild.get(g.guild_id)
            const roleErr = rolesError[g.guild_id]
            return (
              <div key={g.guild_id} className="stripe-card p-5 space-y-4">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex items-center gap-2.5 min-w-0">
                    <Server className="w-4 h-4 text-[#635BFF] dark:text-[#8B85FF] shrink-0" />
                    <span className="text-sm font-semibold text-[#0A2540] dark:text-white truncate">{g.name || g.guild_id}</span>
                    <span className="font-mono text-[11px] text-[#8792A2] dark:text-slate-500">{g.guild_id}</span>
                  </div>
                  {result?.err && (
                    <Badge tone="red">
                      <AlertTriangle className="w-2.5 h-2.5" />
                      {result.err}
                    </Badge>
                  )}
                </div>

                {roleErr && (
                  <div className="text-[11px] text-amber-700 dark:text-amber-300">
                    身份组列表加载失败（{roleErr}），手动绑定暂不可用；自动同步不受影响。
                  </div>
                )}

                <div className="overflow-x-auto">
                  <table className="w-full text-xs">
                    <thead>
                      <tr className="text-left text-[#8792A2] dark:text-slate-500 border-b border-[#E3E8EE] dark:border-slate-800">
                        <th className="py-2 pr-4 font-medium">Agent</th>
                        <th className="py-2 pr-4 font-medium">绑定</th>
                        <th className="py-2 pr-4 font-medium">最近同步</th>
                        <th className="py-2 font-medium w-56">操作</th>
                      </tr>
                    </thead>
                    <tbody>
                      {agents.map((a) => {
                        const b = bindingFor(bindings, a.id, g.guild_id)
                        const entry = entryFor(result, a.id)
                        const actionInfo = entry ? ACTION_LABEL[entry.action] : undefined
                        const selKey = `${a.id}:${g.guild_id}`
                        return (
                          <tr key={a.id} className="border-b border-[#F0F3F7] dark:border-slate-800/60 last:border-0">
                            <td className="py-2.5 pr-4">
                              <div className="flex items-center gap-2">
                                <AtSign className="w-3.5 h-3.5 text-[#635BFF] dark:text-[#8B85FF] shrink-0" />
                                <span className="font-medium text-[#0A2540] dark:text-slate-100">{a.name}</span>
                                {!a.enabled && <Badge tone="neutral">停用</Badge>}
                              </div>
                              <div className="font-mono text-[10px] text-[#8792A2] dark:text-slate-500 pl-5">@{a.id}</div>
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
                                <span className="text-[#8792A2] dark:text-slate-500">—</span>
                              )}
                            </td>
                            <td className="py-2.5">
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
                  <div className="text-xs text-[#697386] dark:text-slate-400 py-4 text-center">暂无 Agent</div>
                )}
              </div>
            )
          })
        )}

        <div className="text-[11px] text-[#8792A2] dark:text-slate-500 flex items-start gap-1.5">
          <ShieldCheck className="w-3.5 h-3.5 shrink-0 mt-px" />
          手动绑定的身份组不会被自动改名或删除；删除 Agent 仅解除绑定，Discord 身份组保留。如出现权限不足或层级错误，请确认 Bot 的 Manage Roles 权限及角色层级。
        </div>
      </div>
    </div>
  )
}
