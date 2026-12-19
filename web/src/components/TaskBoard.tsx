import { useState, type FormEvent } from 'react'
import { Kanban, List, Plus, Trash2 } from 'lucide-react'
import { api } from '../api'
import type { Agent, DagTask, TaskGraph, ToastType } from '../types'
import { fmtDuration, fmtTime } from '../utils'
import { Badge, type BadgeTone } from './ui'

const dagTaskStatusMeta: Record<string, { label: string; tone: BadgeTone }> = {
  pending: { label: '等待', tone: 'neutral' },
  ready: { label: '就绪', tone: 'sky' },
  assigned: { label: '已分配', tone: 'sky' },
  running: { label: '执行中', tone: 'indigo' },
  in_review: { label: '待审查', tone: 'sky' },
  succeeded: { label: '成功', tone: 'emerald' },
  failed: { label: '失败', tone: 'red' },
  skipped: { label: '已跳过', tone: 'amber' },
  cancelled: { label: '已取消', tone: 'neutral' },
  outcome_unknown: { label: '结果未知', tone: 'amber' },
  awaiting_human: { label: '待人工', tone: 'amber' },
  interrupted: { label: '已中断', tone: 'neutral' },
}

const dagGraphStatusMeta: Record<string, { label: string; tone: BadgeTone }> = {
  active: { label: '执行中', tone: 'indigo' },
  done: { label: '已完成', tone: 'emerald' },
  failed: { label: '已失败', tone: 'red' },
  cancelled: { label: '已取消', tone: 'neutral' },
}

const dagIntegrationMeta: Record<string, { label: string; tone: BadgeTone }> = {
  pending: { label: '待集成', tone: 'sky' },
  integrated: { label: '已集成', tone: 'emerald' },
  conflict: { label: '冲突', tone: 'red' },
  verify_failed: { label: '验证失败', tone: 'red' },
  blocked_parent: { label: '父工作区阻塞', tone: 'amber' },
  commit_failed: { label: '提交失败', tone: 'red' },
  preserved: { label: '已保留', tone: 'amber' },
  not_integrated: { label: '未集成', tone: 'amber' },
  manual_required: { label: '需人工', tone: 'amber' },
  unsupported: { label: '不支持', tone: 'neutral' },
  failed: { label: '集成失败', tone: 'red' },
  none: { label: '', tone: 'neutral' },
}

function shortSha(sha: string) {
  return sha ? sha.slice(0, 10) : ''
}

function dagTaskStatus(task: { status: string }) {
  return dagTaskStatusMeta[task.status] || { label: task.status, tone: 'neutral' as BadgeTone }
}

interface CardDraft {
  id: string
  goal: string
  agent: string
  deps: string
  review: boolean
  reviewer: string
}

function emptyDraft(): CardDraft {
  return { id: '', goal: '', agent: 'auto', deps: '', review: true, reviewer: 'auto' }
}

const KANBAN_COLUMNS: { key: string; title: string; statuses: Set<string>; tone: BadgeTone }[] = [
  { key: 'todo', title: '待认领', statuses: new Set(['pending', 'ready']), tone: 'neutral' },
  { key: 'doing', title: '进行中', statuses: new Set(['assigned', 'running']), tone: 'indigo' },
  { key: 'review', title: '待审查', statuses: new Set(['in_review']), tone: 'sky' },
  {
    key: 'done',
    title: '已结束',
    statuses: new Set(['succeeded', 'failed', 'skipped', 'cancelled', 'outcome_unknown', 'awaiting_human', 'interrupted']),
    tone: 'emerald',
  },
]

function TaskCardItem({
  task,
  agentMap,
  nodeLabel,
}: {
  task: DagTask
  agentMap: Map<string, Agent>
  nodeLabel: (id: string) => string
}) {
  const tm = dagTaskStatus(task)
  const ag = task.agent_id ? agentMap.get(task.agent_id) : undefined
  const poolSize = task.agent_pool_ids?.length || 0
  const assigneeLabel = ag?.name || task.agent_name || task.agent_id || (poolSize > 0 ? `自动认领池(${poolSize})` : '自动认领')
  const retryCount = task.retry_count || 0
  return (
    <div className="rounded-lg border border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] px-2.5 py-2 text-[11px] space-y-1">
      <div className="flex items-center gap-1.5 min-w-0 flex-wrap">
        <Badge tone={tm.tone} dot={task.status === 'running' || task.status === 'in_review'} pulse={task.status === 'running' || task.status === 'in_review'}>
          {tm.label}
        </Badge>
        <span className="font-mono font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">{task.id}</span>
        <span className="text-[#697386] dark:text-[#A3ADB9] truncate">
          {task.agent_id ? `@${assigneeLabel}` : assigneeLabel}
        </span>
        <Badge tone={task.access === 'read' ? 'sky' : 'amber'}>{task.access === 'read' ? '只读' : '写'}</Badge>
        {task.reviewer_agent_id && <Badge tone="sky">单卡审</Badge>}
        {retryCount > 0 && <Badge tone="amber">返工×{retryCount}</Badge>}
        {task.dep_ids.length > 0 && (
          <span className="text-[#697386] dark:text-[#768191] font-mono">依赖 {task.dep_ids.join(', ')}</span>
        )}
        {task.assigned_node && (
          <span
            className="text-[#697386] dark:text-[#A3ADB9] font-mono"
            title={[
              task.assign_reason ? `分配原因: ${task.assign_reason}` : '',
              task.lease_owner ? `租约: ${task.lease_owner}${task.lease_expires_at ? ` 至 ${fmtTime(task.lease_expires_at)}` : ''}` : '',
              task.node_snapshot ? `能力快照: ${task.node_snapshot}` : '',
            ]
              .filter(Boolean)
              .join('\n') || undefined}
          >
            @{nodeLabel(task.assigned_node)}
          </span>
        )}
        {task.migrate_attempts > 0 && (
          <span className="text-amber-600 dark:text-amber-400" title="节点断线重排队次数">
            迁移×{task.migrate_attempts}
          </span>
        )}
        {task.duration_s > 0 && (
          <span className="ml-auto font-mono tabular-nums text-[#697386] dark:text-[#768191]">
            {fmtDuration(task.duration_s * 1000)}
          </span>
        )}
      </div>
      <div className="text-[#4F5B76] dark:text-[#A3ADB9] line-clamp-2" title={task.goal}>
        {task.goal}
      </div>
      {task.review_feedback && (
        <div className="text-amber-700 dark:text-amber-300 bg-amber-50/70 dark:bg-amber-500/10 rounded px-1.5 py-0.5 truncate" title={task.review_feedback}>
          审查意见：{task.review_feedback}
        </div>
      )}
      {(task.task_branch || task.result_sha || task.integration_status) && (
        <div className="flex items-center gap-1.5 min-w-0 flex-wrap font-mono text-[10px]">
          {task.task_branch && (
            <span className="text-[#697386] dark:text-[#A3ADB9] truncate" title={task.task_branch}>
              ⎇ {task.task_branch}
            </span>
          )}
          {task.base_sha && <span className="text-[#697386] dark:text-[#768191]">base {shortSha(task.base_sha)}</span>}
          {task.result_sha && <span className="text-[#697386] dark:text-[#768191]">head {shortSha(task.result_sha)}</span>}
          {task.integration_status && dagIntegrationMeta[task.integration_status] && dagIntegrationMeta[task.integration_status].label && (
            <Badge tone={dagIntegrationMeta[task.integration_status].tone}>
              {dagIntegrationMeta[task.integration_status].label}
            </Badge>
          )}
        </div>
      )}
      {task.change_summary && (
        <div className="text-[#697386] dark:text-[#768191] truncate" title={task.change_summary}>
          {task.change_summary.split('\n')[0]}
        </div>
      )}
      {(task.status === 'failed' || task.status === 'outcome_unknown' || task.status === 'awaiting_human' || task.status === 'interrupted') && task.error && (
        <div className="text-rose-600 dark:text-rose-400 font-mono truncate" title={task.error}>
          {task.error}
        </div>
      )}
      {task.status === 'succeeded' && task.result && (
        <div className="text-[#697386] dark:text-[#A3ADB9] truncate" title={task.result}>
          {task.result}
        </div>
      )}
    </div>
  )
}

export function TaskBoard({
  threadId,
  graphs,
  agents,
  agentMap,
  nodeLabel,
  disabled = false,
  onToast,
  onSubmitted,
}: {
  threadId: string
  graphs: TaskGraph[]
  agents: Agent[]
  agentMap: Map<string, Agent>
  nodeLabel: (id: string) => string
  disabled?: boolean
  onToast?: (msg: string, type?: ToastType) => void
  onSubmitted?: () => void
}) {
  const [viewMode, setViewMode] = useState<'kanban' | 'list'>('kanban')
  const [composerOpen, setComposerOpen] = useState(false)
  const [drafts, setDrafts] = useState<CardDraft[]>([emptyDraft()])
  const [autoReport, setAutoReport] = useState(true)
  const [submitting, setSubmitting] = useState(false)
  const [submitErr, setSubmitErr] = useState('')

  const enabledAgents = agents.filter((a) => a.enabled)
  const planAgents = enabledAgents.filter((a) => a.mode === 'plan')
  const activeGraph = graphs.find((g) => g.status === 'active')

  const updateDraft = (idx: number, patch: Partial<CardDraft>) => {
    setDrafts((prev) => prev.map((d, i) => (i === idx ? { ...d, ...patch } : d)))
  }

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault()
    const valid = drafts.filter((d) => d.goal.trim() !== '')
    if (valid.length === 0) {
      setSubmitErr('请填写至少一张卡片的任务目标')
      return
    }
    setSubmitting(true)
    setSubmitErr('')
    try {
      const res = await api.submitTaskBoard(threadId, {
        auto_report: autoReport,
        append: Boolean(activeGraph),
        tasks: valid.map((d) => ({
          id: d.id.trim() || undefined,
          goal: d.goal.trim(),
          agent: d.agent || 'auto',
          deps: d.deps
            .split(/[,，\s]+/)
            .map((s) => s.trim())
            .filter(Boolean),
          review: d.review,
          reviewer: d.review ? d.reviewer || 'auto' : undefined,
        })),
      })
      setDrafts([emptyDraft()])
      setComposerOpen(false)
      onToast?.(res.appended ? `已追加 ${res.task_count} 张卡片到活跃任务板` : `已创建任务板（${res.task_count} 张卡片）`, 'ok')
      onSubmitted?.()
    } catch (err) {
      const msg = err instanceof Error ? err.message : '提交任务卡片失败'
      setSubmitErr(msg)
      onToast?.(msg, 'err')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="space-y-2.5" data-testid="task-board">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
            任务板
          </span>
          {activeGraph && <Badge tone="indigo" pulse>活跃看板</Badge>}
        </div>
        <div className="flex items-center gap-1.5">
          <div className="inline-flex rounded-lg border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] p-0.5 text-[11px]">
            <button
              type="button"
              onClick={() => setViewMode('kanban')}
              className={`inline-flex items-center gap-1 px-2 h-6 rounded-md cursor-pointer transition-colors ${
                viewMode === 'kanban'
                  ? 'bg-[#5469D4] text-white'
                  : 'text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
              }`}
            >
              <Kanban className="w-3 h-3" />
              看板
            </button>
            <button
              type="button"
              onClick={() => setViewMode('list')}
              className={`inline-flex items-center gap-1 px-2 h-6 rounded-md cursor-pointer transition-colors ${
                viewMode === 'list'
                  ? 'bg-[#5469D4] text-white'
                  : 'text-[#697386] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6]'
              }`}
            >
              <List className="w-3 h-3" />
              列表
            </button>
          </div>
          {!disabled && (
            <button
              type="button"
              onClick={() => {
                setComposerOpen((o) => !o)
                setSubmitErr('')
              }}
              className="inline-flex items-center gap-1 h-7 px-2.5 rounded-lg bg-[#5469D4] hover:bg-[#4356B8] text-white text-[11px] font-medium cursor-pointer transition-colors"
            >
              <Plus className="w-3.5 h-3.5" />
              添加任务卡片
            </button>
          )}
        </div>
      </div>

      {composerOpen && !disabled && (
        <form onSubmit={handleSubmit} className="stripe-card px-4 py-3 space-y-2.5" data-testid="task-board-composer">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6]">
              {activeGraph ? `追加到活跃任务板 (${activeGraph.id})` : '新建任务板卡片'}
            </span>
            <label className="inline-flex items-center gap-1.5 text-[11px] text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer">
              <input
                type="checkbox"
                checked={autoReport}
                onChange={(e) => setAutoReport(e.target.checked)}
                disabled={Boolean(activeGraph)}
              />
              全部完成后自动结单汇报
            </label>
          </div>

          <div className="space-y-2">
            {drafts.map((d, idx) => (
              <div key={idx} className="rounded-lg border border-[#E3E8EE] dark:border-[#262B34] p-2.5 space-y-2 bg-[#F7F8FA]/60 dark:bg-[#1A1E25]/40">
                <div className="flex flex-wrap items-center gap-2">
                  <input
                    type="text"
                    placeholder="卡片 ID（可选，如 api）"
                    value={d.id}
                    onChange={(e) => updateDraft(idx, { id: e.target.value })}
                    className="w-36 h-7 px-2 rounded-md border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[11px] font-mono"
                  />
                  <select
                    aria-label="认领方式"
                    value={d.agent}
                    onChange={(e) => updateDraft(idx, { agent: e.target.value })}
                    className="h-7 px-2 rounded-md border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[11px]"
                  >
                    <option value="auto">自动认领（空闲执行者）</option>
                    {enabledAgents.map((a) => (
                      <option key={a.id} value={a.id}>
                        @{a.name}（{a.mode === 'plan' ? '只读' : '写'}）
                      </option>
                    ))}
                  </select>
                  <input
                    type="text"
                    placeholder="前置依赖 ID（逗号分隔）"
                    value={d.deps}
                    onChange={(e) => updateDraft(idx, { deps: e.target.value })}
                    className="w-40 h-7 px-2 rounded-md border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[11px] font-mono"
                  />
                  <label className="inline-flex items-center gap-1 text-[11px] text-[#4F5B76] dark:text-[#A3ADB9] cursor-pointer">
                    <input
                      type="checkbox"
                      checked={d.review}
                      onChange={(e) => updateDraft(idx, { review: e.target.checked })}
                    />
                    单卡自动审查
                  </label>
                  {d.review && (
                    <select
                      aria-label="审查者"
                      value={d.reviewer}
                      onChange={(e) => updateDraft(idx, { reviewer: e.target.value })}
                      className="h-7 px-2 rounded-md border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] text-[11px]"
                    >
                      <option value="auto">自动选审查者</option>
                      {planAgents.map((a) => (
                        <option key={a.id} value={a.id}>
                          @{a.name}
                        </option>
                      ))}
                    </select>
                  )}
                  {drafts.length > 1 && (
                    <button
                      type="button"
                      onClick={() => setDrafts((prev) => prev.filter((_, i) => i !== idx))}
                      className="ml-auto text-rose-500 hover:text-rose-600 cursor-pointer p-1"
                      title="删除此卡片"
                    >
                      <Trash2 className="w-3.5 h-3.5" />
                    </button>
                  )}
                </div>
                <textarea
                  rows={2}
                  placeholder="任务目标与验收要求（必填）"
                  value={d.goal}
                  onChange={(e) => updateDraft(idx, { goal: e.target.value })}
                  className="w-full px-2.5 py-1.5 rounded-md border border-[#E3E8EE] dark:border-[#323946] bg-white dark:bg-[#14171C] text-xs resize-y"
                />
              </div>
            ))}
          </div>

          {submitErr && <div className="text-[11px] text-rose-600 dark:text-rose-400">{submitErr}</div>}

          <div className="flex items-center justify-between gap-2">
            <button
              type="button"
              onClick={() => setDrafts((prev) => [...prev, emptyDraft()])}
              className="h-7 px-2.5 rounded-md border border-[#E3E8EE] dark:border-[#323946] text-[11px] text-[#4F5B76] dark:text-[#A3ADB9] hover:bg-[#F7F8FA] dark:hover:bg-[#1A1E25] cursor-pointer"
            >
              + 再加一张
            </button>
            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => setComposerOpen(false)}
                className="h-7 px-3 rounded-md text-[11px] text-[#697386] hover:text-[#1A1F36] cursor-pointer"
              >
                取消
              </button>
              <button
                type="submit"
                disabled={submitting}
                className="h-7 px-3 rounded-md bg-[#5469D4] hover:bg-[#4356B8] disabled:opacity-50 text-white text-[11px] font-medium cursor-pointer"
              >
                {submitting ? '派发中...' : activeGraph ? '追加到看板' : '派发到看板'}
              </button>
            </div>
          </div>
        </form>
      )}

      {graphs.length === 0 ? (
        <div className="stripe-card px-4 py-4 text-center text-xs text-[#697386] dark:text-[#768191]">
          暂无任务卡片
        </div>
      ) : (
        graphs.map((graph) => {
          const gm = dagGraphStatusMeta[graph.status] || { label: graph.status, tone: 'neutral' as BadgeTone }
          const coord = agentMap.get(graph.coordinator_agent_id)
          const done = graph.tasks.filter((t) => KANBAN_COLUMNS[3].statuses.has(t.status)).length
          return (
            <div key={graph.id} className="stripe-card px-4 py-3 space-y-2.5">
              <div className="flex items-center gap-2 min-w-0 flex-wrap">
                <Badge tone={gm.tone} pulse={graph.status === 'active'}>
                  {gm.label}
                </Badge>
                <span className="text-[13px] font-semibold text-[#1A1F36] dark:text-[#F1F3F6] font-mono truncate" title={graph.id}>
                  {graph.id}
                </span>
                {coord && <span className="text-[11px] text-[#697386] dark:text-[#768191] shrink-0">协调 @{coord.name}</span>}
                {graph.auto_report && <Badge tone="emerald">自动结单</Badge>}
                <span className="ml-auto inline-flex items-center gap-2 font-mono text-[11px] text-[#697386] dark:text-[#768191] tabular-nums shrink-0">
                  <span>{done}/{graph.tasks.length}</span>
                  <span>{fmtTime(graph.created_at)}</span>
                </span>
              </div>
              {graph.summary && (
                <div className="text-[11px] leading-relaxed text-[#697386] dark:text-[#A3ADB9] whitespace-pre-wrap">{graph.summary}</div>
              )}

              {viewMode === 'kanban' ? (
                <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-2.5" data-testid={`kanban-${graph.id}`}>
                  {KANBAN_COLUMNS.map((col) => {
                    const colTasks = graph.tasks.filter((t) => col.statuses.has(t.status))
                    return (
                      <div
                        key={col.key}
                        data-testid={`kanban-col-${col.key}`}
                        className="rounded-xl border border-[#E3E8EE] dark:border-[#262B34] bg-[#F7F8FA]/70 dark:bg-[#1A1E25]/50 p-2 space-y-1.5 min-h-[76px]"
                      >
                        <div className="flex items-center justify-between px-1">
                          <span className="text-[11px] font-semibold text-[#4F5B76] dark:text-[#A3ADB9]">{col.title}</span>
                          <span className="font-mono text-[10px] text-[#697386] dark:text-[#768191]">{colTasks.length}</span>
                        </div>
                        <div className="space-y-1.5">
                          {colTasks.length === 0 ? (
                            <div className="py-3 text-center text-[10px] text-[#697386] dark:text-[#5B6574]">空</div>
                          ) : (
                            colTasks.map((t) => <TaskCardItem key={t.id} task={t} agentMap={agentMap} nodeLabel={nodeLabel} />)
                          )}
                        </div>
                      </div>
                    )
                  })}
                </div>
              ) : (
                <div className="space-y-1.5" data-testid={`list-${graph.id}`}>
                  {graph.tasks.map((t) => (
                    <TaskCardItem key={t.id} task={t} agentMap={agentMap} nodeLabel={nodeLabel} />
                  ))}
                </div>
              )}
            </div>
          )
        })
      )}
    </div>
  )
}
