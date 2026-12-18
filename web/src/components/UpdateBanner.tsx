import { AlertTriangle, CheckCircle2, Circle, Loader2, MinusCircle, RefreshCw, XCircle } from 'lucide-react'
import type { NodeInfo, UpdateStatus } from '../types'
import { buildUpdateSteps, nodeStateLabel, type ConnState, type UpdateStep } from '../updateView'

interface UpdateBannerProps {
  status: UpdateStatus | null
  nodes: NodeInfo[]
  conn: ConnState
  upgradeLikely: boolean
}

function StepIcon({ state }: { state: UpdateStep['state'] }) {
  switch (state) {
    case 'done':
      return <CheckCircle2 className="w-3.5 h-3.5 text-emerald-500 shrink-0" />
    case 'active':
      return <Loader2 className="w-3.5 h-3.5 text-[#635BFF] animate-spin shrink-0" />
    case 'failed':
      return <XCircle className="w-3.5 h-3.5 text-rose-500 shrink-0" />
    case 'skipped':
      return <MinusCircle className="w-3.5 h-3.5 text-slate-300 dark:text-slate-600 shrink-0" />
    default:
      return <Circle className="w-3.5 h-3.5 text-slate-300 dark:text-slate-600 shrink-0" />
  }
}

function stepTextClass(state: UpdateStep['state']): string {
  switch (state) {
    case 'done':
      return 'text-[#425466] dark:text-slate-400'
    case 'active':
      return 'text-[#0A2540] dark:text-slate-100 font-medium'
    case 'failed':
      return 'text-rose-600 dark:text-rose-400 font-medium'
    default:
      return 'text-[#8792A2] dark:text-slate-500'
  }
}

// UpdateBanner is the lightweight P2-2 progress surface: it shows the
// rolling-update checklist while the pipeline runs and switches to a
// reconnect hint when the backend drops mid-upgrade. It distinguishes
// ordinary network loss ("down" without upgrade context) from the
// upgrade restart window.
export function UpdateBanner({ status, nodes, conn, upgradeLikely }: UpdateBannerProps) {
  const steps = buildUpdateSteps(status, nodes, conn)
  if (steps.length === 0) return null

  const reconnecting = conn === 'down'
  const title = reconnecting
    ? upgradeLikely
      ? 'Cordloom 正在更新，服务重启后自动恢复'
      : '与 Cordloom 断开连接，正在自动重连'
    : status?.pending
      ? `Cordloom 正在更新至 ${status.pending.version.startsWith('v') ? status.pending.version : `v${status.pending.version}`}`
      : 'Cordloom 更新进行中'

  return (
    <div
      role="status"
      className="shrink-0 border-b border-[#E3E8EE] dark:border-slate-800 bg-white/95 dark:bg-[#0F172A]/95 backdrop-blur px-4 sm:px-6 py-2.5"
    >
      <div className="max-w-5xl mx-auto flex items-start gap-3">
        {reconnecting ? (
          <RefreshCw className="w-4 h-4 mt-0.5 text-[#635BFF] animate-spin shrink-0" />
        ) : (
          <AlertTriangle className="w-4 h-4 mt-0.5 text-amber-500 shrink-0" />
        )}
        <div className="min-w-0 flex-1">
          <div className="text-xs font-semibold text-[#0A2540] dark:text-slate-100 truncate">{title}</div>
          <div className="mt-1 flex flex-wrap items-center gap-x-4 gap-y-1">
            {steps.map((st) => (
              <span key={st.key} className={`inline-flex items-center gap-1.5 text-[11px] ${stepTextClass(st.state)}`}>
                <StepIcon state={st.state} />
                <span>{st.label}</span>
                {st.detail && <span className="font-mono text-[10px] opacity-70">{st.detail}</span>}
              </span>
            ))}
          </div>
          {/* Worker state chips — only while a roll is visible */}
          {nodes.some((n) => n.update?.state) && (
            <div className="mt-1 flex flex-wrap items-center gap-1.5">
              {nodes
                .filter((n) => n.update?.state || (n.update && !n.update.capable && n.online))
                .map((n) => (
                  <span
                    key={n.id}
                    className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-md bg-[#F6F9FC] dark:bg-slate-800/80 border border-[#E3E8EE] dark:border-slate-700/70 text-[10px] text-[#697386] dark:text-slate-400"
                    title={n.update?.detail || nodeStateLabel(n)}
                  >
                    <span className={`h-1.5 w-1.5 rounded-full ${n.online ? 'bg-emerald-500' : 'bg-slate-300 dark:bg-slate-600'}`} />
                    {n.is_local ? 'Hub' : n.name || n.id}
                    <span className="font-mono">{nodeStateLabel(n)}</span>
                    {n.update?.target ? <span className="font-mono opacity-70">→{n.update.target}</span> : null}
                  </span>
                ))}
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
