import { useId, useState } from 'react'
import { AlertTriangle, CheckCircle2, ChevronDown, ChevronUp, Circle, Loader2, MinusCircle, RefreshCw, XCircle } from 'lucide-react'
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
      return <Loader2 className="w-3.5 h-3.5 text-[#5469D4] dark:text-[#7A8CF0] animate-spin shrink-0" />
    case 'failed':
      return <XCircle className="w-3.5 h-3.5 text-rose-500 shrink-0" />
    case 'skipped':
      return <MinusCircle className="w-3.5 h-3.5 text-[#B6C2CF] dark:text-[#424B5C] shrink-0" />
    default:
      return <Circle className="w-3.5 h-3.5 text-[#B6C2CF] dark:text-[#424B5C] shrink-0" />
  }
}

function stepTextClass(state: UpdateStep['state']): string {
  switch (state) {
    case 'done':
      return 'text-[#4F5B76] dark:text-[#A3ADB9]'
    case 'active':
      return 'text-[#1A1F36] dark:text-[#F1F3F6] font-medium'
    case 'failed':
      return 'text-rose-600 dark:text-rose-400 font-medium'
    default:
      return 'text-[#697386] dark:text-[#768191]'
  }
}

// UpdateBanner is the lightweight P2-2 progress surface: it shows the
// rolling-update checklist while the pipeline runs and switches to a
// reconnect hint when the backend drops mid-upgrade. It distinguishes
// ordinary network loss ("down" without upgrade context) from the
// upgrade restart window. On mobile (< md) it defaults to a compact
// summary while keeping errors and key statuses visible, with a toggle
// to expand the full flow.
export function UpdateBanner({ status, nodes, conn, upgradeLikely }: UpdateBannerProps) {
  const [expanded, setExpanded] = useState(false)
  const detailsId = useId()
  const steps = buildUpdateSteps(status, nodes, conn)
  if (steps.length === 0) return null

  const reconnecting = conn === 'down'
  const failedSteps = steps.filter((st) => st.state === 'failed')
  const activeSteps = steps.filter((st) => st.state === 'active')
  const doneCount = steps.filter((st) => st.state === 'done').length
  const totalCount = steps.length
  const errorMessage = status?.last_error?.trim() || ''
  const hasError = failedSteps.length > 0 || Boolean(errorMessage)
  const primaryFailed = failedSteps[0]
  const primaryActive = activeSteps[0]

  const title = reconnecting
    ? upgradeLikely
      ? 'Cordloom 正在更新，服务重启后自动恢复'
      : '与 Cordloom 断开连接，正在自动重连'
    : status?.pending
      ? `Cordloom 正在更新至 ${status.pending.version.startsWith('v') ? status.pending.version : `v${status.pending.version}`}`
      : 'Cordloom 更新进行中'

  const hasNodeBannerItems = nodes.some((n) => n.update?.state)
  const nodeBannerItems = hasNodeBannerItems
    ? nodes.filter((n) => n.update?.state || (n.update && !n.update.capable && n.online))
    : []

  return (
    <div
      role="status"
      data-expanded={expanded ? 'true' : 'false'}
      className="update-banner shrink-0 border-b border-[#E3E8EE] dark:border-[#262B34] bg-white dark:bg-[#14171C] py-2 md:py-2.5 pl-[max(1rem,env(safe-area-inset-left))] pr-[max(1rem,env(safe-area-inset-right))] sm:pl-[max(1.5rem,env(safe-area-inset-left))] sm:pr-[max(1.5rem,env(safe-area-inset-right))] lg:px-6"
    >
      <div className="max-w-5xl mx-auto flex items-start gap-2.5 md:gap-3">
        {reconnecting ? (
          <RefreshCw className="w-4 h-4 mt-0.5 text-[#5469D4] dark:text-[#7A8CF0] animate-spin shrink-0" />
        ) : hasError ? (
          <XCircle className="w-4 h-4 mt-0.5 text-rose-500 shrink-0" />
        ) : (
          <AlertTriangle className="w-4 h-4 mt-0.5 text-amber-500 shrink-0" />
        )}
        <div className="min-w-0 flex-1">
          <div className="flex items-center justify-between gap-2">
            <div className="min-w-0 text-xs font-semibold text-[#1A1F36] dark:text-[#F1F3F6] truncate">{title}</div>
            <button
              type="button"
              onClick={() => setExpanded((prev) => !prev)}
              aria-expanded={expanded}
              aria-controls={detailsId}
              className="update-banner-toggle md:hidden shrink-0 inline-flex items-center gap-1 h-7 px-2 rounded-md border border-[#E3E8EE] dark:border-[#2C333F] bg-[#F7F8FA] dark:bg-[#1A1E25] text-[11px] font-medium text-[#4F5B76] dark:text-[#A3ADB9] hover:text-[#1A1F36] dark:hover:text-[#F1F3F6] cursor-pointer transition-colors"
            >
              <span>{expanded ? '收起详情' : '展开详情'}</span>
              {expanded ? <ChevronUp className="w-3.5 h-3.5 shrink-0" /> : <ChevronDown className="w-3.5 h-3.5 shrink-0" />}
            </button>
          </div>

          <div
            data-testid="update-banner-summary"
            className={`update-banner-summary ${expanded ? 'hidden' : 'flex'} md:hidden mt-1 flex-wrap items-center gap-x-2 gap-y-1 text-[11px] leading-snug`}
          >
            {failedSteps.length > 0 ? (
              <>
                <span className="inline-flex items-center h-4.5 px-1.5 rounded-[4px] bg-rose-50 dark:bg-rose-500/15 border border-rose-200/80 dark:border-rose-500/30 text-[10px] font-semibold text-rose-700 dark:text-rose-300 leading-none">
                  {failedSteps.length} 项失败
                </span>
                {primaryFailed && (
                  <span className="text-rose-600 dark:text-rose-400 font-medium break-words">
                    {primaryFailed.label}
                    {primaryFailed.detail ? ` · ${primaryFailed.detail}` : ''}
                  </span>
                )}
              </>
            ) : primaryActive ? (
              <>
                {reconnecting && (
                  <span className="inline-flex items-center h-4.5 px-1.5 rounded-[4px] bg-[#5469D4]/[0.08] dark:bg-[#7A8CF0]/[0.14] border border-[#5469D4]/20 dark:border-[#7A8CF0]/25 text-[10px] font-medium text-[#3F51B5] dark:text-[#A6B3F7] leading-none">
                    重连中
                  </span>
                )}
                <span className="text-[#1A1F36] dark:text-[#F1F3F6] font-medium">
                  {primaryActive.label}
                  {primaryActive.detail ? (
                    <span className="ml-1 font-mono text-[10px] font-normal text-[#697386] dark:text-[#768191]">
                      {primaryActive.detail}
                    </span>
                  ) : null}
                </span>
                {activeSteps.length > 1 && (
                  <span className="text-[#697386] dark:text-[#768191]">
                    等 {activeSteps.length} 项进行中
                  </span>
                )}
              </>
            ) : (
              <span className="text-[#697386] dark:text-[#768191]">准备中</span>
            )}
            <span className="font-mono tabular-nums text-[10px] text-[#697386] dark:text-[#768191]">
              {doneCount}/{totalCount}
            </span>
          </div>

          {errorMessage && (
            <div
              data-testid="update-banner-error"
              className="mt-1 flex items-start gap-1.5 text-[11px] leading-snug text-rose-600 dark:text-rose-400 break-words"
            >
              <XCircle className="w-3.5 h-3.5 mt-0.5 shrink-0" />
              <span>{errorMessage}</span>
            </div>
          )}

          <div
            id={detailsId}
            data-testid="update-banner-details"
            className={`update-banner-details ${expanded ? 'block' : 'hidden md:block'}`}
          >
            <div className="mt-1.5 flex flex-wrap items-center gap-x-4 gap-y-1">
              {steps.map((st) => (
                <span key={st.key} className={`inline-flex items-center gap-1.5 text-[11px] leading-none ${stepTextClass(st.state)}`}>
                  <StepIcon state={st.state} />
                  <span>{st.label}</span>
                  {st.detail && <span className="font-mono text-[10px] text-[#697386] dark:text-[#768191]">{st.detail}</span>}
                </span>
              ))}
            </div>
            {nodeBannerItems.length > 0 && (
              <div className="mt-2 flex flex-wrap items-center gap-1.5">
                {nodeBannerItems.map((n) => (
                  <span
                    key={n.id}
                    className="inline-flex items-center gap-1.5 h-5 px-2 rounded-[5px] bg-[#F3F5F8] dark:bg-[#1A1E25] border border-[#E3E8EE] dark:border-[#2C333F] text-[11px] leading-none text-[#4F5B76] dark:text-[#A3ADB9]"
                    title={n.update?.detail || nodeStateLabel(n)}
                  >
                    <span className="font-medium text-[#1A1F36] dark:text-[#F1F3F6]">{n.is_local ? 'Hub' : n.name || n.id}</span>
                    <span>{nodeStateLabel(n)}</span>
                    {n.update?.target ? (
                      <span className="font-mono tabular-nums text-[10px] text-[#697386] dark:text-[#768191]">{n.update.target}</span>
                    ) : null}
                  </span>
                ))}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  )
}
