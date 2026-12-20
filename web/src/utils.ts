export function fmtRelTime(unixSec?: number): string {
  if (!unixSec) return '-'
  const diff = Math.max(0, Math.floor(Date.now() / 1000 - unixSec))
  if (diff < 60) return '刚刚'
  if (diff < 3600) return `${Math.floor(diff / 60)} 分钟前`
  if (diff < 86400) return `${Math.floor(diff / 3600)} 小时前`
  return `${Math.floor(diff / 86400)} 天前`
}

export function fmtTime(unixSec?: number): string {
  if (!unixSec) return '-'
  return new Date(unixSec * 1000).toLocaleString('zh-CN', {
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  })
}

export function fmtDuration(ms?: number): string {
  if (!ms || ms <= 0) return '-'
  if (ms < 1000) return `${ms}ms`
  const sec = ms / 1000
  if (sec < 60) return `${sec.toFixed(1)}s`
  const m = Math.floor(sec / 60)
  const s = Math.round(sec % 60)
  return `${m}m ${s}s`
}

export function fmtBytes(bytes?: number): string {
  if (bytes === undefined || bytes === null || !Number.isFinite(bytes) || bytes <= 0) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB', 'TB']
  let val = bytes
  let idx = 0
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024
    idx += 1
  }
  if (idx === 0) return `${Math.round(val)} B`
  return `${val >= 100 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[idx]}`
}

export function effortLabel(level: string): string {
  const map: Record<string, string> = {
    minimal: '极低 (Minimal)',
    low: '低 (Low)',
    medium: '中 (Medium)',
    high: '高 (High)',
    xhigh: '极高 (XHigh)',
    max: '最高 (Max)',
    ultra: '极限 (Ultra)',
    persistent: '持续深入 (Persistent)',
  }
  return map[level.toLowerCase()] || level
}

export function modeLabel(mode: string): string {
  const map: Record<string, string> = {
    plan: '只读规划',
    'accept-edits': '工作区编辑',
    auto: '自动放行',
  }
  return map[mode] || mode
}

export function threadStatusMeta(
  status: string,
  running?: boolean,
): { label: string; tone: 'sky' | 'emerald' | 'amber' | 'neutral' } {
  if (status === 'done') return { label: '已完成', tone: 'emerald' }
  if (status === 'stopped') return { label: '已停止', tone: 'neutral' }
  if (status === 'waiting_human') return { label: '等待人工', tone: 'amber' }
  if (status === 'paused') return { label: '已暂停', tone: 'neutral' }
  if (status === 'outcome_unknown') return { label: '结果未知', tone: 'amber' }
  if (running === false) return { label: '空闲', tone: 'neutral' }
  return { label: '进行中', tone: 'sky' }
}

export function runStatusMeta(status: string): { label: string; tone: 'sky' | 'emerald' | 'amber' | 'red' | 'neutral' } {
  switch (status) {
    case 'done':
      return { label: '完成', tone: 'emerald' }
    case 'running':
      return { label: '运行中', tone: 'sky' }
    case 'queued':
      return { label: '排队中', tone: 'neutral' }
    case 'waiting_approval':
      return { label: '等待审批', tone: 'amber' }
    case 'cancelled':
      return { label: '已取消', tone: 'neutral' }
    case 'interrupted':
      return { label: '已中断', tone: 'amber' }
    case 'outcome_unknown':
      return { label: '结果未知', tone: 'amber' }
    case 'confirmed_done':
      return { label: '已确认', tone: 'emerald' }
    case 'retried':
      return { label: '已重试', tone: 'neutral' }
    default:
      return { label: status || '失败', tone: 'red' }
  }
}

export function wfRunStatusMeta(status: string): { label: string; tone: 'sky' | 'emerald' | 'amber' | 'red' | 'neutral' } {
  switch (status) {
    case 'success':
      return { label: '通过', tone: 'emerald' }
    case 'running':
      return { label: '运行中', tone: 'sky' }
    case 'queued':
      return { label: '排队中', tone: 'neutral' }
    case 'failed':
      return { label: '失败', tone: 'red' }
    case 'timeout':
      return { label: '超时', tone: 'amber' }
    case 'cancelled':
      return { label: '已取消', tone: 'neutral' }
    case 'interrupted':
      return { label: '已中断', tone: 'amber' }
    default:
      return { label: status || '异常', tone: 'red' }
  }
}

export function approvalStatusMeta(status: string): { label: string; tone: 'emerald' | 'amber' | 'red' | 'neutral' } {
  switch (status) {
    case 'approved':
      return { label: '已批准', tone: 'emerald' }
    case 'pending':
      return { label: '待批准', tone: 'amber' }
    case 'rejected':
      return { label: '已拒绝', tone: 'red' }
    case 'timeout':
      return { label: '已超时', tone: 'neutral' }
    case 'cancelled':
      return { label: '已取消', tone: 'neutral' }
    default:
      return { label: status, tone: 'neutral' }
  }
}

export function isAPIRuntime(rtId: string): boolean {
  return rtId === 'openai' || rtId === 'anthropic' || rtId === 'gemini'
}

// isNewerVersion compares stable "vX.Y.Z" release tags numerically.
// Anything unparseable, equal, a downgrade, or a pre-release candidate
// counts as not-newer — mirroring the backend's fail-closed rule.
export function isNewerVersion(candidate: string, current: string): boolean {
  const parse = (v: string): number[] | null => {
    const core = v.trim().replace(/^v/, '')
    if (core.includes('-')) return null // pre-releases never count as newer
    const parts = core.split('+')[0].split('.').map(Number)
    return parts.length === 3 && parts.every((n) => Number.isFinite(n)) ? parts : null
  }
  const a = parse(candidate)
  const b = parse(current)
  if (!a || !b) return false
  for (let i = 0; i < 3; i++) {
    if (a[i] !== b[i]) return a[i] > b[i]
  }
  return false
}
