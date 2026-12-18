import type { NodeInfo, UpdateStatus } from './types'

// updateView.ts — pure helpers for the P2-2 seamless-update UI: progress
// step derivation, connection-state classification and sessionStorage
// persistence keys. Kept framework-free so vitest covers the logic
// without rendering.

export type ConnState = 'ok' | 'down'

export interface UpdateStep {
  key: string
  label: string
  state: 'done' | 'active' | 'pending' | 'failed' | 'skipped'
  detail?: string
}

const IN_PROGRESS_NODE_STATES = new Set([
  'held',
  'checking',
  'downloading',
  'ready',
  'switching',
])

// versionKey identifies a build for change detection: version + commit
// together distinguish rebuilds that reuse a version tag.
export function versionKey(s: Pick<UpdateStatus, 'current_version' | 'commit'> | null | undefined): string {
  if (!s) return ''
  return `${s.current_version}@${s.commit || ''}`
}

// updatePipelineActive reports whether the Hub's own update pipeline is
// doing something a user should see — checking, downloading, a verified
// payload waiting for idle, draining or switching.
export function updatePipelineActive(s: UpdateStatus | null | undefined): boolean {
  if (!s) return false
  return Boolean(s.checking || s.downloading || s.pending || s.draining || s.switching)
}

// upgradeRestartLikely marks the window where a backend disconnect most
// probably IS the upgrade handoff (drain/switch) rather than a network
// blip — used to phrase the reconnect banner.
export function upgradeRestartLikely(s: UpdateStatus | null | undefined): boolean {
  if (!s) return false
  return Boolean(s.switching || s.draining || s.ready_to_switch)
}

// nodeUpdateActive reports whether any listed node is mid-update.
export function nodeUpdateActive(nodes: NodeInfo[] | null | undefined): boolean {
  if (!nodes) return false
  return nodes.some((n) => n.update?.state && IN_PROGRESS_NODE_STATES.has(n.update.state))
}

// updateInProgress is the banner gate: pipeline active on the Hub or any
// worker still reporting an in-flight phase.
export function updateInProgress(s: UpdateStatus | null | undefined, nodes: NodeInfo[] | null | undefined): boolean {
  return updatePipelineActive(s) || nodeUpdateActive(nodes)
}

function semverEq(a: string, b: string): boolean {
  const norm = (v: string) => v.trim().replace(/^v/, '')
  return norm(a) !== '' && norm(a) === norm(b)
}

// nodeStepState folds a node's reported update snapshot into a step
// state. target is the version the roll is moving to (hub pending or the
// node's own reported target).
export function nodeStepState(n: NodeInfo, target: string): UpdateStep['state'] {
  const u = n.update
  if (!n.online) return 'pending'
  if (!u) return 'skipped'
  if (!u.capable) return 'skipped'
  const st = u.state || ''
  const tgt = u.target || target
  // Reported phases win over version equality: a node inside the held
  // health window already runs the target but is NOT done upgrading —
  // showing "done" there would lie about the roll's real progress.
  if (st === 'failed') return 'failed'
  if (st === 'deferred' || st === 'released') return 'pending'
  if (IN_PROGRESS_NODE_STATES.has(st)) return 'active'
  // Idle node with no phase: done only when it already runs the target.
  if (tgt && n.version && semverEq(n.version, tgt)) return 'done'
  return 'pending'
}

const NODE_STATE_LABEL: Record<string, string> = {
  held: '健康检查保护中',
  checking: '检查新版本',
  downloading: '下载校验中',
  ready: '就绪待安装',
  switching: '切换版本中',
  failed: '升级失败',
  deferred: '已推迟',
  released: '已取消',
  pending: '等待升级',
  draining: '排空工作中',
}

export function nodeStateLabel(n: NodeInfo): string {
  if (!n.online) return '离线'
  const st = n.update?.state || ''
  if (st) return NODE_STATE_LABEL[st] || st
  return '空闲'
}

// buildUpdateSteps renders the planner's progress checklist from live
// status + node snapshots. Returns [] when nothing is in flight so the
// banner can stay hidden.
export function buildUpdateSteps(
  s: UpdateStatus | null | undefined,
  nodes: NodeInfo[] | null | undefined,
  conn: ConnState,
): UpdateStep[] {
  const steps: UpdateStep[] = []
  if (!updateInProgress(s, nodes) && conn === 'ok') return steps

  const target = s?.pending?.version || s?.latest?.version || ''

  // 1. Check
  if (s?.checking) {
    steps.push({ key: 'check', label: '检查新版本', state: 'active' })
  } else if (s && (s.last_check_at > 0 || s.latest || s.pending)) {
    steps.push({ key: 'check', label: '检查新版本', state: 'done' })
  } else {
    steps.push({ key: 'check', label: '检查新版本', state: 'pending' })
  }

  // 2. Download + verify (only meaningful when a newer release exists)
  if (!s || s.is_dev) {
    // dev builds never download; skip the step entirely
  } else if (s.pending) {
    steps.push({ key: 'download', label: '下载及签名校验', state: 'done' })
  } else if (s.downloading) {
    steps.push({ key: 'download', label: '下载及签名校验', state: 'active' })
  } else if (s.latest && target) {
    steps.push({ key: 'download', label: '下载及签名校验', state: 'pending' })
  }

  // 3. Idle window (Hub)
  if (s?.draining || s?.switching || s?.ready_to_switch) {
    steps.push({ key: 'idle', label: '系统连续空闲', state: 'done' })
  } else if (s?.pending) {
    const win = s.idle_window_sec || 0
    const have = s.idle_for_sec || 0
    const detail = win > 0 ? `已空闲 ${have}s / 需 ${win}s` : `已空闲 ${have}s`
    steps.push({ key: 'idle', label: '等待系统空闲', state: 'active', detail })
  } else if (s && (s.checking || s.downloading)) {
    steps.push({ key: 'idle', label: '等待系统空闲', state: 'pending' })
  }

  // 4. Per-node rolling upgrade — shown once the roll is underway or a
  //    worker reports an in-flight phase.
  const rollActive =
    Boolean(s?.draining || s?.switching) ||
    (nodes || []).some((n) => n.update?.state && n.update.state !== '')
  if (rollActive && nodes) {
    for (const n of nodes) {
      const u = n.update
      if (!u) continue
      const name = n.is_local ? 'Hub' : n.name || n.id
      const st = nodeStepState(n, target)
      const detail =
        u.detail ||
        (u.target && n.version ? `${n.version} → ${u.target}` : undefined) ||
        (!u.capable && n.online ? '不支持协调更新' : undefined)
      steps.push({
        key: `node:${n.id}`,
        label: `${n.is_local ? 'Hub' : 'Worker'} · ${name}`,
        state: st,
        detail,
      })
    }
  }

  // 5. Hub restart — only when an update context exists; an ordinary
  //    network drop gets the reconnect step alone, not a restart hint.
  if (s?.switching) {
    steps.push({ key: 'hub-restart', label: 'Hub 正在重启', state: 'active' })
  } else if (rollActive) {
    steps.push({ key: 'hub-restart', label: 'Hub 正在重启', state: 'pending' })
  }

  // 6. Reconnect wait — only while the backend is actually unreachable.
  if (conn === 'down') {
    steps.push({ key: 'reconnect', label: '等待服务重新连接', state: 'active' })
  }

  return steps
}

// --- sessionStorage persistence (P2-2 view/draft restore) --------------

const VIEW_KEY = 'cordloom:view:v1'
const RELOAD_KEY = 'cordloom:reloaded-build'
const DRAFT_PREFIX = 'cordloom:draft:'

export interface ViewState {
  tab: string
  threadId: string
  subTab: string
  filter: string
}

function storage(): Storage | null {
  try {
    return typeof sessionStorage === 'undefined' ? null : sessionStorage
  } catch {
    return null
  }
}

export function loadViewState(): ViewState | null {
  const s = storage()
  if (!s) return null
  try {
    const raw = s.getItem(VIEW_KEY)
    if (!raw) return null
    const p = JSON.parse(raw) as Partial<ViewState>
    if (typeof p !== 'object' || p === null) return null
    return {
      tab: typeof p.tab === 'string' ? p.tab : '',
      threadId: typeof p.threadId === 'string' ? p.threadId : '',
      subTab: typeof p.subTab === 'string' ? p.subTab : '',
      filter: typeof p.filter === 'string' ? p.filter : '',
    }
  } catch {
    return null
  }
}

export function saveViewState(v: ViewState): void {
  const s = storage()
  if (!s) return
  try {
    s.setItem(VIEW_KEY, JSON.stringify(v))
  } catch {
    // storage full/blocked — view restore is best-effort
  }
}

export function draftKey(threadId: string): string {
  return `${DRAFT_PREFIX}${threadId}`
}

export function loadDraft(threadId: string): string {
  const s = storage()
  if (!s || !threadId) return ''
  try {
    return s.getItem(draftKey(threadId)) || ''
  } catch {
    return ''
  }
}

export function saveDraft(threadId: string, text: string): void {
  const s = storage()
  if (!s || !threadId) return
  try {
    if (text) s.setItem(draftKey(threadId), text)
    else s.removeItem(draftKey(threadId))
  } catch {
    // best-effort
  }
}

// reloadGuardKey returns the marker proving this build was already
// reloaded for — prevents refresh loops when the version keeps changing
// or the reload itself fails to pick up new assets.
export function reloadGuardKey(version: string, asset: string): string {
  return `${version}|${asset}`
}

export function alreadyReloadedFor(key: string): boolean {
  const s = storage()
  if (!s) return false
  try {
    return s.getItem(RELOAD_KEY) === key
  } catch {
    return false
  }
}

export function markReloaded(key: string): void {
  const s = storage()
  if (!s) return
  try {
    s.setItem(RELOAD_KEY, key)
  } catch {
    // best-effort
  }
}

// pageReloader indirection keeps the post-upgrade reload observable in
// tests — jsdom cannot perform real navigation, so vitest swaps this fn.
export const pageReloader = {
  reload: () => {
    window.location.reload()
  },
}
