import { beforeEach, describe, expect, it } from 'vitest'
import type { NodeInfo, UpdateStatus } from './types'
import {
  alreadyReloadedFor,
  buildUpdateSteps,
  draftKey,
  loadDraft,
  loadViewState,
  markReloaded,
  nodeStepState,
  nodeStateLabel,
  nodeUpdateActive,
  reloadGuardKey,
  saveDraft,
  saveViewState,
  updatePipelineActive,
  upgradeRestartLikely,
  versionKey,
} from './updateView'

function upd(partial: Partial<UpdateStatus> = {}): UpdateStatus {
  return {
    current_version: 'v0.4.0',
    commit: 'abc1234',
    build_date: '',
    platform: 'linux/amd64',
    run_mode: 'process',
    is_dev: false,
    enabled: true,
    interval_min: 30,
    last_check_at: 0,
    next_check_at: 0,
    checking: false,
    downloading: false,
    last_error: '',
    fail_count: 0,
    last_result: '',
    ...partial,
  }
}

function node(partial: Partial<NodeInfo> = {}): NodeInfo {
  return {
    id: 'n1',
    name: 'worker-1',
    hostname: '',
    os: '',
    arch: '',
    online: true,
    is_local: false,
    ...partial,
  }
}

describe('versionKey / pipeline predicates', () => {
  it('keys builds by version+commit', () => {
    expect(versionKey(upd())).toBe('v0.4.0@abc1234')
    expect(versionKey(upd({ commit: 'def5678' }))).not.toBe(versionKey(upd()))
    expect(versionKey(null)).toBe('')
    expect(versionKey(undefined)).toBe('')
  })

  it('detects pipeline activity and upgrade-restart likelihood', () => {
    expect(updatePipelineActive(null)).toBe(false)
    expect(updatePipelineActive(upd())).toBe(false)
    expect(updatePipelineActive(upd({ pending: { version: 'v0.4.1', path: '', size: 1, notes: '', reason: '' } }))).toBe(true)
    expect(updatePipelineActive(upd({ switching: true }))).toBe(true)
    expect(upgradeRestartLikely(upd({ pending: { version: 'v1', path: '', size: 1, notes: '', reason: '' } }))).toBe(false)
    expect(upgradeRestartLikely(upd({ draining: true }))).toBe(true)
    expect(upgradeRestartLikely(upd({ switching: true }))).toBe(true)
    expect(upgradeRestartLikely(upd({ ready_to_switch: true }))).toBe(true)
  })

  it('detects in-progress node phases only', () => {
    expect(nodeUpdateActive([])).toBe(false)
    expect(nodeUpdateActive([node()])).toBe(false)
    expect(nodeUpdateActive([node({ update: { capable: true, enabled: true, state: 'idle' } })])).toBe(false)
    expect(nodeUpdateActive([node({ update: { capable: true, enabled: true, state: 'switching' } })])).toBe(true)
    expect(nodeUpdateActive([node({ update: { capable: true, enabled: true, state: 'failed' } })])).toBe(false)
  })
})

describe('buildUpdateSteps', () => {
  it('returns no steps when idle and connected', () => {
    expect(buildUpdateSteps(upd(), [node()], 'ok')).toEqual([])
    expect(buildUpdateSteps(null, [], 'ok')).toEqual([])
  })

  it('renders the full checklist during a pending install', () => {
    const s = upd({
      pending: { version: 'v0.4.1', path: '', size: 10, notes: '', reason: '' },
      idle_for_sec: 30,
      idle_window_sec: 60,
    })
    const steps = buildUpdateSteps(s, [node({ is_local: true, version: 'v0.4.0', update: { capable: true, enabled: true, state: 'pending', target: 'v0.4.1' } })], 'ok')
    const keys = steps.map((x) => x.key)
    expect(keys).toEqual(['check', 'download', 'idle', 'node:n1', 'hub-restart'])
    const idle = steps.find((x) => x.key === 'idle')
    expect(idle?.state).toBe('active')
    expect(idle?.detail).toContain('30s')
    expect(idle?.detail).toContain('60s')
    const hub = steps.find((x) => x.key === 'hub-restart')
    expect(hub?.state).toBe('pending')
  })

  it('marks done states through drain/switch and adds reconnect last', () => {
    const s = upd({
      pending: { version: 'v0.4.1', path: '', size: 10, notes: '', reason: '' },
      switching: true,
      ready_to_switch: true,
    })
    const nodes = [
      node({ id: 'w1', name: 'w1', version: 'v0.4.1', update: { capable: true, enabled: true, state: '', target: 'v0.4.1' } }),
      node({ id: 'hub', is_local: true, version: 'v0.4.0', update: { capable: true, enabled: true, state: 'switching' } }),
    ]
    const steps = buildUpdateSteps(s, nodes, 'down')
    const byKey = new Map(steps.map((x) => [x.key, x]))
    expect(byKey.get('idle')?.state).toBe('done')
    expect(byKey.get('node:w1')?.state).toBe('done')
    expect(byKey.get('node:hub')?.state).toBe('active')
    expect(byKey.get('hub-restart')?.state).toBe('active')
    expect(byKey.get('reconnect')?.state).toBe('active')
    // reconnect is always the last step while down
    expect(steps[steps.length - 1].key).toBe('reconnect')
  })

  it('surfaces worker failure and skipped capability', () => {
    const s = upd({ draining: true })
    const nodes = [
      node({ id: 'bad', name: 'bad', update: { capable: true, enabled: true, state: 'failed', detail: 'boom' } }),
      node({ id: 'old', name: 'old', version: 'v0.3.0', update: { capable: false, enabled: false } }),
    ]
    const steps = buildUpdateSteps(s, nodes, 'ok')
    const byKey = new Map(steps.map((x) => [x.key, x]))
    expect(byKey.get('node:bad')?.state).toBe('failed')
    expect(byKey.get('node:bad')?.detail).toBe('boom')
    expect(byKey.get('node:old')?.state).toBe('skipped')
  })

  it('treats offline nodes as pending, not failed', () => {
    const n = node({ online: false, update: { capable: true, enabled: true, state: 'switching' } })
    expect(nodeStepState(n, 'v9')).toBe('pending')
    expect(nodeStateLabel(n)).toBe('离线')
  })

  it('does not report done while the node is still in the held health window', () => {
    // Version already matches the target but the node reports held —
    // the roll is NOT finished until the health hold releases.
    const held = node({
      version: 'v2.0.0',
      update: { capable: true, enabled: true, state: 'held', target: 'v2.0.0' },
    })
    expect(nodeStepState(held, 'v2.0.0')).toBe('active')
    // A genuinely finished node (no phase, version matches) is done.
    const done = node({
      version: 'v2.0.0',
      update: { capable: true, enabled: true, state: '', target: 'v2.0.0' },
    })
    expect(nodeStepState(done, 'v2.0.0')).toBe('done')
  })

  it('nodeStateLabel maps worker phases to Chinese labels', () => {
    expect(nodeStateLabel(node({ update: { capable: true, enabled: true, state: 'held' } }))).toBe('健康检查保护中')
    expect(nodeStateLabel(node({ update: { capable: true, enabled: true, state: 'switching' } }))).toBe('切换版本中')
    expect(nodeStateLabel(node({ online: true }))).toBe('空闲')
    expect(nodeStateLabel(node({ online: false }))).toBe('离线')
  })
})

describe('sessionStorage view state', () => {
  beforeEach(() => {
    sessionStorage.clear()
  })

  it('round-trips view state and rejects garbage', () => {
    expect(loadViewState()).toBeNull()
    saveViewState({ tab: 'settings', threadId: 'th-1', subTab: 'diff', filter: 'running' })
    expect(loadViewState()).toEqual({ tab: 'settings', threadId: 'th-1', subTab: 'diff', filter: 'running' })
    sessionStorage.setItem('cordloom:view:v1', '{bad json')
    expect(loadViewState()).toBeNull()
    sessionStorage.setItem('cordloom:view:v1', '"str"')
    expect(loadViewState()).toBeNull()
    sessionStorage.setItem('cordloom:view:v1', '{}')
    expect(loadViewState()).toEqual({ tab: '', threadId: '', subTab: '', filter: '' })
  })

  it('isolates drafts per thread and clears on empty', () => {
    saveDraft('th-a', 'hello a')
    saveDraft('th-b', 'hello b')
    expect(loadDraft('th-a')).toBe('hello a')
    expect(loadDraft('th-b')).toBe('hello b')
    expect(loadDraft('th-c')).toBe('')
    expect(draftKey('th-a')).toBe('cordloom:draft:th-a')
    saveDraft('th-a', '')
    expect(loadDraft('th-a')).toBe('')
    expect(loadDraft('th-b')).toBe('hello b')
  })

  it('reload guard fires once per build key', () => {
    const key = reloadGuardKey('v0.4.1@abc', 'assets/index-x.js')
    expect(alreadyReloadedFor(key)).toBe(false)
    markReloaded(key)
    expect(alreadyReloadedFor(key)).toBe(true)
    expect(alreadyReloadedFor(reloadGuardKey('v0.4.2@def', 'assets/index-y.js'))).toBe(false)
  })
})
