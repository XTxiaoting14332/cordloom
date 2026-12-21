import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it } from 'vitest'
import type { NodeInfo, UpdateStatus } from '../types'
import { UpdateBanner } from './UpdateBanner'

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
    os: 'linux',
    arch: 'amd64',
    online: true,
    is_local: false,
    version: 'v0.4.0',
    ...partial,
  }
}

afterEach(() => {
  cleanup()
})

describe('UpdateBanner mobile compact & expandable layout', () => {
  it('renders nothing when no update or reconnect is active', () => {
    const { container } = render(<UpdateBanner status={upd()} nodes={[node()]} conn="ok" upgradeLikely={false} />)
    expect(container.firstChild).toBeNull()
  })

  it('defaults to a compact summary on mobile and expands/collapses full details', () => {
    const status = upd({
      pending: { version: 'v0.4.1', path: '', size: 10, notes: '', reason: '' },
      idle_for_sec: 30,
      idle_window_sec: 60,
    })
    const nodes = [
      node({
        id: 'w1',
        name: 'worker-alpha',
        update: { capable: true, enabled: true, state: 'pending', target: 'v0.4.1' },
      }),
    ]

    render(<UpdateBanner status={status} nodes={nodes} conn="ok" upgradeLikely={false} />)

    const toggle = screen.getByRole('button', { name: '展开详情' })
    expect(toggle.getAttribute('aria-expanded')).toBe('false')
    expect(toggle.className).toContain('md:hidden')

    const summary = screen.getByTestId('update-banner-summary')
    expect(summary.className).toContain('flex')
    expect(summary.className).toContain('md:hidden')
    expect(summary.textContent).toContain('等待系统空闲')
    expect(summary.textContent).toContain('已空闲 30s / 需 60s')
    expect(summary.textContent).toContain('2/5')

    const details = screen.getByTestId('update-banner-details')
    expect(details.className).toContain('hidden')
    expect(details.className).toContain('md:block')
    expect(toggle.getAttribute('aria-controls')).toBe(details.id)

    fireEvent.click(toggle)
    expect(toggle.getAttribute('aria-expanded')).toBe('true')
    expect(toggle.textContent).toContain('收起详情')
    expect(summary.className).toContain('hidden')
    expect(details.className).toContain('block')
    expect(details.textContent).toContain('worker-alpha')

    fireEvent.click(toggle)
    expect(toggle.getAttribute('aria-expanded')).toBe('false')
    expect(toggle.textContent).toContain('展开详情')
    expect(details.className).toContain('hidden')
    expect(details.className).toContain('md:block')
  })

  it('keeps reconnecting status visible in the compact summary', () => {
    render(<UpdateBanner status={upd({ switching: true })} nodes={[]} conn="down" upgradeLikely={true} />)

    const summary = screen.getByTestId('update-banner-summary')
    expect(screen.getByText('Cordloom 正在更新，服务重启后自动恢复')).toBeTruthy()
    expect(summary.textContent).toContain('重连中')
    expect(summary.textContent).toContain('Hub 正在重启')
    expect(summary.textContent).toContain('等 2 项进行中')
  })

  it('surfaces failed steps and last_error even when collapsed on mobile', () => {
    const status = upd({
      draining: true,
      last_error: '校验签名超时，请稍后重试',
    })
    const nodes = [
      node({
        id: 'bad',
        name: 'worker-bad',
        update: { capable: true, enabled: true, state: 'failed', detail: 'checksum mismatch' },
      }),
    ]

    render(<UpdateBanner status={status} nodes={nodes} conn="ok" upgradeLikely={true} />)

    const summary = screen.getByTestId('update-banner-summary')
    expect(summary.textContent).toContain('1 项失败')
    expect(summary.textContent).toContain('Worker · worker-bad')
    expect(summary.textContent).toContain('checksum mismatch')

    const errBox = screen.getByTestId('update-banner-error')
    expect(errBox.textContent).toContain('校验签名超时，请稍后重试')

    const details = screen.getByTestId('update-banner-details')
    expect(details.className).toContain('hidden')
    expect(details.className).toContain('md:block')

    // Error stays visible after expanding details as well
    fireEvent.click(screen.getByRole('button', { name: '展开详情' }))
    expect(screen.getByTestId('update-banner-error').textContent).toContain('校验签名超时，请稍后重试')
  })
})
