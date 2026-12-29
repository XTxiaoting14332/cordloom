import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { StorageOverviewResponse, StorageScanResponse } from '../types'
import { StorageView } from './StorageView'

vi.mock('../storageApi', () => ({
  storageApi: {
    overview: vi.fn(),
    scan: vi.fn(),
    previewCleanup: vi.fn(),
    executeCleanup: vi.fn(),
    previewSyncback: vi.fn(),
    executeSyncback: vi.fn(),
  },
}))
import { storageApi } from '../storageApi'

const mockStorageApi = vi.mocked(storageApi, true)

const OVERVIEW: StorageOverviewResponse = {
  scanned_at: 1700000000,
  total_workspace_bytes: 2 * 1024 * 1024 * 1024,
  total_reclaimable_bytes: 512 * 1024 * 1024,
  categories: [
    { key: 'managed_local', label: '本地托管工作树', bytes: 1024 * 1024 * 1024, count: 1 },
    { key: 'worktree', label: '远程工作树', bytes: 512 * 1024 * 1024, count: 1 },
    { key: 'deps', label: '依赖目录', bytes: 512 * 1024 * 1024, count: 2 },
  ],
  nodes: [
    {
      node_id: 'local',
      node_name: '本机 (Hub)',
      is_local: true,
      online: true,
      status: 'ok',
      disk_total_bytes: 100 * 1024 * 1024 * 1024,
      disk_used_bytes: 60 * 1024 * 1024 * 1024,
      disk_free_bytes: 40 * 1024 * 1024 * 1024,
      workspace_bytes: 1.5 * 1024 * 1024 * 1024,
      reclaimable_bytes: 512 * 1024 * 1024,
      thread_count: 3,
      categories: [{ key: 'deps', label: '依赖目录', bytes: 512 * 1024 * 1024, count: 2 }],
      scanned_at: 1700000000,
    },
    {
      node_id: 'w-off',
      node_name: '远端构建机',
      is_local: false,
      online: false,
      status: 'offline',
      disk_total_bytes: 0,
      disk_used_bytes: 0,
      disk_free_bytes: 0,
      workspace_bytes: 512 * 1024 * 1024,
      reclaimable_bytes: 0,
      thread_count: 1,
      categories: [],
      error: '心跳超时',
    },
  ],
  threads: [
    {
      thread_id: 'th-clean-1',
      thread_title: '可清理托管任务',
      channel_id: 'ch-1',
      channel_name: '核心后端',
      node_id: 'local',
      node_online: true,
      workspace_type: 'managed_local',
      workspace_path: '/data/wt/th-clean-1',
      branch_name: 'cordloom/th-clean-1',
      total_bytes: 700 * 1024 * 1024,
      reclaimable_bytes: 300 * 1024 * 1024,
      cleanup_targets: [{ name: 'node_modules', bytes: 300 * 1024 * 1024, kind: 'deps' }],
      protected: false,
      can_clean_deps: true,
      syncback_available: true,
      status: 'ok',
    },
    {
      thread_id: 'th-clean-2',
      thread_title: '可清理远程任务',
      channel_id: 'ch-1',
      channel_name: '核心后端',
      node_id: 'local',
      node_online: true,
      workspace_type: 'worktree',
      workspace_path: '/data/wt/th-clean-2',
      total_bytes: 400 * 1024 * 1024,
      reclaimable_bytes: 212 * 1024 * 1024,
      cleanup_targets: [{ name: 'target', bytes: 212 * 1024 * 1024, kind: 'deps' }],
      protected: false,
      can_clean_deps: true,
      status: 'ok',
    },
    {
      thread_id: 'th-prot',
      thread_title: '运行中受保护任务',
      channel_id: 'ch-2',
      channel_name: '前端仓',
      node_id: 'local',
      node_online: true,
      workspace_type: 'dir',
      workspace_path: '/repos/web',
      total_bytes: 500 * 1024 * 1024,
      reclaimable_bytes: 100 * 1024 * 1024,
      protected: true,
      protected_reason: '普通目录直连且任务运行中',
      can_clean_deps: false,
      status: 'protected',
    },
    {
      thread_id: 'th-off',
      thread_title: '离线节点任务',
      channel_id: 'ch-2',
      channel_name: '前端仓',
      node_id: 'w-off',
      node_online: false,
      workspace_type: 'worktree',
      workspace_path: '/remote/wt/th-off',
      total_bytes: 512 * 1024 * 1024,
      reclaimable_bytes: 0,
      protected: false,
      can_clean_deps: false,
      status: 'offline',
      error: '节点连接断开',
    },
  ],
}

beforeEach(() => {
  vi.clearAllMocks()
  mockStorageApi.overview.mockResolvedValue(OVERVIEW)
})

afterEach(cleanup)

describe('StorageView', () => {
  it('renders disk capacity, category breakdown, thread sizes, protected reasons, offline state, and omits auto-gc/sleep toggles', async () => {
    render(<StorageView toast={() => {}} />)

    expect(await screen.findByText('可清理托管任务')).toBeTruthy()
    expect(screen.getByText('节点磁盘容量')).toBeTruthy()
    expect(screen.getByText('工作区分类占用')).toBeTruthy()
    expect(screen.getByText('60.0 GB')).toBeTruthy()
    expect(screen.getByText('100 GB')).toBeTruthy()
    expect(screen.getByText('心跳超时')).toBeTruthy()
    expect(screen.getByText('普通目录直连且任务运行中')).toBeTruthy()
    expect(screen.getByText('节点连接断开')).toBeTruthy()

    // Phase-1 rule: must NOT expose unimplemented auto-reclaim / sleep switches.
    expect(screen.queryByText(/自动回收/)).toBeNull()
    expect(screen.queryByText(/休眠/)).toBeNull()
    expect(screen.queryAllByRole('switch')).toHaveLength(0)

    // Protected & offline checkboxes are disabled.
    expect((screen.getByLabelText('选择会话 运行中受保护任务') as HTMLInputElement).disabled).toBe(true)
    expect((screen.getByLabelText('选择会话 离线节点任务') as HTMLInputElement).disabled).toBe(true)
    expect((screen.getByLabelText('选择会话 可清理托管任务') as HTMLInputElement).disabled).toBe(false)
  })

  it('triggers scan refresh and surfaces partial node failures', async () => {
    const scanRes: StorageScanResponse = {
      ...OVERVIEW,
      node_results: [
        { node_id: 'local', ok: true },
        { node_id: 'w-off', ok: false, error: '远端节点离线' },
      ],
    }
    mockStorageApi.scan.mockResolvedValue(scanRes)
    const toast = vi.fn()

    render(<StorageView toast={toast} />)
    await screen.findByText('可清理托管任务')

    fireEvent.click(screen.getByRole('button', { name: '扫描刷新' }))

    await waitFor(() => expect(mockStorageApi.scan).toHaveBeenCalledWith({ node_id: undefined }))
    expect(await screen.findByText('部分节点扫描失败')).toBeTruthy()
    expect(screen.getByText(/远端节点离线/)).toBeTruthy()
    expect(toast).toHaveBeenCalledWith('扫描完成，1 个节点失败', 'err')
  })

  it('supports batch selection, cleanup preview, explicit double confirmation, and execution summary', async () => {
    mockStorageApi.previewCleanup.mockResolvedValue({
      preview_id: 'prev-1',
      mode: 'deps',
      total_reclaimable_bytes: 512 * 1024 * 1024,
      cleanable_count: 2,
      skipped_count: 0,
      items: [
        {
          thread_id: 'th-clean-1',
          thread_title: '可清理托管任务',
          node_id: 'local',
          workspace_path: '/data/wt/th-clean-1',
          can_clean: true,
          reclaimable_bytes: 300 * 1024 * 1024,
          targets: [{ name: 'node_modules', bytes: 300 * 1024 * 1024 }],
        },
        {
          thread_id: 'th-clean-2',
          thread_title: '可清理远程任务',
          node_id: 'local',
          workspace_path: '/data/wt/th-clean-2',
          can_clean: true,
          reclaimable_bytes: 212 * 1024 * 1024,
          targets: [{ name: 'target', bytes: 212 * 1024 * 1024 }],
        },
      ],
    })
    mockStorageApi.executeCleanup.mockResolvedValue({
      freed_bytes: 300 * 1024 * 1024,
      succeeded_count: 1,
      skipped_count: 0,
      failed_count: 1,
      results: [
        { thread_id: 'th-clean-1', thread_title: '可清理托管任务', status: 'cleaned', freed_bytes: 300 * 1024 * 1024 },
        { thread_id: 'th-clean-2', thread_title: '可清理远程任务', status: 'failed', freed_bytes: 0, error: '权限不足' },
      ],
    })
    const toast = vi.fn()

    render(<StorageView toast={toast} />)
    await screen.findByText('可清理托管任务')

    // Select all eligible rows (only the 2 cleanable ones).
    fireEvent.click(screen.getByLabelText('全选可清理会话'))
    expect(screen.getByText('预览清理所选')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: '预览清理所选' }))

    await waitFor(() =>
      expect(mockStorageApi.previewCleanup).toHaveBeenCalledWith({
        thread_ids: ['th-clean-1', 'th-clean-2'],
        mode: 'deps',
      }),
    )

    const dialog = await screen.findByRole('dialog')
    expect(within(dialog).getByText('依赖清理预览与确认')).toBeTruthy()
    const confirmBtn = within(dialog).getByRole('button', { name: '确认执行清理' }) as HTMLButtonElement
    expect(confirmBtn.disabled).toBe(true)

    fireEvent.click(within(dialog).getByRole('checkbox'))
    expect(confirmBtn.disabled).toBe(false)

    fireEvent.click(confirmBtn)
    await waitFor(() =>
      expect(mockStorageApi.executeCleanup).toHaveBeenCalledWith({
        preview_id: 'prev-1',
        thread_ids: ['th-clean-1', 'th-clean-2'],
        mode: 'deps',
        confirm: true,
      }),
    )

    expect(await screen.findByText(/依赖清理结果：已释放 300 MB/)).toBeTruthy()
    expect(screen.getByText(/权限不足/)).toBeTruthy()
    expect(toast).toHaveBeenCalledWith('清理完成：成功 1 项，失败 1 项', 'err')
  })

  it('blocks syncback confirmation when conflicts are detected', async () => {
    mockStorageApi.previewSyncback.mockResolvedValue({
      preview_id: 'sb-conflict',
      thread_id: 'th-clean-1',
      node_id: 'local',
      source_path: '/data/wt/th-clean-1',
      target_path: '/repos/core',
      changed_files: 2,
      has_conflicts: true,
      can_apply: false,
      block_reason: '存在 1 处内容冲突',
      conflicts: [{ path: 'src/index.ts', type: 'content', detail: '双方修改了同一行' }],
    })

    render(<StorageView toast={() => {}} />)
    await screen.findByText('可清理托管任务')

    fireEvent.click(screen.getByRole('button', { name: '回源预览' }))

    const dialog = await screen.findByRole('dialog')
    expect(await within(dialog).findByText('src/index.ts')).toBeTruthy()
    expect(within(dialog).getByText('内容冲突')).toBeTruthy()
    expect(within(dialog).getByText('双方修改了同一行')).toBeTruthy()
    expect((within(dialog).getByRole('button', { name: '确认回源' }) as HTMLButtonElement).disabled).toBe(true)
    expect(mockStorageApi.executeSyncback).not.toHaveBeenCalled()
  })

  it('allows explicit manual syncback when preview has no conflicts', async () => {
    mockStorageApi.previewSyncback.mockResolvedValue({
      preview_id: 'sb-ok',
      thread_id: 'th-clean-1',
      node_id: 'local',
      source_path: '/data/wt/th-clean-1',
      target_path: '/repos/core',
      changed_files: 1,
      ahead_commits: 1,
      has_conflicts: false,
      can_apply: true,
      conflicts: [],
      stat: '1 file changed, 2 insertions(+)',
      patch: 'diff --git a/a.txt b/a.txt\nindex 111..222 100644\n--- a/a.txt\n+++ b/a.txt\n@@ -1 +1,2 @@\n hello\n+world\n',
    })
    mockStorageApi.executeSyncback.mockResolvedValue({
      ok: true,
      thread_id: 'th-clean-1',
      applied_files: 1,
      commit_sha: 'abcdef123456',
      message: '已成功回源至原目录',
    })
    const toast = vi.fn()

    render(<StorageView toast={toast} />)
    await screen.findByText('可清理托管任务')

    fireEvent.click(screen.getByRole('button', { name: '回源预览' }))

    const dialog = await screen.findByRole('dialog')
    expect(await within(dialog).findByText('可安全回源')).toBeTruthy()
    const applyBtn = within(dialog).getByRole('button', { name: '确认回源' }) as HTMLButtonElement
    expect(applyBtn.disabled).toBe(true)

    fireEvent.click(within(dialog).getByRole('checkbox'))
    expect(applyBtn.disabled).toBe(false)

    fireEvent.click(applyBtn)
    await waitFor(() =>
      expect(mockStorageApi.executeSyncback).toHaveBeenCalledWith('th-clean-1', {
        preview_id: 'sb-ok',
        confirm: true,
      }),
    )
    expect(await within(dialog).findByText('已成功回源至原目录')).toBeTruthy()
    expect(toast).toHaveBeenCalledWith('已成功回源至原目录', 'ok')
  })

  it('shows global error banner with retry when overview fetch fails', async () => {
    mockStorageApi.overview.mockRejectedValueOnce(new Error('服务暂不可用'))
    render(<StorageView toast={() => {}} />)

    expect(await screen.findByText('服务暂不可用')).toBeTruthy()
    fireEvent.click(screen.getByRole('button', { name: '重试' }))
    expect(await screen.findByText('可清理托管任务')).toBeTruthy()
  })

  it('keeps header compact and sticky, moves long description out, and stacks batch action bar cleanly', async () => {
    const origResizeObserver = globalThis.ResizeObserver
    const observerCallbacks: ResizeObserverCallback[] = []
    class MockResizeObserver {
      constructor(cb: ResizeObserverCallback) {
        observerCallbacks.push(cb)
      }
      observe() {}
      disconnect() {}
      unobserve() {}
    }
    globalThis.ResizeObserver = MockResizeObserver as unknown as typeof ResizeObserver

    try {
      const { unmount } = render(<StorageView toast={() => {}} />)
      await screen.findByText('可清理托管任务')

      const root = screen.getByTestId('storage-view')
      expect(root.className).toContain('overflow-y-visible')
      expect(root.className).toContain('md:overflow-y-auto')
      expect(root.className).toContain('[@media(min-width:768px)_and_(max-width:1023px)_and_(max-height:500px)]:overflow-y-visible')
      expect(root.className).not.toContain('overflow-hidden')
      expect(root.className).not.toContain('overflow-x-hidden')

      const header = screen.getByTestId('storage-sticky-header')
      expect(header.className).toContain('app-sticky-bar')
      expect(header.parentElement).toBe(root)
      expect(within(header).getByRole('heading', { name: '存储管理' })).toBeTruthy()
      expect(within(header).getByRole('combobox')).toBeTruthy()
      expect(within(header).getByRole('button', { name: '扫描刷新' })).toBeTruthy()
      expect(within(header).queryByText(/查看节点磁盘容量/)).toBeNull()

      const rectSpy = vi.spyOn(header, 'getBoundingClientRect').mockReturnValue({
        height: 52.3,
        width: 375,
        top: 0,
        left: 0,
        right: 375,
        bottom: 52.3,
        x: 0,
        y: 0,
        toJSON: () => ({}),
      })
      observerCallbacks.forEach((cb) => cb([], {} as ResizeObserver))
      expect(root.style.getPropertyValue('--storage-sticky-header-h')).toBe('53px')

      fireEvent.click(screen.getByLabelText('选择会话 可清理托管任务'))
      const batchBar = screen.getByTestId('storage-batch-bar')
      expect(batchBar.className).toContain('sticky')
      expect(batchBar.className).toContain('z-[var(--app-z-in-page-sticky)]')
      expect(batchBar.style.top).toBe('calc(var(--app-sticky-top, 0px) + var(--storage-sticky-header-h, 0px))')

      rectSpy.mockRestore()
      unmount()
      expect(root.style.getPropertyValue('--storage-sticky-header-h')).toBe('')
    } finally {
      globalThis.ResizeObserver = origResizeObserver
    }
  })
})
