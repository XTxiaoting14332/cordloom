import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { storageApi } from './storageApi'

vi.mock('./api', () => ({
  request: vi.fn(),
}))
import { request } from './api'

const mockRequest = vi.mocked(request)

describe('storageApi', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('omits node_id query when nodeId is all or omitted', async () => {
    mockRequest.mockResolvedValueOnce(null)
    const res = await storageApi.overview('all')
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/overview', { signal: undefined })
    expect(res.nodes).toEqual([])
    expect(res.categories).toEqual([])
    expect(res.threads).toEqual([])
    expect(res.total_workspace_bytes).toBe(0)
    expect(res.total_reclaimable_bytes).toBe(0)
  })

  it('encodes node_id for overview and scan', async () => {
    mockRequest.mockResolvedValueOnce({})
    await storageApi.overview('worker 1')
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/overview?node_id=worker%201', { signal: undefined })

    mockRequest.mockResolvedValueOnce({ node_results: [{ node_id: 'w1', ok: true }] })
    const scanRes = await storageApi.scan({ node_id: 'w1' })
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/scan', {
      method: 'POST',
      body: JSON.stringify({ node_id: 'w1' }),
    })
    expect(scanRes.node_results).toEqual([{ node_id: 'w1', ok: true }])
  })

  it('sends preview and confirmed execute requests for deps cleanup', async () => {
    mockRequest.mockResolvedValueOnce({
      preview_id: 'p-1',
      mode: 'deps',
      total_reclaimable_bytes: 1024,
      cleanable_count: 1,
      skipped_count: 0,
      items: [],
    })
    await storageApi.previewCleanup({ thread_ids: ['th-1'] })
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/cleanup/preview', {
      method: 'POST',
      body: JSON.stringify({ thread_ids: ['th-1'], mode: 'deps' }),
    })

    mockRequest.mockResolvedValueOnce({
      freed_bytes: 1024,
      succeeded_count: 1,
      skipped_count: 0,
      failed_count: 0,
      results: [],
    })
    await storageApi.executeCleanup({ preview_id: 'p-1', thread_ids: ['th-1'], confirm: true })
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/cleanup/execute', {
      method: 'POST',
      body: JSON.stringify({ preview_id: 'p-1', thread_ids: ['th-1'], mode: 'deps', confirm: true }),
    })
  })

  it('calls syncback preview and execute endpoints with encoded thread id', async () => {
    mockRequest.mockResolvedValueOnce({
      preview_id: 'sb-1',
      thread_id: 'th/1',
      changed_files: 2,
      has_conflicts: false,
      can_apply: true,
      conflicts: [],
    })
    await storageApi.previewSyncback('th/1')
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/worktrees/th%2F1/syncback/preview', {
      method: 'POST',
    })

    mockRequest.mockResolvedValueOnce({ ok: true, thread_id: 'th/1' })
    await storageApi.executeSyncback('th/1', { preview_id: 'sb-1', confirm: true })
    expect(mockRequest).toHaveBeenCalledWith('/api/storage/worktrees/th%2F1/syncback/execute', {
      method: 'POST',
      body: JSON.stringify({ preview_id: 'sb-1', confirm: true }),
    })
  })
})
