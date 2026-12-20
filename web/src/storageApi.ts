import { request } from './api'
import type {
  StorageCleanupExecuteRequest,
  StorageCleanupExecuteResponse,
  StorageCleanupPreviewRequest,
  StorageCleanupPreviewResponse,
  StorageOverviewResponse,
  StorageScanRequest,
  StorageScanResponse,
  WorktreeSyncbackExecuteRequest,
  WorktreeSyncbackExecuteResponse,
  WorktreeSyncbackPreviewResponse,
} from './types'

// Centralized REST client for Phase-1 storage management and managed local
// worktree manual syncback. Full request/response contract is documented in
// web/src/STORAGE_API_CONTRACT.md for integration alignment.

function normalizeOverview(r: Partial<StorageOverviewResponse> | null | undefined): StorageOverviewResponse {
  return {
    scanned_at: r?.scanned_at,
    nodes: Array.isArray(r?.nodes) ? r.nodes : [],
    categories: Array.isArray(r?.categories) ? r.categories : [],
    threads: Array.isArray(r?.threads) ? r.threads : [],
    total_workspace_bytes: Number(r?.total_workspace_bytes) || 0,
    total_reclaimable_bytes: Number(r?.total_reclaimable_bytes) || 0,
  }
}

export const storageApi = {
  overview: async (nodeId?: string, opts?: { signal?: AbortSignal }): Promise<StorageOverviewResponse> => {
    const qs = nodeId && nodeId !== 'all' ? `?node_id=${encodeURIComponent(nodeId)}` : ''
    const r = await request<Partial<StorageOverviewResponse> | null>(`/api/storage/overview${qs}`, {
      signal: opts?.signal,
    })
    return normalizeOverview(r)
  },

  scan: async (body: StorageScanRequest = {}): Promise<StorageScanResponse> => {
    const payload: StorageScanRequest = {}
    if (body.node_id && body.node_id !== 'all') payload.node_id = body.node_id
    const r = await request<Partial<StorageScanResponse> | null>('/api/storage/scan', {
      method: 'POST',
      body: JSON.stringify(payload),
    })
    return {
      ...normalizeOverview(r),
      node_results: Array.isArray(r?.node_results) ? r.node_results : undefined,
    }
  },

  previewCleanup: async (body: StorageCleanupPreviewRequest): Promise<StorageCleanupPreviewResponse> => {
    const r = await request<Partial<StorageCleanupPreviewResponse> | null>('/api/storage/cleanup/preview', {
      method: 'POST',
      body: JSON.stringify({
        thread_ids: body.thread_ids,
        mode: body.mode || 'deps',
      }),
    })
    return {
      preview_id: r?.preview_id,
      mode: r?.mode || body.mode || 'deps',
      total_reclaimable_bytes: Number(r?.total_reclaimable_bytes) || 0,
      cleanable_count: Number(r?.cleanable_count) || 0,
      skipped_count: Number(r?.skipped_count) || 0,
      items: Array.isArray(r?.items) ? r.items : [],
      warnings: Array.isArray(r?.warnings) ? r.warnings : undefined,
      created_at: r?.created_at,
    }
  },

  executeCleanup: async (body: StorageCleanupExecuteRequest): Promise<StorageCleanupExecuteResponse> => {
    const r = await request<Partial<StorageCleanupExecuteResponse> | null>('/api/storage/cleanup/execute', {
      method: 'POST',
      body: JSON.stringify({
        preview_id: body.preview_id,
        thread_ids: body.thread_ids,
        mode: body.mode || 'deps',
        confirm: true,
      }),
    })
    return {
      freed_bytes: Number(r?.freed_bytes) || 0,
      succeeded_count: Number(r?.succeeded_count) || 0,
      skipped_count: Number(r?.skipped_count) || 0,
      failed_count: Number(r?.failed_count) || 0,
      results: Array.isArray(r?.results) ? r.results : [],
    }
  },

  previewSyncback: async (threadId: string): Promise<WorktreeSyncbackPreviewResponse> => {
    const r = await request<Partial<WorktreeSyncbackPreviewResponse> | null>(
      `/api/storage/worktrees/${encodeURIComponent(threadId)}/syncback/preview`,
      { method: 'POST' },
    )
    return {
      preview_id: r?.preview_id,
      thread_id: r?.thread_id || threadId,
      thread_title: r?.thread_title,
      node_id: r?.node_id || '',
      source_path: r?.source_path || '',
      source_branch: r?.source_branch,
      target_path: r?.target_path || '',
      target_ref: r?.target_ref,
      source_dirty: r?.source_dirty,
      target_dirty: r?.target_dirty,
      ahead_commits: r?.ahead_commits,
      changed_files: Number(r?.changed_files) || 0,
      has_conflicts: Boolean(r?.has_conflicts),
      can_apply: Boolean(r?.can_apply),
      block_reason: r?.block_reason,
      conflicts: Array.isArray(r?.conflicts) ? r.conflicts : [],
      stat: r?.stat,
      patch: r?.patch,
      truncated: r?.truncated,
      created_at: r?.created_at,
    }
  },

  executeSyncback: async (
    threadId: string,
    body: WorktreeSyncbackExecuteRequest,
  ): Promise<WorktreeSyncbackExecuteResponse> => {
    const r = await request<Partial<WorktreeSyncbackExecuteResponse> | null>(
      `/api/storage/worktrees/${encodeURIComponent(threadId)}/syncback/execute`,
      {
        method: 'POST',
        body: JSON.stringify({
          preview_id: body.preview_id,
          confirm: true,
        }),
      },
    )
    return {
      ok: Boolean(r?.ok),
      thread_id: r?.thread_id || threadId,
      applied_files: r?.applied_files,
      commit_sha: r?.commit_sha,
      message: r?.message,
      conflicts: Array.isArray(r?.conflicts) ? r.conflicts : undefined,
      error: r?.error,
    }
  },
}
