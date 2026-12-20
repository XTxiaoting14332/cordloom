import type {
  Agent,
  Approval,
  Channel,
  ChannelMemoryResponse,
  DeleteThreadResponse,
  DiscordRolesOverview,
  GuildSyncResult,
  HealthResponse,
  ModelListResult,
  NodeInfo,
  NodeLoad,
  OverviewResponse,
  PendingCleanup,
  RemoteRoleInfo,
  Run,
  RuntimeInfo,
  SettingsMap,
  SubmitTaskBoardRequest,
  SubmitTaskBoardResponse,
  Thread,
  ThreadBatchWithStats,
  ThreadDiffResponse,
  ThreadMessage,
  TaskGraph,
  UpdateStatus,
  WorkflowRun,
  WorkspaceInspectResult,
} from './types'

export class ApiError extends Error {
  status: number
  constructor(message: string, status: number) {
    super(message)
    this.status = status
  }
}

let onUnauthorizedHandler: (() => void) | null = null

export function setOnUnauthorized(fn: () => void) {
  onUnauthorizedHandler = fn
}

export interface Page<T> {
  items: T[]
  hasMore: boolean
  nextCursor: string
}

interface RawResponse {
  res: Response
  data: unknown
}

async function requestRaw(path: string, init: RequestInit = {}): Promise<RawResponse> {
  const headers: Record<string, string> = {
    ...(init.headers as Record<string, string> | undefined),
  }
  if (init.body && !(init.body instanceof FormData) && !headers['Content-Type']) {
    headers['Content-Type'] = 'application/json'
  }
  const res = await fetch(path, { ...init, headers })
  const text = await res.text()
  let data: unknown = null
  if (text) {
    try {
      data = JSON.parse(text)
    } catch {
      data = null
    }
  }
  if (res.status === 401) {
    onUnauthorizedHandler?.()
  }
  if (!res.ok) {
    const msg =
      (data && typeof data === 'object' && 'error' in data && typeof (data as { error: unknown }).error === 'string'
        ? (data as { error: string }).error
        : '') ||
      text ||
      `HTTP ${res.status}`
    throw new ApiError(msg, res.status)
  }
  return { res, data }
}

export async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const { data } = await requestRaw(path, init)
  return data as T
}

// requestPage calls a paginated list endpoint whose body stays a JSON array;
// pagination metadata travels in X-Has-More / X-Next-Cursor response headers.
async function requestPage<T>(path: string, init: RequestInit = {}): Promise<Page<T>> {
  const { res, data } = await requestRaw(path, init)
  const items = Array.isArray(data) ? (data as T[]) : []
  return {
    items,
    hasMore: res.headers.get('X-Has-More') === 'true',
    nextCursor: res.headers.get('X-Next-Cursor') || '',
  }
}

function pageQuery(params: Record<string, string | number | undefined>): string {
  const qs = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') qs.set(k, String(v))
  }
  const s = qs.toString()
  return s ? `?${s}` : ''
}

export const api = {
  health: () => request<HealthResponse>('/api/health'),
  login: (token: string) => request<{ ok: boolean }>('/api/login', { method: 'POST', body: JSON.stringify({ token }) }),
  logout: () => request<{ ok: boolean }>('/api/logout', { method: 'POST' }),

  overview: async (): Promise<OverviewResponse> => {
    const r = await request<Partial<OverviewResponse> | null>('/api/overview')
    return {
      queue: r?.queue || { active_slots: 0, max_concurrent: 1, threads: [] },
      auth_health: r?.auth_health || {},
    }
  },
  runtimes: async (nodeId?: string): Promise<RuntimeInfo[]> => {
    const qs = nodeId && nodeId !== 'all' ? `?node_id=${encodeURIComponent(nodeId)}` : ''
    const r = await request<RuntimeInfo[] | null>(`/api/runtimes${qs}`)
    return Array.isArray(r) ? r : []
  },
  nodes: async (): Promise<NodeInfo[]> => {
    const r = await request<NodeInfo[] | null>('/api/nodes')
    return Array.isArray(r) ? r : []
  },
  nodesLoad: async (): Promise<NodeLoad[]> => {
    const r = await request<NodeLoad[] | null>('/api/nodes/load')
    return Array.isArray(r) ? r : []
  },
  runtimeModels: async (rtId: string, refresh = false, nodeId?: string): Promise<ModelListResult> => {
    const qs = new URLSearchParams()
    if (refresh) qs.set('refresh', '1')
    if (nodeId && nodeId !== 'all') qs.set('node_id', nodeId)
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    const r = await request<Partial<ModelListResult> | null>(
      `/api/runtimes/${encodeURIComponent(rtId)}/models${suffix}`,
    )
    return {
      runtime: r?.runtime || rtId,
      models: Array.isArray(r?.models) ? r.models : [],
      default_model: r?.default_model,
      default_efforts: Array.isArray(r?.default_efforts) ? r.default_efforts : undefined,
      default_effort: r?.default_effort,
      cached: Boolean(r?.cached),
      error: r?.error,
    }
  },
  probeRuntimeModels: async (
    rtId: string,
    body: { api_base_url: string; api_key: string; agent_id?: string },
  ): Promise<ModelListResult> => {
    const r = await request<Partial<ModelListResult> | null>(`/api/runtimes/${encodeURIComponent(rtId)}/models`, {
      method: 'POST',
      body: JSON.stringify(body),
    })
    return {
      runtime: r?.runtime || rtId,
      models: Array.isArray(r?.models) ? r.models : [],
      default_model: r?.default_model,
      default_efforts: Array.isArray(r?.default_efforts) ? r.default_efforts : undefined,
      default_effort: r?.default_effort,
      cached: Boolean(r?.cached),
      error: r?.error,
    }
  },

  agents: async (): Promise<Agent[]> => {
    const r = await request<Agent[] | null>('/api/agents')
    return Array.isArray(r) ? r : []
  },
  createAgent: (a: Partial<Agent>) => request<Agent>('/api/agents', { method: 'POST', body: JSON.stringify(a) }),
  uploadAvatar: (file: File) => {
    const fd = new FormData()
    fd.append('file', file)
    return request<{ url: string }>('/api/avatars', { method: 'POST', body: fd })
  },
  updateAgent: (id: string, body: Partial<Agent> & { clear_api_key?: boolean }) =>
    request<Agent>(`/api/agents/${encodeURIComponent(id)}`, { method: 'PUT', body: JSON.stringify(body) }),
  deleteAgent: (id: string, opts?: { force?: boolean; reassignTo?: string }) => {
    const qs = new URLSearchParams()
    if (opts?.force) qs.set('force', '1')
    if (opts?.reassignTo) qs.set('reassign_to', opts.reassignTo)
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return request<{ ok: boolean }>(`/api/agents/${encodeURIComponent(id)}${suffix}`, { method: 'DELETE' })
  },

  channels: async (): Promise<Channel[]> => {
    const r = await request<Channel[] | null>('/api/channels')
    return Array.isArray(r) ? r : []
  },
  createChannel: (c: Partial<Channel>) => request<Channel>('/api/channels', { method: 'POST', body: JSON.stringify(c) }),
  updateChannel: (id: string, c: Partial<Channel>) =>
    request<Channel>(`/api/channels/${encodeURIComponent(id)}`, { method: 'PUT', body: JSON.stringify(c) }),
  deleteChannel: (id: string) => request<{ ok: boolean }>(`/api/channels/${encodeURIComponent(id)}`, { method: 'DELETE' }),
  resetWebhook: (id: string) =>
    request<{ ok: boolean }>(`/api/channels/${encodeURIComponent(id)}/reset-webhook`, { method: 'POST' }),
  channelMemory: (id: string) => request<ChannelMemoryResponse>(`/api/channels/${encodeURIComponent(id)}/memory`),
  saveChannelMemory: (id: string, content: string) =>
    request<{ ok: boolean }>(`/api/channels/${encodeURIComponent(id)}/memory`, {
      method: 'PUT',
      body: JSON.stringify({ content }),
    }),
  inspectWorkspacePath: (path: string, nodeId?: string, localWorktreeEnabled?: boolean) => {
    const qs = new URLSearchParams({ path })
    if (nodeId && nodeId !== 'local') qs.set('node_id', nodeId)
    if (localWorktreeEnabled) qs.set('local_worktree_enabled', 'true')
    return request<WorkspaceInspectResult>(`/api/workspace/inspect?${qs.toString()}`)
  },

  threads: (opts?: { limit?: number; cursor?: string; signal?: AbortSignal }) =>
    requestPage<Thread>(`/api/threads${pageQuery({ limit: opts?.limit, cursor: opts?.cursor })}`, { signal: opts?.signal }),
  threadMessages: (id: string, opts?: { limit?: number; beforeId?: number | string; signal?: AbortSignal }) =>
    requestPage<ThreadMessage>(
      `/api/threads/${encodeURIComponent(id)}/messages${pageQuery({ limit: opts?.limit, before_id: opts?.beforeId })}`,
      { signal: opts?.signal },
    ),
  sendThreadMessage: (id: string, content: string) =>
    request<{ ok: boolean }>(`/api/threads/${encodeURIComponent(id)}/messages`, {
      method: 'POST',
      body: JSON.stringify({ content }),
    }),
  threadDiff: (id: string, opts?: { signal?: AbortSignal }) =>
    request<ThreadDiffResponse>(`/api/threads/${encodeURIComponent(id)}/diff`, { signal: opts?.signal }),
  threadBatches: (id: string, opts?: { signal?: AbortSignal }) =>
    request<ThreadBatchWithStats[]>(`/api/threads/${encodeURIComponent(id)}/batches`, { signal: opts?.signal }),
  threadTaskGraphs: (id: string, opts?: { signal?: AbortSignal }) =>
    request<TaskGraph[]>(`/api/threads/${encodeURIComponent(id)}/task-graphs`, { signal: opts?.signal }),
  submitTaskBoard: (id: string, payload: SubmitTaskBoardRequest) =>
    request<SubmitTaskBoardResponse>(`/api/threads/${encodeURIComponent(id)}/task-board`, {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
  threadWorkflowRuns: (id: string, opts?: { signal?: AbortSignal }) =>
    request<WorkflowRun[]>(`/api/threads/${encodeURIComponent(id)}/workflow-runs`, { signal: opts?.signal }),
  stopThread: (id: string) => request<{ stopped: boolean }>(`/api/threads/${encodeURIComponent(id)}/stop`, { method: 'POST' }),
  resetThread: (id: string) => request<{ ok: boolean }>(`/api/threads/${encodeURIComponent(id)}/reset`, { method: 'POST' }),
  updateThreadNode: (id: string, nodeId: string) =>
    request<Thread>(`/api/threads/${encodeURIComponent(id)}/node`, {
      method: 'PUT',
      body: JSON.stringify({ node_id: nodeId }),
    }),
  retryUnknownThread: (id: string) =>
    request<{ ok: boolean }>(`/api/threads/${encodeURIComponent(id)}/retry-unknown`, { method: 'POST' }),
  resolveUnknownThread: (id: string) =>
    request<{ ok: boolean }>(`/api/threads/${encodeURIComponent(id)}/resolve-unknown`, { method: 'POST' }),
  deleteThread: (id: string) =>
    request<DeleteThreadResponse>(`/api/threads/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  cleanups: async (): Promise<PendingCleanup[]> => {
    const r = await request<PendingCleanup[] | null>('/api/cleanups')
    return Array.isArray(r) ? r : []
  },
  retryCleanup: (id: string, nodeId?: string) =>
    request<{ ok: boolean }>(`/api/cleanups/${encodeURIComponent(id)}/retry`, {
      method: 'POST',
      body: JSON.stringify({ node_id: nodeId || '' }),
    }),
  deleteCleanup: (id: string) =>
    request<{ ok: boolean }>(`/api/cleanups/${encodeURIComponent(id)}`, { method: 'DELETE' }),

  runs: (threadId?: string, opts?: { limit?: number; cursor?: string; signal?: AbortSignal }) =>
    requestPage<Run>(
      `/api/runs${pageQuery({ thread_id: threadId, limit: opts?.limit, cursor: opts?.cursor })}`,
      { signal: opts?.signal },
    ),
  runLog: (id: string, tail = 250, opts?: { signal?: AbortSignal }) =>
    request<{ log: string }>(`/api/runs/${encodeURIComponent(id)}/log?tail=${tail}`, { signal: opts?.signal }),

  approvals: (opts?: { status?: string; threadId?: string; limit?: number; cursor?: string; signal?: AbortSignal }) =>
    requestPage<Approval>(
      `/api/approvals${pageQuery({ status: opts?.status, thread_id: opts?.threadId, limit: opts?.limit, cursor: opts?.cursor })}`,
      { signal: opts?.signal },
    ),
  decideApproval: (id: string, decision: 'approve' | 'reject') =>
    request<Approval>(`/api/approvals/${encodeURIComponent(id)}/${decision}`, { method: 'POST' }),

  settings: async (): Promise<SettingsMap> => {
    const r = await request<SettingsMap | null>('/api/settings')
    return r && typeof r === 'object' ? r : {}
  },
  saveSettings: (body: SettingsMap) =>
    request<SettingsMap>('/api/settings', { method: 'PUT', body: JSON.stringify(body) }),

  updateStatus: () => request<UpdateStatus>('/api/update'),
  updateCheck: () => request<UpdateStatus>('/api/update/check', { method: 'POST' }),
  updateCancel: () => request<UpdateStatus>('/api/update/cancel', { method: 'POST' }),
  updateRollNodes: () =>
    request<{ started: boolean; targets: number; message?: string }>('/api/update/roll-nodes', { method: 'POST' }),

  discordRoles: () => request<DiscordRolesOverview>('/api/discord/roles'),
  guildRoles: (guildId: string) =>
    request<RemoteRoleInfo[]>(`/api/discord/guilds/${encodeURIComponent(guildId)}/roles`),
  setAgentRoleBinding: (agentId: string, body: { guild_id: string; role_id: string }) =>
    request<{ ok: boolean }>(`/api/agents/${encodeURIComponent(agentId)}/role-binding`, {
      method: 'PUT',
      body: JSON.stringify(body),
    }),
  syncDiscordRoles: () =>
    request<{ results: GuildSyncResult[] }>('/api/discord/roles/sync', { method: 'POST' }),
}
