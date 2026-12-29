export interface HealthResponse {
  ok: boolean
  token_enabled: boolean
  authenticated: boolean
}

export interface ThreadQueueInfo {
  thread_id: string
  running: boolean
  waiting_approval: boolean
  active_agent: string
  active_run_id: string
  wait_reason: string
}

export interface OverviewResponse {
  queue: {
    active_slots: number
    max_concurrent: number
    threads?: ThreadQueueInfo[]
  }
  auth_health: Record<string, string>
}

export interface RuntimeInfo {
  id: string
  name: string
  command: string
  category: 'cli' | 'api' | 'builtin' | string
  available: boolean
  available_nodes?: string[]
  unavailable_label: string
  recommended: boolean
  mode_hint?: string
}

export interface ModelOption {
  id: string
  name: string
  is_default?: boolean
  efforts?: string[]
  default_effort?: string
}

export interface ModelListResult {
  runtime: string
  models: ModelOption[]
  default_model?: string
  default_efforts?: string[]
  default_effort?: string
  cached: boolean
  error?: string
}

export interface Agent {
  id: string
  name: string
  avatar_url: string
  role_prompt: string
  runtime: string
  model: string
  effort: string
  mode: 'plan' | 'accept-edits' | 'auto' | string
  api_base_url: string
  api_key: string
  api_key_set?: boolean
  enabled: boolean
}

export interface NodeCapabilities {
  workspace_task_rpc?: boolean
  verify_exec?: boolean
  local_worktree?: boolean
  storage_rpc?: boolean
  max_concurrent?: number
}

// NodeUpdateInfo mirrors node.NodeUpdateInfo — the update-relevant slice
// a node reports in hello/status (workers) or that the Hub synthesizes
// for itself in /api/nodes.
export interface NodeUpdateInfo {
  capable: boolean
  enabled: boolean
  state?: string
  target?: string
  detail?: string
}

export interface NodeInfo {
  id: string
  name: string
  hostname: string
  os: string
  arch: string
  runtimes?: string[]
  // summary_runtimes maps a runtime ID to the maximum rune count of
  // summarize input that runtime accepts on this node; only positive
  // budgets mean the node can serve session-summary compression.
  summary_runtimes?: Record<string, number>
  online: boolean
  is_local: boolean
  connected_at?: number
  last_seen?: number
  protocol_version?: number
  capabilities?: NodeCapabilities
  version?: string
  update?: NodeUpdateInfo
}

// NodeLoad mirrors scheduler.NodeLoadInfo — per-node execution capacity
// usage reported by /api/nodes/load.
export interface NodeLoad {
  node_id: string
  active_slots: number
  active_dag_tasks: number
  waiting_turns: number
}

// VerifyTask mirrors store.VerifyTask: a channel-level automated
// verification command (tests/build/lint) executed by the workflow runner.
export interface VerifyTask {
  name: string
  command: string
  enabled: boolean
  timeout_sec: number
  trigger: 'handoff' | 'always' | string
  required: boolean
  max_concurrent: number
}

export interface Channel {
  id: string
  discord_channel_id: string
  name: string
  default_agent_id: string
  node_id?: string
  webhook_url: string
  repo_url: string
  repo_path: string
  copy_files: string
  setup_cmd: string
  auto_push_branch: boolean
  local_worktree_enabled?: boolean
  channel_prompt: string
  turn_budget: number
  verify_tasks?: VerifyTask[]
  verify_max_concurrent?: number
  workspace_mode?: 'empty' | 'local' | 'remote' | string
  workspace_note?: string
}

// WorkflowRun mirrors store.WorkflowRun: one automated verification
// execution record for a thread.
export interface WorkflowRun {
  id: string
  thread_id: string
  channel_id: string
  task_name: string
  config_hash: string
  workspace_version: string
  node_id: string
  status: 'queued' | 'running' | 'success' | 'failed' | 'timeout' | 'cancelled' | 'interrupted' | 'error' | string
  exit_code: number
  duration_ms: number
  output_tail: string
  trigger: string
  agent_run_id: string
  batch_id?: string
  created_at: number
  started_at: number
  finished_at: number
}

export interface WorkspaceInspectResult {
  path: string
  exists: boolean
  is_dir: boolean
  mode: 'empty' | 'worktree' | 'dir' | 'invalid' | 'offline' | 'unsupported' | string
  base_ref?: string
  reason?: string
  can_local_worktree?: boolean
  local_worktree_enabled?: boolean
}

export interface Thread {
  id: string
  channel_id: string
  discord_thread_id: string
  title: string
  workspace_path: string
  workspace_type: string
  branch_name: string
  base_ref: string
  node_id: string
  status: 'open' | 'done' | 'waiting_human' | 'stopped' | 'paused' | 'outcome_unknown' | string
  turn_budget: number
  turns_used: number
  reset_seq: number
  created_at: number
  updated_at: number
}

export interface ThreadMessage {
  id: number
  thread_id: string
  author_type: 'human' | 'agent' | 'system' | string
  author_id: string
  kind: 'speech' | 'progress' | 'status' | string
  content: string
  discord_msg_id: string
  created_at: number
}

// RunMetrics mirrors store.RunMetrics: per-stage wall-clock timings in ms.
// approval_wait_ms is a subset of runtime_ms (not additive); all other stages
// are disjoint. first_event_seen distinguishes "runtime emitted no text
// event" from a measured 0ms latency. Absent on runs recorded before stage
// metrics existed.
export interface RunMetrics {
  queue_ms: number
  prepare_ms: number
  first_event_ms: number
  first_event_seen: boolean
  runtime_ms: number
  approval_wait_ms: number
  handoff_ms: number
  // "standard" | "local" | "model" | absent — how the action block resolved
  action_parse?: string
}

export interface Run {
  id: string
  thread_id: string
  agent_id: string
  trigger_msg_id: number
  is_repair: boolean
  status: string
  action: string
  error_msg: string
  started_at: number
  ended_at: number
  duration_ms: number
  token_usage: string
  log_path: string
  batch_id?: string
  metrics?: RunMetrics | null
}

export interface ThreadBatch {
  id: string
  thread_id: string
  goal: string
  scope: string
  acceptance: string
  owner_agent_id: string
  status: 'active' | 'done' | 'cancelled' | string
  progress: string
  progress_at: number
  created_at: number
  updated_at: number
}

export interface BatchStats {
  batch_id: string
  run_count: number
  metrics_count: number
  repair_count: number
  local_repairs: number
  status_counts: Record<string, number>
  runtime_ms: number
  queue_ms: number
  prepare_ms: number
  approval_wait_ms: number
  handoff_ms: number
  first_event_count: number
  avg_first_event_ms: number
  wall_ms: number
  last_activity_at: number
}

export interface ThreadBatchWithStats extends ThreadBatch {
  stats: BatchStats
}

// DagTask mirrors store.DagTask plus API-computed fields.
export interface DagTask {
  graph_id: string
  id: string
  thread_id: string
  goal: string
  agent_id: string
  agent_name: string
  access: 'read' | 'write' | string
  deps: string
  dep_ids: string[]
  status:
    | 'pending'
    | 'ready'
    | 'assigned'
    | 'running'
    | 'in_review'
    | 'succeeded'
    | 'failed'
    | 'skipped'
    | 'cancelled'
    | 'outcome_unknown'
    | 'awaiting_human'
    | 'interrupted'
    | string
  agent_pool?: string
  agent_pool_ids?: string[]
  reviewer_agent_id?: string
  max_retries?: number
  retry_count?: number
  review_feedback?: string
  result: string
  run_id: string
  error: string
  node_hint: string
  assigned_node: string
  assign_reason: string
  node_snapshot: string
  assigned_at: number
  lease_owner: string
  lease_expires_at: number
  migrate_attempts: number
  base_sha: string
  task_branch: string
  workspace_path: string
  result_sha: string
  change_summary: string
  integration_status: string
  created_at: number
  started_at: number
  finished_at: number
  duration_s: number
}

export interface TaskGraph {
  id: string
  thread_id: string
  coordinator_agent_id: string
  status: 'active' | 'done' | 'failed' | 'cancelled' | string
  summary: string
  auto_report?: boolean
  created_at: number
  updated_at: number
  aggregated_at: number
  tasks: DagTask[]
}

export interface BoardTaskInput {
  id?: string
  agent?: string
  pool?: string[]
  goal: string
  deps?: string[]
  node?: string
  review?: boolean
  reviewer?: string
  max_retries?: number
}

export interface SubmitTaskBoardRequest {
  tasks: BoardTaskInput[]
  auto_report?: boolean
  append?: boolean
}

export interface SubmitTaskBoardResponse {
  graph_id: string
  task_count: number
  appended: boolean
}

export interface Approval {
  id: string
  run_id: string
  thread_id: string
  action_desc: string
  risk_level: string
  status: 'pending' | 'approved' | 'rejected' | 'timeout' | 'cancelled' | string
  discord_msg_id: string
  created_at: number
  decided_at: number
}

export interface DiffSummary {
  stat: string
  commits: string
  patch: string
  line_count: number
  truncated: boolean
  dirty: boolean
  dirty_status: string
}

export interface ThreadDiffResponse {
  thread: Thread
  diff: DiffSummary
  compare_url: string
  node_error?: string
  pending_approval?: Approval
}

export interface PendingCleanup {
  id: string
  thread_id: string
  node_id: string
  workspace_path: string
  workspace_type: string
  last_error: string
  attempts: number
  created_at: number
  updated_at: number
}

export interface DeleteThreadResponse {
  ok: boolean
  cleanup_deferred?: boolean
}

export interface ChannelMemoryResponse {
  content: string
  prompt_limit: number
}

export type SettingsMap = Record<string, string>

export interface DiscordGuildInfo {
  guild_id: string
  name: string
}

export interface AgentRoleBinding {
  role_id: string
  agent_id: string
  guild_id: string
  role_name: string
  managed: boolean
  created_at: number
}

export interface RoleSyncEntry {
  agent_id: string
  agent_name: string
  role_id?: string
  action: 'created' | 'recreated' | 'renamed' | 'updated' | 'unchanged' | 'skipped' | 'error' | string
  err?: string
}

export interface GuildSyncResult {
  guild_id: string
  err?: string
  entries: RoleSyncEntry[]
}

export interface DiscordRolesOverview {
  configured: boolean
  enabled: boolean
  last_sync_at: number
  last_results: GuildSyncResult[] | null
  guilds: DiscordGuildInfo[]
  bindings: AgentRoleBinding[]
}

export interface RemoteRoleInfo {
  id: string
  name: string
  mentionable: boolean
  managed: boolean
  position: number
}

export interface UpdateLatestInfo {
  version: string
  name: string
  notes: string
  published_at: string
  asset_name?: string
  unsigned?: boolean
}

export interface UpdatePendingInfo {
  version: string
  path: string
  size: number
  notes: string
  reason: string
}

export interface UpdateEventItem {
  id: number
  ts: number
  kind: string
  version: string
  detail: string
}

export interface UpdateStatus {
  current_version: string
  commit: string
  build_date: string
  platform: string
  run_mode: string
  is_dev: boolean
  enabled: boolean
  interval_min: number
  last_check_at: number
  next_check_at: number
  latest?: UpdateLatestInfo
  pending?: UpdatePendingInfo
  checking: boolean
  downloading: boolean
  last_error: string
  fail_count: number
  last_result: string
  idle_for_sec?: number
  idle_window_sec?: number
  ready_to_switch?: boolean
  switching?: boolean
  draining?: boolean
  activity?: Record<string, number>
  events?: UpdateEventItem[]
}

export type ToastType = 'ok' | 'err'

export interface ToastItem {
  id: number
  message: string
  type: ToastType
}

// --- Storage Management & Managed Local Worktree Syncback ---------------

export type StorageNodeStatus = 'ok' | 'offline' | 'error' | 'scanning' | string

export type StorageCategoryKey =
  | 'worktree'
  | 'managed_local'
  | 'deps'
  | 'cache'
  | 'logs'
  | 'other'
  | string

export interface StorageCategoryUsage {
  key: StorageCategoryKey
  label: string
  bytes: number
  count?: number
}

export interface StorageNodeSummary {
  node_id: string
  node_name: string
  is_local: boolean
  online: boolean
  status: StorageNodeStatus
  disk_total_bytes: number
  disk_used_bytes: number
  disk_free_bytes: number
  workspace_bytes: number
  reclaimable_bytes: number
  thread_count: number
  categories: StorageCategoryUsage[]
  scanned_at?: number
  error?: string
}

export interface StorageCleanupTarget {
  name: string
  path?: string
  bytes: number
  kind?: string
}

export interface StorageThreadEntry {
  thread_id: string
  thread_title: string
  channel_id: string
  channel_name?: string
  node_id: string
  node_online: boolean
  workspace_type: 'empty' | 'worktree' | 'managed_local' | 'dir' | string
  workspace_path: string
  source_repo_path?: string
  branch_name?: string
  base_ref?: string
  total_bytes: number
  reclaimable_bytes: number
  deps_bytes?: number
  cleanup_targets?: StorageCleanupTarget[]
  protected: boolean
  protected_code?: string
  protected_reason?: string
  can_clean_deps: boolean
  syncback_available?: boolean
  status: 'ok' | 'protected' | 'offline' | 'error' | string
  error?: string
  scanned_at?: number
  updated_at?: number
}

export interface StorageOverviewResponse {
  scanned_at?: number
  nodes: StorageNodeSummary[]
  categories: StorageCategoryUsage[]
  threads: StorageThreadEntry[]
  total_workspace_bytes: number
  total_reclaimable_bytes: number
}

export interface StorageScanRequest {
  node_id?: string
}

export interface StorageNodeScanResult {
  node_id: string
  ok: boolean
  error?: string
  scanned_at?: number
}

export interface StorageScanResponse extends StorageOverviewResponse {
  node_results?: StorageNodeScanResult[]
}

export type StorageCleanupMode = 'deps'

export interface StorageCleanupPreviewRequest {
  thread_ids: string[]
  mode?: StorageCleanupMode
}

export interface StorageCleanupPreviewItem {
  thread_id: string
  thread_title: string
  node_id: string
  workspace_path: string
  can_clean: boolean
  reclaimable_bytes: number
  targets: StorageCleanupTarget[]
  skip_reason?: string
}

export interface StorageCleanupPreviewResponse {
  preview_id?: string
  mode: StorageCleanupMode | string
  total_reclaimable_bytes: number
  cleanable_count: number
  skipped_count: number
  items: StorageCleanupPreviewItem[]
  warnings?: string[]
  created_at?: number
}

export interface StorageCleanupExecuteRequest {
  preview_id?: string
  thread_ids: string[]
  mode?: StorageCleanupMode
  confirm: true
}

export interface StorageCleanupExecuteItemResult {
  thread_id: string
  thread_title?: string
  node_id?: string
  status: 'cleaned' | 'skipped' | 'failed' | string
  freed_bytes: number
  removed_targets?: string[]
  reason?: string
  error?: string
}

export interface StorageCleanupExecuteResponse {
  freed_bytes: number
  succeeded_count: number
  skipped_count: number
  failed_count: number
  results: StorageCleanupExecuteItemResult[]
}

export interface WorktreeSyncbackConflict {
  path: string
  type: 'content' | 'dirty_target' | 'both_modified' | 'delete_modify' | string
  detail?: string
}

export interface WorktreeSyncbackPreviewResponse {
  preview_id?: string
  thread_id: string
  thread_title?: string
  node_id: string
  source_path: string
  source_branch?: string
  target_path: string
  target_ref?: string
  source_dirty?: boolean
  target_dirty?: boolean
  ahead_commits?: number
  changed_files: number
  has_conflicts: boolean
  can_apply: boolean
  block_reason?: string
  conflicts: WorktreeSyncbackConflict[]
  stat?: string
  patch?: string
  truncated?: boolean
  created_at?: number
}

export interface WorktreeSyncbackExecuteRequest {
  preview_id?: string
  confirm: true
}

export interface WorktreeSyncbackExecuteResponse {
  ok: boolean
  thread_id: string
  applied_files?: number
  commit_sha?: string
  message?: string
  conflicts?: WorktreeSyncbackConflict[]
  error?: string
}
