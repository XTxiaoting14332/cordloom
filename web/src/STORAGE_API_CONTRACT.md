# 存储管理与托管本地工作树回源 REST API 契约（第一阶段）

前端 REST 调用与类型集中封装于：
- 调用层：`web/src/storageApi.ts`
- 类型定义：`web/src/types.ts`（`Storage*`、`WorktreeSyncback*` 及 `Channel.local_worktree_enabled`）

所有接口沿用现有 WebUI 鉴权中间件与错误格式 `{ "error": "..." }`；时间戳均为 Unix 秒，空间大小均为字节整数。

第一阶段范围约束：不包含自动回收与工作区休眠相关接口或开关。

---

## 1. 频道配置扩展

复用现有频道接口：
- `GET /api/channels`
- `POST /api/channels`
- `PUT /api/channels/{id}`

新增字段：
```json
{
  "local_worktree_enabled": false
}
```
- 布尔值，缺失或未配置时默认为 `false`（普通目录直连）。
- 设为 `true` 时，普通本地目录与尚无提交的空仓库使用托管隔离工作树，保护原目录，不自动推送到远端（已有提交的本地 Git 仓库默认使用原生工作树）。
- 绑定的执行节点若为不支持托管隔离的旧版本 Worker，探测接口返回 `mode: "unsupported"`，保存接口返回 `400`，禁止静默降级为直连。

---

## 2. 存储概览

`GET /api/storage/overview`（可选查询参数 `?node_id=<id>`）

响应 `200 OK`（`StorageOverviewResponse`）：
```json
{
  "scanned_at": 1766210000,
  "total_workspace_bytes": 2147483648,
  "total_reclaimable_bytes": 536870912,
  "categories": [
    { "key": "worktree", "label": "远程工作树", "bytes": 1073741824, "count": 4 },
    { "key": "managed_local", "label": "本地托管工作树", "bytes": 536870912, "count": 2 },
    { "key": "deps", "label": "依赖目录", "bytes": 536870912, "count": 3 }
  ],
  "nodes": [
    {
      "node_id": "local",
      "node_name": "本机 (Hub)",
      "is_local": true,
      "online": true,
      "status": "ok",
      "disk_total_bytes": 107374182400,
      "disk_used_bytes": 42949672960,
      "disk_free_bytes": 64424509440,
      "workspace_bytes": 2147483648,
      "reclaimable_bytes": 536870912,
      "thread_count": 6,
      "categories": [
        { "key": "deps", "label": "依赖目录", "bytes": 536870912, "count": 3 }
      ],
      "scanned_at": 1766210000,
      "error": ""
    }
  ],
  "threads": [
    {
      "thread_id": "th-1",
      "thread_title": "实现存储页面",
      "channel_id": "ch-1",
      "channel_name": "核心开发",
      "node_id": "local",
      "node_online": true,
      "workspace_type": "managed_local",
      "workspace_path": "/data/worktrees/th-1",
      "source_repo_path": "/repos/app",
      "branch_name": "cordloom/th-1",
      "base_ref": "main",
      "total_bytes": 629145600,
      "reclaimable_bytes": 419430400,
      "deps_bytes": 419430400,
      "cleanup_targets": [
        { "name": "node_modules", "path": "/data/worktrees/th-1/web/node_modules", "bytes": 419430400, "kind": "deps" }
      ],
      "protected": false,
      "protected_code": "",
      "protected_reason": "",
      "can_clean_deps": true,
      "syncback_available": true,
      "status": "ok",
      "error": "",
      "scanned_at": 1766210000,
      "updated_at": 1766210000
    }
  ]
}
```
说明：
- `node.status`：`ok` | `offline` | `error` | `scanning`
- `thread.status`：`ok` | `protected` | `offline` | `error`
- `workspace_type`：`empty` | `worktree` | `managed_local` | `dir`
- 当 `protected: true`、`can_clean_deps: false` 或节点离线时，前端禁止勾选该项进行批量清理，并展示 `protected_reason` / `error`。

---

## 3. 扫描刷新

`POST /api/storage/scan`

请求体（`StorageScanRequest`，可选）：
```json
{ "node_id": "local" }
```
省略 `node_id` 时扫描所有在线节点。

响应 `200 OK`（`StorageScanResponse`）：同 `StorageOverviewResponse`，可额外附带：
```json
{
  "node_results": [
    { "node_id": "local", "ok": true, "scanned_at": 1766210010 },
    { "node_id": "worker-1", "ok": false, "error": "节点离线", "scanned_at": 1766210010 }
  ]
}
```

---

## 4. 依赖清理预览

`POST /api/storage/cleanup/preview`

请求体（`StorageCleanupPreviewRequest`）：
```json
{
  "thread_ids": ["th-1", "th-2"],
  "mode": "deps"
}
```

响应 `200 OK`（`StorageCleanupPreviewResponse`）：
```json
{
  "preview_id": "prev-123",
  "mode": "deps",
  "total_reclaimable_bytes": 419430400,
  "cleanable_count": 1,
  "skipped_count": 1,
  "warnings": ["依赖目录清理后，若需再次运行测试或构建需重新安装依赖。"],
  "items": [
    {
      "thread_id": "th-1",
      "thread_title": "实现存储页面",
      "node_id": "local",
      "workspace_path": "/data/worktrees/th-1",
      "can_clean": true,
      "reclaimable_bytes": 419430400,
      "targets": [
        { "name": "node_modules", "path": "/data/worktrees/th-1/web/node_modules", "bytes": 419430400, "kind": "deps" }
      ]
    },
    {
      "thread_id": "th-2",
      "thread_title": "活跃任务",
      "node_id": "local",
      "workspace_path": "/data/worktrees/th-2",
      "can_clean": false,
      "reclaimable_bytes": 0,
      "targets": [],
      "skip_reason": "任务正在运行中，受保护不可清理"
    }
  ]
}
```

---

## 5. 执行依赖清理（需显式二次确认）

`POST /api/storage/cleanup/execute`

请求体（`StorageCleanupExecuteRequest`）：
```json
{
  "preview_id": "prev-123",
  "thread_ids": ["th-1"],
  "mode": "deps",
  "confirm": true
}
```

响应 `200 OK`（`StorageCleanupExecuteResponse`）：
```json
{
  "freed_bytes": 419430400,
  "succeeded_count": 1,
  "skipped_count": 0,
  "failed_count": 0,
  "results": [
    {
      "thread_id": "th-1",
      "thread_title": "实现存储页面",
      "node_id": "local",
      "status": "cleaned",
      "freed_bytes": 419430400,
      "removed_targets": ["node_modules"]
    }
  ]
}
```
- `preview_id` 由服务端生成且一次性消费（15 分钟过期）；所有清理与回源接口拒绝未知字段及任意文件路径参数，仅按 Thread ID 在服务端解析受管路径。
- 执行阶段强制重新校验运行中、排队中、活跃任务图、待处理审批、工作区脏状态与目录指纹，防止检查后竞态；部分失败时 `status` 为 `"failed"` 并填写 `error`，跳过则为 `"skipped"` 并填写 `reason`。

---

## 6. 托管本地工作树手动回源预览

`POST /api/storage/worktrees/{thread_id}/syncback/preview`

响应 `200 OK`（`WorktreeSyncbackPreviewResponse`）：
```json
{
  "preview_id": "sb-456",
  "thread_id": "th-1",
  "thread_title": "实现存储页面",
  "node_id": "local",
  "source_path": "/data/worktrees/th-1",
  "source_branch": "cordloom/th-1",
  "target_path": "/repos/app",
  "target_ref": "main",
  "source_dirty": false,
  "target_dirty": false,
  "ahead_commits": 2,
  "changed_files": 4,
  "has_conflicts": false,
  "can_apply": true,
  "block_reason": "",
  "conflicts": [
    {
      "path": "src/app.ts",
      "type": "content",
      "detail": "原目录与托管工作树同时修改了同一区域"
    }
  ],
  "stat": "4 files changed, 42 insertions(+), 8 deletions(-)",
  "patch": "diff --git ...",
  "truncated": false
}
```
- `has_conflicts: true` 或 `can_apply: false` 时，前端禁用确认回源按钮并完整展示冲突文件列表与阻止原因。

---

## 7. 执行托管本地工作树回源（需显式确认）

`POST /api/storage/worktrees/{thread_id}/syncback/execute`

请求体（`WorktreeSyncbackExecuteRequest`）：
```json
{
  "preview_id": "sb-456",
  "confirm": true
}
```

响应 `200 OK`（`WorktreeSyncbackExecuteResponse`）：
```json
{
  "ok": true,
  "thread_id": "th-1",
  "applied_files": 4,
  "commit_sha": "a1b2c3d",
  "message": "已成功回源至原目录"
}
```
- 仅接受 `preview_id`（与当前会话匹配且一次性消费）与 `confirm: true`，禁止传入任意路径参数；并发冲突、外部修改或会话活跃时返回 `409 Conflict` 并附带 `conflicts` 与 `error`。
