# `agy acp` 探针实测记录（Antigravity ACP Server 1.5.30）

实测命令：`go run ./cmd/acp-probe`

## 1. `initialize` 能力
- 协议版本：`protocolVersion: 1`
- `agentInfo`：`{"name":"Antigravity ACP Server","version":"1.5.30"}`
- `agentCapabilities`：
  - `loadSession: true`
  - `sessionCapabilities`: `resume`, `close`, `load`, `list`, `additionalDirectories`, `fork`
  - `_meta.antigravity`: `tier: true`, `systemPrompt: {"append": true}`, `autoReview: true`, `turnUsage: true`
- 发送 `clientCapabilities.fs = {"readTextFile": true, "writeTextFile": true}` 成功。

## 2. `session/new` 参数与返回
- 请求：`{"cwd": "<ws>", "mcpServers": [], "_meta": {"systemPrompt": {"append": "<systemPrompt>"}}}`
- 返回：
  - `sessionId` (UUID)
  - `modes.availableModes`: `default`, `accept-edits`, `auto`, `plan`
  - `models.availableModels`: 模型 ID 列表
  - `configOptions`: `model`, `thought_level`, `mode`
- `session/set_mode` / `session/set_model` 可在建会话后按 Agent 配置切换模式与模型。

## 3. `session/prompt` 与 `session/update` 事件流
- 请求：`{"sessionId": "<id>", "prompt": [{"type": "text", "text": "..."}]}`
- 通知 `session/update` 内 `params.update.sessionUpdate` 常见值：
  - `agent_message_chunk`: `content.type == "text"`, `content.text`
  - `tool_call` / `tool_call_update`: `title`, `kind`, `name`, `status`, `locations`, `rawInput`
  - `usage_update`: `_meta.antigravity.turnUsage`
- 最终响应：`{"stopReason": "end_turn", "usage": {"inputTokens":..., "outputTokens":..., ...}}`

## 4. 反向方法
- `fs/read_text_file` / `fs/write_text_file`：过 `workspace.ValidatePathInWorkspace` 校验，`plan` 模式拒绝 `write`。
- `session/request_permission`：包含 `toolCall`（`kind`/`title`/`rawInput`/`locations`）与 `options`（`optionId`/`kind`），返回 `{"outcome": {"outcome": "selected", "optionId": "..."}}`。
