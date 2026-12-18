import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import type { Agent, DagTask, TaskGraph } from '../types'
import { TaskBoard } from './TaskBoard'

vi.mock('../api', () => ({
  api: {
    submitTaskBoard: vi.fn(),
  },
}))
import { api } from '../api'

const mockApi = vi.mocked(api, true)

function makeTask(overrides: Partial<DagTask> = {}): DagTask {
  return {
    graph_id: 'g1',
    id: 't1',
    thread_id: 'th-1',
    goal: '实现接口',
    agent_id: 'exec',
    agent_name: '执行者',
    access: 'write',
    deps: '[]',
    dep_ids: [],
    status: 'pending',
    result: '',
    run_id: '',
    error: '',
    node_hint: '',
    assigned_node: 'local',
    assign_reason: '',
    node_snapshot: '',
    assigned_at: 0,
    lease_owner: '',
    lease_expires_at: 0,
    migrate_attempts: 0,
    base_sha: '',
    task_branch: '',
    workspace_path: '',
    result_sha: '',
    change_summary: '',
    integration_status: '',
    created_at: 1000,
    started_at: 0,
    finished_at: 0,
    duration_s: 0,
    ...overrides,
  }
}

const agents: Agent[] = [
  { id: 'exec', name: '执行者', role_prompt: 'impl', runtime: 'mock', mode: 'accept-edits', model: '', effort: '', enabled: true, avatar_url: '', api_base_url: '', api_key: '' },
  { id: 'rev', name: '审查者', role_prompt: 'review', runtime: 'mock', mode: 'plan', model: '', effort: '', enabled: true, avatar_url: '', api_base_url: '', api_key: '' },
]
const agentMap = new Map(agents.map((a) => [a.id, a]))

describe('TaskBoard', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockApi.submitTaskBoard.mockResolvedValue({ graph_id: 'dag-new', task_count: 1, appended: false })
  })
  afterEach(cleanup)

  it('groups cards across the 4 Kanban columns and renders rework + pool badges', () => {
    const graphs: TaskGraph[] = [
      {
        id: 'g-kanban',
        thread_id: 'th-1',
        coordinator_agent_id: '',
        status: 'active',
        summary: '',
        auto_report: true,
        created_at: 1000,
        updated_at: 1010,
        aggregated_at: 0,
        tasks: [
          makeTask({ id: 'todo-card', agent_id: '', agent_name: '自动认领', agent_pool_ids: ['exec'], status: 'pending', goal: '待认领目标' }),
          makeTask({ id: 'doing-card', status: 'running', goal: '进行中目标' }),
          makeTask({ id: 'rev-card', status: 'in_review', reviewer_agent_id: 'rev', retry_count: 1, review_feedback: '补边界检查', goal: '待审目标' }),
          makeTask({ id: 'done-card', status: 'succeeded', goal: '已完成目标' }),
        ],
      },
    ]

    render(
      <TaskBoard
        threadId="th-1"
        graphs={graphs}
        agents={agents}
        agentMap={agentMap}
        nodeLabel={(id) => id}
      />,
    )

    expect(within(screen.getByTestId('kanban-col-todo')).getByText('todo-card')).toBeTruthy()
    expect(within(screen.getByTestId('kanban-col-doing')).getByText('doing-card')).toBeTruthy()
    const revCol = screen.getByTestId('kanban-col-review')
    expect(within(revCol).getByText('rev-card')).toBeTruthy()
    expect(within(revCol).getByText('返工×1')).toBeTruthy()
    expect(within(screen.getByTestId('kanban-col-done')).getByText('done-card')).toBeTruthy()
  })

  it('submits a new board card with auto-claim + review when idle and appends when active', async () => {
    const onSubmitted = vi.fn()
    const { rerender } = render(
      <TaskBoard
        threadId="th-1"
        graphs={[]}
        agents={agents}
        agentMap={agentMap}
        nodeLabel={(id) => id}
        onSubmitted={onSubmitted}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: '添加任务卡片' }))
    fireEvent.change(screen.getByPlaceholderText('任务目标与验收要求（必填）'), {
      target: { value: '补全单元测试' },
    })
    fireEvent.click(screen.getByRole('button', { name: '派发到看板' }))

    await waitFor(() => {
      expect(mockApi.submitTaskBoard).toHaveBeenCalledWith('th-1', {
        auto_report: true,
        append: false,
        tasks: [
          {
            id: undefined,
            goal: '补全单元测试',
            agent: 'auto',
            deps: [],
            review: true,
            reviewer: 'auto',
          },
        ],
      })
    })
    expect(onSubmitted).toHaveBeenCalled()

    mockApi.submitTaskBoard.mockClear()
    mockApi.submitTaskBoard.mockResolvedValue({ graph_id: 'g-live', task_count: 1, appended: true })
    rerender(
      <TaskBoard
        threadId="th-1"
        graphs={[
          {
            id: 'g-live',
            thread_id: 'th-1',
            coordinator_agent_id: '',
            status: 'active',
            summary: '',
            created_at: 1000,
            updated_at: 1000,
            aggregated_at: 0,
            tasks: [makeTask({ id: 'c1', status: 'running' })],
          },
        ]}
        agents={agents}
        agentMap={agentMap}
        nodeLabel={(id) => id}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: '添加任务卡片' }))
    fireEvent.change(screen.getByPlaceholderText('任务目标与验收要求（必填）'), {
      target: { value: '追加卡片' },
    })
    fireEvent.click(screen.getByRole('button', { name: '追加到看板' }))

    await waitFor(() => {
      expect(mockApi.submitTaskBoard).toHaveBeenCalledWith(
        'th-1',
        expect.objectContaining({
          append: true,
          tasks: [expect.objectContaining({ goal: '追加卡片' })],
        }),
      )
    })
  })
})
