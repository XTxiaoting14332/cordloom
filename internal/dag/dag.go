// Package dag implements the P2-1 task-graph model: structured dispatch
// specs, dependency validation, and the persisted task state machine used
// by the scheduler's parallel execution engine. It is deliberately free of
// scheduler/store dependencies so validation and transition rules stay
// unit-testable; persistence lives in internal/store.
package dag

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Status is the lifecycle state of one task inside a graph.
type Status string

const (
	StatusPending   Status = "pending"   // created, dependencies not yet all succeeded
	StatusReady     Status = "ready"     // all dependencies succeeded, awaiting a slot
	StatusAssigned  Status = "assigned"  // node claimed with lease; turn not yet started
	StatusRunning   Status = "running"   // executing on a runtime session
	StatusInReview  Status = "in_review" // write turn done; per-task review running
	StatusSucceeded Status = "succeeded" // terminal success
	StatusFailed    Status = "failed"    // terminal failure
	StatusSkipped   Status = "skipped"   // terminal: a dependency failed/cancelled, never ran
	StatusCancelled Status = "cancelled" // terminal: graph or task cancelled
	// StatusOutcomeUnknown marks a task whose node disappeared while the
	// task was assigned or running — remote side effects are possible and
	// the result must be confirmed by a human before any replay.
	StatusOutcomeUnknown Status = "outcome_unknown"
	// StatusAwaitingHuman marks a task blocked on a human decision
	// (e.g. write task on a lost node, migration attempts exhausted).
	StatusAwaitingHuman Status = "awaiting_human"
	// StatusInterrupted marks a task stopped by infrastructure teardown
	// where no remote side effect is expected (engine shutdown paths).
	StatusInterrupted Status = "interrupted"
)

// Terminal reports whether the status admits no further transitions.
// outcome_unknown/awaiting_human/interrupted are terminal for graph
// convergence: they can only be resolved by human action (!reset /
// !confirm / a new dispatch), never by automatic retry.
func (s Status) Terminal() bool {
	switch s {
	case StatusSucceeded, StatusFailed, StatusSkipped, StatusCancelled,
		StatusOutcomeUnknown, StatusAwaitingHuman, StatusInterrupted:
		return true
	}
	return false
}

// taskTransitions is the single source of truth for legal task status
// moves. Anything absent is rejected, which makes double-starts, terminal
// overwrites, and summary-after-terminal impossible by construction.
var taskTransitions = map[Status][]Status{
	StatusPending: {StatusReady, StatusCancelled},
	StatusReady:   {StatusAssigned, StatusRunning, StatusPending, StatusFailed, StatusCancelled},
	StatusAssigned: {StatusRunning, StatusPending, StatusFailed, StatusCancelled,
		StatusOutcomeUnknown, StatusAwaitingHuman, StatusInterrupted},
	StatusRunning: {StatusInReview, StatusSucceeded, StatusPending, StatusFailed, StatusCancelled,
		StatusOutcomeUnknown, StatusAwaitingHuman, StatusInterrupted},
	StatusInReview: {StatusSucceeded, StatusPending, StatusFailed, StatusCancelled,
		StatusOutcomeUnknown, StatusAwaitingHuman, StatusInterrupted},
	StatusSucceeded:      {},
	StatusFailed:         {},
	StatusSkipped:        {},
	StatusCancelled:      {},
	StatusOutcomeUnknown: {},
	StatusAwaitingHuman:  {},
	StatusInterrupted:    {},
}

// CanTransition reports whether a task may move from -> to.
func CanTransition(from, to Status) bool {
	for _, ok := range taskTransitions[from] {
		if ok == to {
			return true
		}
	}
	return false
}

// GraphStatus is the lifecycle state of a whole task graph.
type GraphStatus string

const (
	GraphActive    GraphStatus = "active"
	GraphPaused    GraphStatus = "paused"    // paused by user/system; resumable, non-terminal
	GraphDone      GraphStatus = "done"      // every task succeeded
	GraphFailed    GraphStatus = "failed"    // any task failed/cancelled/skipped
	GraphCancelled GraphStatus = "cancelled" // aborted before completion
)

// Terminal reports whether the graph admits no further transitions.
func (g GraphStatus) Terminal() bool {
	return g == GraphDone || g == GraphFailed || g == GraphCancelled
}

// Task is one node of a persisted task graph.
type Task struct {
	ID         string   `json:"id"`
	Goal       string   `json:"goal"`
	AgentID    string   `json:"agent_id"`
	AgentName  string   `json:"agent_name"`
	Access     string   `json:"access"` // "read" | "write" — derived from agent capability, never self-declared
	Deps       []string `json:"deps"`
	Status     Status   `json:"status"`
	Result     string   `json:"result"`
	RunID      string   `json:"run_id"`
	Error      string   `json:"error"`
	CreatedAt  int64    `json:"created_at"`
	StartedAt  int64    `json:"started_at"`
	FinishedAt int64    `json:"finished_at"`
}

// Graph is a validated, persistable task DAG for one thread.
type Graph struct {
	ID                 string      `json:"id"`
	ThreadID           string      `json:"thread_id"`
	CoordinatorAgentID string      `json:"coordinator_agent_id"`
	Status             GraphStatus `json:"status"`
	Summary            string      `json:"summary"`
	Tasks              []Task      `json:"tasks"`
	CreatedAt          int64       `json:"created_at"`
	UpdatedAt          int64       `json:"updated_at"`
	AggregatedAt       int64       `json:"aggregated_at"`
}

// TaskSpec is the raw dispatch input for one task before validation.
type TaskSpec struct {
	ID    string
	Agent string
	Goal  string
	Deps  []string
}

// Spec is the raw dispatch input for a whole graph.
type Spec struct {
	Tasks []TaskSpec
}

// Options tunes validation. MaxTasks <= 0 uses DefaultMaxTasks.
type Options struct {
	MaxTasks int
}

// DefaultMaxTasks bounds one dispatch graph. Kept modest so a single
// planner reply cannot fan out unboundedly; P2-3 may make it configurable.
const DefaultMaxTasks = 16

// MaxGoalRunes caps one task goal; dispatch goals are instructions, not
// documents — oversized goals are rejected rather than truncated so the
// executor always sees the complete intent.
const MaxGoalRunes = 16000

// ErrInvalidSpec marks task-graph dispatch errors caused by an invalid spec
// or task/agent/verify configuration that the dispatching agent can fix and
// resubmit. Guardrail, lifecycle, concurrency, and storage errors must NOT
// wrap ErrInvalidSpec so automatic retry never bypasses safety checks.
var ErrInvalidSpec = errors.New("invalid task graph spec")

type invalidSpecError struct {
	err error
}

func (e invalidSpecError) Error() string { return e.err.Error() }
func (e invalidSpecError) Unwrap() error { return e.err }
func (e invalidSpecError) Is(target error) bool {
	return target == ErrInvalidSpec
}

// WrapInvalidSpec tags err as ErrInvalidSpec while preserving err.Error()
// verbatim and keeping err in the unwrap chain.
func WrapInvalidSpec(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrInvalidSpec) {
		return err
	}
	return invalidSpecError{err: err}
}

func invalidSpecf(format string, args ...any) error {
	return invalidSpecError{err: fmt.Errorf(format, args...)}
}

// AgentResolver maps an agent reference (name or @id) to an enabled agent.
// Implementations must reject unknown or disabled agents; the scheduler
// additionally uses it to verify runtime/node availability.
type AgentResolver func(ref string) (id, name string, readOnly bool, err error)

// accessFor derives the scheduling access class from agent capability:
// only agents configured in read-only plan mode may run in parallel with
// other readers. Everything else is conservatively "write" and mutually
// exclusive on the shared workspace. Task specs cannot self-declare access.
func accessFor(readOnly bool) string {
	if readOnly {
		return "read"
	}
	return "write"
}

// Validate checks a dispatch spec and returns an executable Graph. Any
// problem rejects the WHOLE graph before anything runs: duplicate ids,
// empty tasks/goals, unresolvable or disabled agents, missing deps, self
// deps, cycles, and oversized graphs.
func Validate(spec Spec, resolve AgentResolver, opts Options) (*Graph, error) {
	maxTasks := opts.MaxTasks
	if maxTasks <= 0 {
		maxTasks = DefaultMaxTasks
	}
	if len(spec.Tasks) == 0 {
		return nil, invalidSpecf("dispatch contains no tasks")
	}
	if len(spec.Tasks) > maxTasks {
		return nil, invalidSpecf("dispatch has %d tasks, limit is %d", len(spec.Tasks), maxTasks)
	}

	byID := make(map[string]int, len(spec.Tasks))
	tasks := make([]Task, 0, len(spec.Tasks))
	for i, ts := range spec.Tasks {
		id := strings.TrimSpace(ts.ID)
		if id == "" {
			return nil, invalidSpecf("task %d has empty id", i+1)
		}
		if len(id) > 64 {
			return nil, invalidSpecf("task %q id too long", id)
		}
		if _, dup := byID[id]; dup {
			return nil, invalidSpecf("duplicate task id %q", id)
		}
		byID[id] = i
		goal := strings.TrimSpace(ts.Goal)
		if goal == "" {
			return nil, invalidSpecf("task %q has empty goal", id)
		}
		if n := len([]rune(goal)); n > MaxGoalRunes {
			return nil, invalidSpecf("task %q goal exceeds %d chars (got %d)", id, MaxGoalRunes, n)
		}
		agentRef := strings.TrimSpace(ts.Agent)
		if agentRef == "" {
			return nil, invalidSpecf("task %q has empty agent", id)
		}
		agentID, agentName, readOnly, err := resolve(agentRef)
		if err != nil {
			return nil, invalidSpecf("task %q agent %q: %w", id, agentRef, err)
		}
		// Deps are normalized now; existence/self checks run after all ids
		// are collected so forward references are allowed.
		deps := make([]string, 0, len(ts.Deps))
		seenDep := map[string]bool{}
		for _, d := range ts.Deps {
			d = strings.TrimSpace(d)
			if d == "" || seenDep[d] {
				continue
			}
			seenDep[d] = true
			deps = append(deps, d)
		}
		tasks = append(tasks, Task{
			ID:        id,
			Goal:      goal,
			AgentID:   agentID,
			AgentName: agentName,
			Access:    accessFor(readOnly),
			Deps:      deps,
			Status:    StatusPending,
		})
	}

	for i := range tasks {
		for _, d := range tasks[i].Deps {
			if d == tasks[i].ID {
				return nil, invalidSpecf("task %q depends on itself", tasks[i].ID)
			}
			if _, ok := byID[d]; !ok {
				return nil, invalidSpecf("task %q depends on unknown task %q", tasks[i].ID, d)
			}
		}
	}
	if err := checkAcyclic(tasks); err != nil {
		return nil, err
	}
	return &Graph{Status: GraphActive, Tasks: tasks}, nil
}

// checkAcyclic runs Kahn's algorithm; any leftover nodes mean a cycle.
// The error names the tasks still unresolved so the planner can fix the
// offending edges.
func checkAcyclic(tasks []Task) error {
	indeg := make(map[string]int, len(tasks))
	dependents := make(map[string][]string, len(tasks))
	for _, t := range tasks {
		indeg[t.ID] = len(t.Deps)
		for _, d := range t.Deps {
			dependents[d] = append(dependents[d], t.ID)
		}
	}
	var queue []string
	for _, t := range tasks {
		if indeg[t.ID] == 0 {
			queue = append(queue, t.ID)
		}
	}
	sorted := 0
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		sorted++
		for _, dep := range dependents[id] {
			indeg[dep]--
			if indeg[dep] == 0 {
				queue = append(queue, dep)
			}
		}
	}
	if sorted != len(tasks) {
		var stuck []string
		for _, t := range tasks {
			if indeg[t.ID] > 0 {
				stuck = append(stuck, t.ID)
			}
		}
		sort.Strings(stuck)
		return invalidSpecf("task graph contains a dependency cycle involving: %s", strings.Join(stuck, ", "))
	}
	return nil
}

// ReadyTasks returns the ids of tasks whose dependencies all succeeded and
// which are still pending — the dispatchable frontier. Order is stable by
// task declaration order.
func (g *Graph) ReadyTasks() []string {
	succeeded := make(map[string]bool, len(g.Tasks))
	for _, t := range g.Tasks {
		if t.Status == StatusSucceeded {
			succeeded[t.ID] = true
		}
	}
	var out []string
	for _, t := range g.Tasks {
		if t.Status != StatusPending {
			continue
		}
		ok := true
		for _, d := range t.Deps {
			if !succeeded[d] {
				ok = false
				break
			}
		}
		if ok {
			out = append(out, t.ID)
		}
	}
	return out
}

// AllTerminal reports whether every task reached a terminal status.
func (g *Graph) AllTerminal() bool {
	for _, t := range g.Tasks {
		if !t.Status.Terminal() {
			return false
		}
	}
	return true
}

// FinalStatus computes the graph's terminal status once all tasks are
// done: done only when every task succeeded; failed if anything failed,
// was skipped, or was cancelled.
func (g *Graph) FinalStatus() GraphStatus {
	for _, t := range g.Tasks {
		if t.Status != StatusSucceeded {
			return GraphFailed
		}
	}
	return GraphDone
}

// HasTransitiveWriteDep reports whether taskID's dependency closure
// (direct or transitive) contains a write-access task. Write tasks
// commit result branches that only exist in the workspace node's
// repository, so a dependent task that needs their file-level artifacts
// must run on that node — cross-node scheduling is only safe for tasks
// whose dependencies are all reads.
func (g *Graph) HasTransitiveWriteDep(taskID string) bool {
	byID := make(map[string]Task, len(g.Tasks))
	for _, t := range g.Tasks {
		byID[t.ID] = t
	}
	seen := make(map[string]bool)
	stack := make([]string, 0, 8)
	if t, ok := byID[taskID]; ok {
		stack = append(stack, t.Deps...)
	}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		dt, ok := byID[id]
		if !ok {
			continue
		}
		if dt.Access == "write" {
			return true
		}
		stack = append(stack, dt.Deps...)
	}
	return false
}

// BlockedTasks returns ids of pending tasks that can never run because at
// least one dependency reached a non-success terminal state. Callers mark
// them StatusSkipped.
func (g *Graph) BlockedTasks() []string {
	terminalBad := make(map[string]bool, len(g.Tasks))
	for _, t := range g.Tasks {
		if t.Status.Terminal() && t.Status != StatusSucceeded {
			terminalBad[t.ID] = true
		}
	}
	if len(terminalBad) == 0 {
		return nil
	}
	var out []string
	for _, t := range g.Tasks {
		if t.Status != StatusPending {
			continue
		}
		for _, d := range t.Deps {
			if terminalBad[d] {
				out = append(out, t.ID)
				break
			}
		}
	}
	return out
}
