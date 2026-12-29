package dag

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// fakeResolver resolves agent refs against a fixed roster. readOnly marks
// plan-mode agents.
func fakeResolver(roster map[string]struct {
	id       string
	name     string
	readOnly bool
}) AgentResolver {
	return func(ref string) (string, string, bool, error) {
		if a, ok := roster[ref]; ok {
			return a.id, a.name, a.readOnly, nil
		}
		return "", "", false, errUnknownAgent(ref)
	}
}

type resolverErr string

func (e resolverErr) Error() string { return string(e) }

func errUnknownAgent(ref string) error { return resolverErr("unknown agent " + ref) }

var testRoster = map[string]struct {
	id       string
	name     string
	readOnly bool
}{
	"planner":  {"planner", "规划者", false},
	"executor": {"executor", "执行者", false},
	"reviewer": {"reviewer", "审查者", true},
}

func spec(tasks ...TaskSpec) Spec { return Spec{Tasks: tasks} }

func ts(id, agent, goal string, deps ...string) TaskSpec {
	return TaskSpec{ID: id, Agent: agent, Goal: goal, Deps: deps}
}

func TestValidateHappyPath(t *testing.T) {
	g, err := Validate(spec(
		ts("a", "executor", "分析代码"),
		ts("b", "reviewer", "审查方案", "a"),
		ts("c", "executor", "实现功能", "a"),
	), fakeResolver(testRoster), Options{})
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if g.Status != GraphActive {
		t.Fatalf("status = %q", g.Status)
	}
	if len(g.Tasks) != 3 {
		t.Fatalf("tasks = %d", len(g.Tasks))
	}
	// Access class derives from agent capability: reviewer is plan-mode
	// (read), executor is write.
	if g.Tasks[0].Access != "write" || g.Tasks[1].Access != "read" {
		t.Fatalf("access = %q/%q", g.Tasks[0].Access, g.Tasks[1].Access)
	}
	if g.Tasks[1].AgentID != "reviewer" || g.Tasks[1].AgentName != "审查者" {
		t.Fatalf("agent resolution = %+v", g.Tasks[1])
	}
}

func TestValidateRejects(t *testing.T) {
	cases := []struct {
		name  string
		spec  Spec
		match string
	}{
		{"empty", spec(), "no tasks"},
		{"empty id", spec(ts("", "executor", "g")), "empty id"},
		{"dup id", spec(ts("a", "executor", "g"), ts("a", "reviewer", "g2")), "duplicate"},
		{"empty goal", spec(ts("a", "executor", "  ")), "empty goal"},
		{"empty agent", spec(ts("a", "", "g")), "empty agent"},
		{"unknown agent", spec(ts("a", "ghost", "g")), "agent"},
		{"missing dep", spec(ts("a", "executor", "g", "ghost")), "unknown task"},
		{"self dep", spec(ts("a", "executor", "g", "a")), "itself"},
		{"cycle", spec(
			ts("a", "executor", "g", "b"),
			ts("b", "reviewer", "g", "a"),
		), "cycle"},
		{"longer cycle", spec(
			ts("a", "executor", "g", "c"),
			ts("b", "reviewer", "g", "a"),
			ts("c", "executor", "g", "b"),
		), "cycle"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Validate(tc.spec, fakeResolver(testRoster), Options{})
			if err == nil {
				t.Fatalf("expected rejection")
			}
			if !strings.Contains(err.Error(), tc.match) {
				t.Fatalf("error %q missing %q", err, tc.match)
			}
			if !errors.Is(err, ErrInvalidSpec) {
				t.Fatalf("expected ErrInvalidSpec for %q, got %v", tc.name, err)
			}
		})
	}
}

func TestValidateTaskLimit(t *testing.T) {
	var tasks []TaskSpec
	for i := 0; i < DefaultMaxTasks+1; i++ {
		tasks = append(tasks, ts(string(rune('a'+i)), "executor", "g"))
	}
	_, err := Validate(spec(tasks...), fakeResolver(testRoster), Options{})
	if err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("expected limit error, got %v", err)
	}
	if !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec, got %v", err)
	}
	// Custom limit respected.
	_, err = Validate(spec(ts("a", "executor", "g"), ts("b", "reviewer", "g")),
		fakeResolver(testRoster), Options{MaxTasks: 1})
	if err == nil {
		t.Fatalf("expected limit error for MaxTasks=1")
	}
	if !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec, got %v", err)
	}
}

func TestValidateGoalLimit(t *testing.T) {
	if MaxGoalRunes != 16000 {
		t.Fatalf("MaxGoalRunes = %d, want 16000", MaxGoalRunes)
	}
	exact := strings.Repeat("任", MaxGoalRunes)
	if _, err := Validate(spec(ts("a", "executor", exact)), fakeResolver(testRoster), Options{}); err != nil {
		t.Fatalf("expected goal at limit (%d runes) to pass, got %v", MaxGoalRunes, err)
	}
	long := strings.Repeat("任", MaxGoalRunes+1)
	_, err := Validate(spec(ts("a", "executor", long)), fakeResolver(testRoster), Options{})
	if err == nil || !strings.Contains(err.Error(), "goal") {
		t.Fatalf("expected goal limit error, got %v", err)
	}
	if !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec, got %v", err)
	}
	wantLimit := fmt.Sprintf("%d", MaxGoalRunes)
	wantActual := fmt.Sprintf("%d", MaxGoalRunes+1)
	if !strings.Contains(err.Error(), wantLimit) || !strings.Contains(err.Error(), wantActual) {
		t.Fatalf("error %q should include limit %s and actual %s", err.Error(), wantLimit, wantActual)
	}
}

func TestWrapInvalidSpecPreservesMessageAndChain(t *testing.T) {
	if WrapInvalidSpec(nil) != nil {
		t.Fatal("expected nil for nil error")
	}
	sentinel := errors.New("boom inner")
	wrapped := WrapInvalidSpec(sentinel)
	if !errors.Is(wrapped, ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec match, got %v", wrapped)
	}
	if !errors.Is(wrapped, sentinel) {
		t.Fatalf("expected inner error match, got %v", wrapped)
	}
	if wrapped.Error() != sentinel.Error() {
		t.Fatalf("message changed: got %q want %q", wrapped.Error(), sentinel.Error())
	}
	if WrapInvalidSpec(wrapped) != wrapped {
		t.Fatal("expected WrapInvalidSpec to be idempotent")
	}
}

func TestValidateDuplicateDepsDeduped(t *testing.T) {
	g, err := Validate(spec(
		ts("a", "executor", "g"),
		ts("b", "reviewer", "g", "a", "a", " "),
	), fakeResolver(testRoster), Options{})
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	if len(g.Tasks[1].Deps) != 1 {
		t.Fatalf("deps = %v", g.Tasks[1].Deps)
	}
}

func TestReadyTasksFrontier(t *testing.T) {
	g, err := Validate(spec(
		ts("a", "executor", "g"),
		ts("b", "reviewer", "g", "a"),
		ts("c", "executor", "g"),
		ts("d", "reviewer", "g", "b", "c"),
	), fakeResolver(testRoster), Options{})
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	// Initially a and c are ready (declaration order).
	ready := g.ReadyTasks()
	if len(ready) != 2 || ready[0] != "a" || ready[1] != "c" {
		t.Fatalf("ready = %v", ready)
	}
	g.Tasks[0].Status = StatusSucceeded
	g.Tasks[2].Status = StatusSucceeded
	ready = g.ReadyTasks()
	// b's dep (a) succeeded so b is ready; d still waits on b.
	if len(ready) != 1 || ready[0] != "b" {
		t.Fatalf("ready after a,c = %v", ready)
	}
	g.Tasks[1].Status = StatusSucceeded
	ready = g.ReadyTasks()
	if len(ready) != 1 || ready[0] != "d" {
		t.Fatalf("ready after b = %v", ready)
	}
}

func TestBlockedAndFinalStatus(t *testing.T) {
	g, err := Validate(spec(
		ts("a", "executor", "g"),
		ts("b", "reviewer", "g", "a"),
		ts("c", "executor", "g"),
	), fakeResolver(testRoster), Options{})
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	g.Tasks[0].Status = StatusFailed
	blocked := g.BlockedTasks()
	if len(blocked) != 1 || blocked[0] != "b" {
		t.Fatalf("blocked = %v", blocked)
	}
	g.Tasks[1].Status = StatusSkipped
	g.Tasks[2].Status = StatusSucceeded
	if !g.AllTerminal() {
		t.Fatalf("expected all terminal")
	}
	if g.FinalStatus() != GraphFailed {
		t.Fatalf("final = %q", g.FinalStatus())
	}
	// All-success graph reports done.
	for i := range g.Tasks {
		g.Tasks[i].Status = StatusSucceeded
	}
	if g.FinalStatus() != GraphDone {
		t.Fatalf("final = %q", g.FinalStatus())
	}
}

func TestCanTransitionTable(t *testing.T) {
	legal := [][2]Status{
		{StatusPending, StatusReady},
		{StatusPending, StatusCancelled},
		{StatusReady, StatusRunning},
		{StatusReady, StatusPending},
		{StatusReady, StatusCancelled},
		{StatusRunning, StatusInReview},
		{StatusRunning, StatusPending},
		{StatusInReview, StatusSucceeded},
		{StatusInReview, StatusPending},
		{StatusRunning, StatusSucceeded},
		{StatusRunning, StatusFailed},
		{StatusRunning, StatusCancelled},
	}
	for _, p := range legal {
		if !CanTransition(p[0], p[1]) {
			t.Fatalf("expected %s -> %s legal", p[0], p[1])
		}
	}
	illegal := [][2]Status{
		{StatusPending, StatusRunning},   // must pass through ready
		{StatusPending, StatusSucceeded}, // cannot skip execution
		{StatusReady, StatusSucceeded},
		{StatusRunning, StatusReady},
		{StatusSucceeded, StatusFailed}, // terminal immutable
		{StatusFailed, StatusSucceeded},
		{StatusCancelled, StatusRunning},
		{StatusSkipped, StatusPending},
	}
	for _, p := range illegal {
		if CanTransition(p[0], p[1]) {
			t.Fatalf("expected %s -> %s illegal", p[0], p[1])
		}
	}
}

func TestGraphTerminal(t *testing.T) {
	for _, s := range []GraphStatus{GraphDone, GraphFailed, GraphCancelled} {
		if !s.Terminal() {
			t.Fatalf("%s should be terminal", s)
		}
	}
	if GraphActive.Terminal() {
		t.Fatalf("active should not be terminal")
	}
	if GraphPaused.Terminal() {
		t.Fatalf("paused should not be terminal")
	}
	if StatusInReview.Terminal() {
		t.Fatalf("in_review should not be terminal")
	}
}
