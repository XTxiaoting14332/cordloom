package scheduler

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// charStatsRuntime records the exact bytes handed to the runtime so the
// context-layer change can be compared against the pre-change baseline with
// identical scenarios.
type charStatsRuntime struct {
	*runtime.MockRuntime
	mu          sync.Mutex
	ensures     int
	initChars   int64
	turns       int
	turnChars   int64
	turnsBySess map[string]int
}

func newCharStatsRuntime(h runtime.MockHandler) *charStatsRuntime {
	return &charStatsRuntime{MockRuntime: runtime.NewMockRuntime(h), turnsBySess: map[string]int{}}
}

func (r *charStatsRuntime) EnsureSession(ctx context.Context, a store.Agent, th store.Thread, init string) (string, error) {
	sid, err := r.MockRuntime.EnsureSession(ctx, a, th, init)
	if err == nil {
		r.mu.Lock()
		r.ensures++
		r.initChars += int64(len([]rune(init)))
		r.mu.Unlock()
	}
	return sid, err
}

func (r *charStatsRuntime) RunTurn(ctx context.Context, sid, prompt string, onEvent func(runtime.Event)) (string, error) {
	r.mu.Lock()
	r.turns++
	r.turnChars += int64(len([]rune(prompt)))
	r.turnsBySess[sid]++
	r.mu.Unlock()
	return r.MockRuntime.RunTurn(ctx, sid, prompt, onEvent)
}

func (r *charStatsRuntime) stats() (ensures int, initChars, turnChars int64, turns int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ensures, r.initChars, r.turnChars, r.turns
}

// TestContextLayerCharStats runs a fixed scenario — long seeded history,
// channel-memory edits, and a planner->executor batch handoff — and reports
// the real characters delivered to the runtime plus session rebuild counts.
// It exists to produce before/after numbers for the P1-3 acceptance; run it
// on the baseline commit and on the change for a like-for-like comparison.
func TestContextLayerCharStats(t *testing.T) {
	ctx := context.Background()

	var plannerHandoffs int32
	var mu sync.Mutex
	rt := newCharStatsRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "planner":
			mu.Lock()
			n := plannerHandoffs
			plannerHandoffs++
			mu.Unlock()
			if n == 0 {
				return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"基准批次\",\"scope\":\"internal/scheduler\",\"acceptance\":\"go test ./... 通过\",\"progress\":\"步骤1完成\"}}\n```", nil
			}
			return reportAction("ok"), nil
		default:
			return reportAction("ok"), nil
		}
	})

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "bench.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-bench", ChannelID: "ch-1", DiscordThreadID: "dth-b",
		Title: "bench", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": rt}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	wsMgr := workspace.NewManager(t.TempDir())
	sched.SetWorkspaceManager(wsMgr)

	// Fixed long conversation: 40 stored messages mixing agent speech with
	// trailing action blocks and human instructions.
	body := strings.Repeat("这是一段用于基准测试的固定长度对话内容，包含实现细节与验证结论。", 4)
	for i := 0; i < 40; i++ {
		if i%5 == 0 {
			_, _, _ = st.InsertMessage(ctx, store.Message{
				ThreadID: "th-bench", AuthorType: "human", Kind: "speech",
				Content: fmt.Sprintf("人类指令 %d：%s", i, body),
			})
			continue
		}
		content := fmt.Sprintf("执行者发言 %d：%s", i, body)
		if i%2 == 0 {
			content += "\n\n```action\n{\"action\":\"continue\",\"summary\":\"s\",\"batch\":{\"progress\":\"p\"}}\n```"
		}
		_, _, _ = st.InsertMessage(ctx, store.Message{
			ThreadID: "th-bench", AuthorType: "agent", AuthorID: "executor",
			Kind: "speech", Content: content,
		})
	}

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-bench", text, fmt.Sprintf("mb-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-bench")
	}

	// Phase 1: single-agent turns with a memory edit mid-scenario.
	send("@执行者 任务一")
	_ = wsMgr.WriteChannelMemory("ch-1", "- 基准规则A：提交前运行测试")
	send("@执行者 任务二")
	send("@执行者 任务三")
	_ = wsMgr.WriteChannelMemory("ch-1", "- 基准规则A：提交前运行测试\n- 基准规则B：禁止修改 schema")
	send("@执行者 任务四")

	// Phase 2: planner creates a batch, executor takes over for two turns.
	send("@规划者 下发批次")
	send("@执行者 批次第一步")
	send("@执行者 批次第二步")

	ensures, initChars, turnChars, turns := rt.stats()
	t.Logf("CHARSTATS turns=%d rebuilds(ensure)=%d initChars=%d turnChars=%d totalChars=%d",
		turns, ensures, initChars, turnChars, initChars+turnChars)
	if turns == 0 {
		t.Fatal("benchmark scenario produced no turns")
	}
}
