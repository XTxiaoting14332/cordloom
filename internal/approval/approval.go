package approval

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"cordloom/internal/store"
)

type Decision string

const (
	Allow Decision = "allow"
	High  Decision = "high"
	Deny  Decision = "deny"
)

var (
	deleteCmdRe    = regexp.MustCompile(`(^|\s|;|&|\|)(rm|rmdir|unlink|shred)\b|git\s+clean\b`)
	networkCmdRe   = regexp.MustCompile(`(curl|wget)\b.*\|\s*(sh|bash|zsh)|(^|\s)(pip|pip3|npm|pnpm|yarn|apt|apt-get|apk)\s+install\b|go\s+install\b`)
	gitRemoteRe    = regexp.MustCompile(`git\s+(push|remote|config\s+--global)\b`)
	sudoCmdRe      = regexp.MustCompile(`(^|\s|;|&|\|)(sudo|su|chmod|chown|mkfs|dd|shutdown|reboot)\b`)
	planMutateRe   = regexp.MustCompile(`(^|\s|;|&|\|)(sed\s+-i|tee|mv|cp|touch|patch|apply_patch)\b|git\s+(add|commit|checkout|switch|reset|revert|merge|rebase|cherry-pick|apply|am|stash|tag)\b`)
)

// Classify evaluates risk level according to agent mode, operation kind, and target/command.
func Classify(mode, kind, target string, insideWorkspace bool) (Decision, string) {
	lowerKind := strings.ToLower(strings.TrimSpace(kind))
	t := strings.TrimSpace(target)

	// Outside workspace path is always high-risk or denied in plan mode.
	if (lowerKind == "read" || lowerKind == "write" || lowerKind == "edit" || lowerKind == "delete") && !insideWorkspace {
		if mode == "plan" {
			return Deny, "只读角色禁止访问工作区外路径"
		}
		return High, fmt.Sprintf("访问工作区外路径: %s", t)
	}

	if lowerKind == "write" || lowerKind == "edit" {
		if mode == "plan" {
			return Deny, "只读角色禁止修改文件"
		}
		return Allow, "工作区内文件编辑"
	}

	if lowerKind == "delete" {
		if mode == "plan" {
			return Deny, "只读角色禁止删除文件"
		}
		if mode == "auto" {
			return Allow, "auto 模式放行"
		}
		return High, fmt.Sprintf("删除文件/目录: %s", t)
	}

	if lowerKind == "git_push" {
		return High, fmt.Sprintf("推送分支至远端: %s", t)
	}

	if lowerKind == "read" || lowerKind == "search" || lowerKind == "list" || lowerKind == "find" || lowerKind == "grep" || lowerKind == "glob" || lowerKind == "view" || lowerKind == "think" || lowerKind == "plan" || lowerKind == "fetch" || lowerKind == "web" {
		return Allow, "只读/检索操作"
	}

	if lowerKind == "shell" || lowerKind == "terminal" || lowerKind == "exec" {
		if gitRemoteRe.MatchString(t) {
			if mode == "plan" {
				return Deny, "只读角色禁止修改远端或推送"
			}
			return High, fmt.Sprintf("Git 远端操作: %s", t)
		}
		if deleteCmdRe.MatchString(t) {
			if mode == "plan" {
				return Deny, "只读角色禁止删除操作"
			}
			if mode == "auto" {
				return Allow, "auto 模式放行"
			}
			return High, fmt.Sprintf("高风险删除命令: %s", t)
		}
		if networkCmdRe.MatchString(t) {
			if mode == "plan" {
				return Deny, "只读角色禁止联网下载安装"
			}
			if mode == "auto" {
				return Allow, "auto 模式放行"
			}
			return High, fmt.Sprintf("联网下载/安装命令: %s", t)
		}
		if sudoCmdRe.MatchString(t) {
			if mode == "plan" {
				return Deny, "只读角色禁止系统特权命令"
			}
			return High, fmt.Sprintf("系统级高风险命令: %s", t)
		}
		if mode == "plan" && planMutateRe.MatchString(t) {
			return Deny, "只读角色禁止通过 Shell 修改文件或 Git 状态"
		}
		return Allow, "常规只读/测试命令"
	}

	if mode == "plan" {
		return Deny, fmt.Sprintf("只读角色禁止未授权操作 (%s): %s", kind, t)
	}
	if mode == "auto" {
		return Allow, "auto 模式放行"
	}
	return High, fmt.Sprintf("未知敏感操作 (%s): %s", kind, t)
}

// Notifier bridges approval requests to Discord (or a mock in tests).
type Notifier interface {
	SendApprovalPrompt(ctx context.Context, threadID, approvalID, actionDesc string) (discordMsgID string, err error)
	UpdateApprovalPrompt(ctx context.Context, threadID, discordMsgID, actionDesc, status string) error
}

// RemoteRequestFunc delegates an approval request to a remote coordinator (used by Worker nodes).
type RemoteRequestFunc func(ctx context.Context, runID, threadID, actionDesc string, timeout time.Duration) (approved bool, status string, err error)

// Coordinator manages pending approval waiters shared between Discord Reactions and WebUI.
type Coordinator struct {
	store    *store.Store
	notifier Notifier
	remoteFn RemoteRequestFunc

	mu      sync.Mutex
	waiters map[string]chan string
}

func NewCoordinator(st *store.Store, notifier Notifier) *Coordinator {
	return &Coordinator{
		store:    st,
		notifier: notifier,
		waiters:  make(map[string]chan string),
	}
}

// NewRemoteCoordinator creates a Coordinator whose Request calls are forwarded to a remote Hub.
func NewRemoteCoordinator(fn RemoteRequestFunc) *Coordinator {
	return &Coordinator{
		remoteFn: fn,
		waiters:  make(map[string]chan string),
	}
}

func (c *Coordinator) SetNotifier(n Notifier) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.notifier = n
}

func (c *Coordinator) getNotifier() Notifier {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.notifier
}

// Request creates a pending approval, notifies Discord, and blocks until decided, timeout, or ctx cancelled.
func (c *Coordinator) Request(ctx context.Context, runID, threadID, actionDesc string, timeout time.Duration) (bool, string, error) {
	if c.remoteFn != nil {
		return c.remoteFn(ctx, runID, threadID, actionDesc, timeout)
	}
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	id := fmt.Sprintf("app-%d", time.Now().UnixNano())
	app := store.Approval{
		ID:         id,
		RunID:      runID,
		ThreadID:   threadID,
		ActionDesc: actionDesc,
		RiskLevel:  "high",
		Status:     "pending",
		CreatedAt:  time.Now().Unix(),
	}
	if err := c.store.CreateApproval(ctx, app); err != nil {
		return false, "", err
	}

	ch := make(chan string, 1)
	c.mu.Lock()
	c.waiters[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiters, id)
		c.mu.Unlock()
	}()

	var discordMsgID string
	if n := c.getNotifier(); n != nil {
		msgID, err := n.SendApprovalPrompt(ctx, threadID, id, actionDesc)
		if err != nil {
			_, _ = c.store.DecideApproval(context.Background(), id, "cancelled")
			return false, "cancelled", err
		}
		discordMsgID = msgID
		if msgID != "" {
			_ = c.store.SetApprovalDiscordMsgID(ctx, id, msgID)
		}
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case status := <-ch:
		return status == "approved", status, nil
	case <-timer.C:
		decided, err := c.store.DecideApproval(context.Background(), id, "timeout")
		if err == nil {
			c.notifyUpdate(decided.ThreadID, decided.DiscordMsgID, decided.ActionDesc, "timeout")
			return false, "timeout", nil
		}
		return decided.Status == "approved", decided.Status, nil
	case <-ctx.Done():
		decided, err := c.store.DecideApproval(context.Background(), id, "cancelled")
		if err == nil {
			c.notifyUpdate(decided.ThreadID, decided.DiscordMsgID, decided.ActionDesc, "cancelled")
			return false, "cancelled", ctx.Err()
		}
		_ = discordMsgID
		return decided.Status == "approved", decided.Status, ctx.Err()
	}
}

// Decide transitions a pending approval and wakes up any waiting run.
func (c *Coordinator) Decide(ctx context.Context, approvalID, status string) (store.Approval, error) {
	app, err := c.store.DecideApproval(ctx, approvalID, status)
	if err != nil {
		return app, err
	}
	c.mu.Lock()
	ch := c.waiters[approvalID]
	c.mu.Unlock()
	if ch != nil {
		select {
		case ch <- status:
		default:
		}
	}
	c.notifyUpdate(app.ThreadID, app.DiscordMsgID, app.ActionDesc, status)
	return app, nil
}

// DecideByDiscordMsgID looks up an approval by its Discord message ID and decides it.
func (c *Coordinator) DecideByDiscordMsgID(ctx context.Context, discordMsgID, status string) (store.Approval, error) {
	app, err := c.store.GetApprovalByDiscordMsgID(ctx, discordMsgID)
	if err != nil {
		return app, err
	}
	return c.Decide(ctx, app.ID, status)
}

func (c *Coordinator) notifyUpdate(threadID, discordMsgID, actionDesc, status string) {
	if discordMsgID == "" {
		return
	}
	if n := c.getNotifier(); n != nil {
		_ = n.UpdateApprovalPrompt(context.Background(), threadID, discordMsgID, actionDesc, status)
	}
}
