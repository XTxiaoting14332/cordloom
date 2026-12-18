package discord

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"cordloom/internal/activity"

	"github.com/bwmarrin/discordgo"
)

// frozen.go — P1-3: durable staging for inbound human messages received
// while the final switch freeze is engaged.
//
// Records live in an append-only JSONL file NEXT TO the database — NOT in
// it — so a pre-upgrade backup restore cannot lose them (planner ruling:
// upgrade-window messages persist independently and resume deduplicated
// by Discord message ID). After the upgrade commits (or a rollback boots
// the old version), RunFrozenDrain replays each record through the normal
// inbound pipeline: fresh message fetch → same routing/thread/permission
// semantics as a live message → store-level discord_msg_id dedup makes
// any overlap with the DB-persisted copy harmless.

// FrozenAttachment captures attachment metadata at staging time. The drain
// re-fetches the live message for fresh download URLs, so this is
// informational — kept so the record is self-describing.
type FrozenAttachment struct {
	URL         string `json:"url"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	Size        int64  `json:"size"`
}

// FrozenRecord is one staged inbound message.
type FrozenRecord struct {
	ChannelID   string             `json:"channel_id"` // Discord channel ID
	MessageID   string             `json:"message_id"`
	Content     string             `json:"content"`
	Attachments []FrozenAttachment `json:"attachments,omitempty"`
	StagedAt    int64              `json:"staged_at"`
}

// frozenPath resolves the staging file: <db dir>/frozen-inbound.jsonl.
func (c *Client) frozenPath() string {
	return filepath.Join(filepath.Dir(c.cfg.Server.DBPath), "frozen-inbound.jsonl")
}

// stageFrozen appends the message to the staging file with an fsync —
// durability is the whole point, so every record is flushed before return.
func (c *Client) stageFrozen(m *discordgo.MessageCreate) error {
	rec := FrozenRecord{
		ChannelID: m.ChannelID,
		MessageID: m.ID,
		Content:   m.Content,
		StagedAt:  time.Now().Unix(),
	}
	for _, a := range m.Attachments {
		rec.Attachments = append(rec.Attachments, FrozenAttachment{
			URL: a.URL, Filename: a.Filename, ContentType: a.ContentType, Size: int64(a.Size),
		})
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(c.frozenPath(), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func readFrozenRecords(path string) ([]FrozenRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var out []FrozenRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec FrozenRecord
		if err := json.Unmarshal(line, &rec); err == nil && rec.MessageID != "" {
			out = append(out, rec)
		}
	}
	return out, sc.Err()
}

// rewriteFrozenRecords replaces the staging file with the survivors,
// atomically (tmp + rename). An empty survivor set removes the file.
func rewriteFrozenRecords(path string, recs []FrozenRecord) error {
	if len(recs) == 0 {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, rec := range recs {
		b, err := json.Marshal(rec)
		if err != nil {
			_ = f.Close()
			return err
		}
		if _, err := w.Write(append(b, '\n')); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// RunFrozenDrain waits for the freeze/drain to lift, then replays every
// staged record through the normal inbound pipeline once. It is meant to
// run as a goroutine for the daemon's lifetime; records that fail
// transiently (Discord fetch error) stay staged for the next boot.
func (c *Client) RunFrozenDrain(ctx context.Context) {
	if c.session == nil || c.sched == nil {
		return
	}
	for {
		if !c.sched.WritesFrozen() && !c.sched.UpdateDraining() {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	c.DrainFrozenInbound(ctx)
}

// DrainFrozenInbound replays staged records. Each record is fetched fresh
// from Discord (attachments get live URLs again), verified against the
// human whitelist, deduplicated against the messages table, then processed
// by the SAME pipeline as a live inbound message.
func (c *Client) DrainFrozenInbound(ctx context.Context) {
	path := c.frozenPath()
	recs, err := readFrozenRecords(path)
	if err != nil || len(recs) == 0 {
		return
	}
	var keep []FrozenRecord
	for _, rec := range recs {
		done, err := c.processFrozenRecord(ctx, rec)
		if err != nil {
			c.logger.Warn("frozen inbound replay deferred", "channel", rec.ChannelID, "msg", rec.MessageID, "err", err)
			keep = append(keep, rec)
			continue
		}
		if !done {
			keep = append(keep, rec)
		}
	}
	if err := rewriteFrozenRecords(path, keep); err != nil {
		c.logger.Error("rewrite frozen inbound staging", "err", err)
	}
}

// processFrozenRecord handles one staged record. done=true means the
// record is resolved (processed or safely dropped); done=false with nil
// error means it stays staged.
func (c *Client) processFrozenRecord(ctx context.Context, rec FrozenRecord) (done bool, err error) {
	// Already persisted by the freeze-time fast path (or an earlier
	// drain): the messages table owns it now — resume paths drive it.
	exists, err := c.store.HumanMessageExists(ctx, rec.MessageID)
	if err != nil {
		return false, fmt.Errorf("dedup check: %w", err)
	}
	if exists {
		return true, nil
	}
	// Fetch the live message: fresh content, author and attachment URLs.
	msg, err := c.session.ChannelMessage(rec.ChannelID, rec.MessageID)
	if err != nil {
		if isGoneErr(err) {
			return true, nil // deleted message/channel — nothing to replay
		}
		return false, fmt.Errorf("fetch message: %w", err)
	}
	mc := &discordgo.MessageCreate{Message: msg}
	if !IsAllowedHumanMessage(mc, c.cfg.Discord.HumanUserID) {
		return true, nil // author no longer eligible — drop
	}
	c.inflight.Add(1)
	defer c.inflight.Add(-1)
	activity.Touch()
	c.processInbound(c.session, mc, ctx)
	return true, nil
}

// isGoneErr reports whether a Discord REST failure means the resource is
// permanently gone (404 — deleted message or channel) versus transient.
func isGoneErr(err error) bool {
	var re *discordgo.RESTError
	if errors.As(err, &re) && re.Response != nil {
		return re.Response.StatusCode == http.StatusNotFound
	}
	return false
}
