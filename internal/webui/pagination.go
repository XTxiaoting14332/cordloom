package webui

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"cordloom/internal/store"
)

// maxPageSize caps the page size accepted by paginated list endpoints.
const maxPageSize = 500

// Cursor scopes bind an opaque cursor to one endpoint plus its filter
// combination, so a cursor issued for one list cannot be replayed against
// another list or a different filter.
const (
	cursorScopeThreads   = "threads"
	cursorScopeRuns      = "runs"
	cursorScopeApprovals = "approvals"
)

// pageCursor is the decoded form of an opaque pagination cursor. It carries a
// keyset position (TS, ID) in a DESC-ordered list plus the filter values that
// were active when the cursor was issued.
type pageCursor struct {
	V      int      `json:"v"`
	Scope  string   `json:"s"`
	Filter []string `json:"f,omitempty"`
	TS     int64    `json:"t"`
	ID     string   `json:"i"`
}

func encodePageCursor(scope string, filter []string, ts int64, id string) string {
	raw, err := json.Marshal(pageCursor{V: 1, Scope: scope, Filter: filter, TS: ts, ID: id})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodePageCursor strictly parses a cursor and verifies it was issued for the
// given scope and filter combination.
func decodePageCursor(raw, scope string, filter []string) (*pageCursor, error) {
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		if d, err2 := base64.URLEncoding.DecodeString(raw); err2 == nil {
			data = d
		} else {
			return nil, fmt.Errorf("invalid cursor encoding")
		}
	}
	var c pageCursor
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("invalid cursor")
	}
	if c.V != 1 || c.Scope != scope {
		return nil, fmt.Errorf("cursor does not apply to this endpoint")
	}
	if !stringSlicesEqual(c.Filter, filter) {
		return nil, fmt.Errorf("cursor does not match current filters")
	}
	if c.ID == "" {
		return nil, fmt.Errorf("invalid cursor")
	}
	return &c, nil
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// parsePageLimit reads the optional limit query parameter. Absent means def;
// present values must be integers in [1, maxPageSize].
func parsePageLimit(r *http.Request, def int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > maxPageSize {
		return 0, fmt.Errorf("invalid limit %q: expected integer between 1 and %d", raw, maxPageSize)
	}
	return n, nil
}

// setPageHeaders writes the pagination headers shared by all paged endpoints.
// X-Next-Cursor is only emitted when another page exists.
func setPageHeaders(w http.ResponseWriter, hasMore bool, nextCursor string) {
	w.Header().Set("X-Has-More", strconv.FormatBool(hasMore))
	if hasMore && nextCursor != "" {
		w.Header().Set("X-Next-Cursor", nextCursor)
	}
}

func threadsCursorParam(r *http.Request) (*store.ThreadCursor, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("cursor"))
	if raw == "" {
		return nil, nil
	}
	c, err := decodePageCursor(raw, cursorScopeThreads, nil)
	if err != nil {
		return nil, err
	}
	return &store.ThreadCursor{UpdatedAt: c.TS, ID: c.ID}, nil
}

func runsCursorParam(r *http.Request, threadID string) (*store.RunCursor, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("cursor"))
	if raw == "" {
		return nil, nil
	}
	c, err := decodePageCursor(raw, cursorScopeRuns, []string{threadID})
	if err != nil {
		return nil, err
	}
	return &store.RunCursor{StartedAt: c.TS, ID: c.ID}, nil
}

func approvalsCursorParam(r *http.Request, status, threadID string) (*store.ApprovalCursor, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("cursor"))
	if raw == "" {
		return nil, nil
	}
	c, err := decodePageCursor(raw, cursorScopeApprovals, []string{status, threadID})
	if err != nil {
		return nil, err
	}
	return &store.ApprovalCursor{CreatedAt: c.TS, ID: c.ID}, nil
}
