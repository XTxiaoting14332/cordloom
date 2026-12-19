package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// github.go — read-only client for GitHub "latest" releases. The repo is
// public so no token is required; BaseURL is injectable for tests/forks.

const (
	// defaultAPIBase is the GitHub REST API root.
	defaultAPIBase = "https://api.github.com"
	// defaultRepo is owner/name of the release source.
	defaultRepo = "XTxiaoting14332/cordloom"
	// maxAssetBytes bounds a single downloaded asset (binaries ~20MB;
	// 256MiB leaves generous headroom while stopping runaway responses).
	maxAssetBytes = 256 << 20
	// sumsAssetName / sigAssetName are the release assets carrying the
	// per-file SHA256 manifest and its detached ed25519 signature.
	sumsAssetName = "SHA256SUMS.txt"
	sigAssetName  = "SHA256SUMS.txt.sig"
)

// ReleaseAsset is one file attached to a GitHub release.
type ReleaseAsset struct {
	Name               string `json:"name"`
	BrowserDownloadURL string `json:"browser_download_url"`
	Size               int64  `json:"size"`
}

// ReleaseInfo is the subset of a GitHub release we consume.
type ReleaseInfo struct {
	TagName     string         `json:"tag_name"`
	Name        string         `json:"name"`
	Body        string         `json:"body"`
	Draft       bool           `json:"draft"`
	Prerelease  bool           `json:"prerelease"`
	PublishedAt string         `json:"published_at"`
	Assets      []ReleaseAsset `json:"assets"`
}

// MirrorSource describes an untrusted Hub update cache mirror. Payloads
// fetched from a mirror still undergo full local Ed25519 signature and SHA256
// verification. Token is sent ONLY to this mirror, never to upstream GitHub.
type MirrorSource struct {
	BaseURL string // e.g. http://100.99.123.118:8080
	Token   string // Bearer worker token
}

// ReleaseClient queries the releases API and downloads assets.
type ReleaseClient struct {
	BaseURL    string // e.g. https://api.github.com — overridable for tests
	Repo       string // owner/name
	HTTP       *http.Client
	Mirrors    []MirrorSource
	retryDelay time.Duration // optional test override; 0 uses default 1s base backoff
}

func (c *ReleaseClient) baseRetryDelay() time.Duration {
	if c.retryDelay > 0 {
		return c.retryDelay
	}
	return time.Second
}

func (c *ReleaseClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 60 * time.Second}
}

func (c *ReleaseClient) base() string {
	if strings.TrimSpace(c.BaseURL) != "" {
		return strings.TrimRight(c.BaseURL, "/")
	}
	return defaultAPIBase
}

func (c *ReleaseClient) repo() string {
	if strings.TrimSpace(c.Repo) != "" {
		return strings.TrimSpace(c.Repo)
	}
	return defaultRepo
}

// LatestRelease fetches the newest non-draft, non-prerelease release.
// Configured Hub mirrors are tried first; upstream GitHub is the fallback.
func (c *ReleaseClient) LatestRelease(ctx context.Context) (*ReleaseInfo, error) {
	for _, m := range c.Mirrors {
		base := strings.TrimRight(strings.TrimSpace(m.BaseURL), "/")
		if base == "" {
			continue
		}
		mctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		rel, err := c.fetchReleaseJSON(mctx, base+"/api/worker/update/latest", m.Token)
		cancel()
		if err == nil && rel != nil && strings.TrimSpace(rel.TagName) != "" {
			return rel, nil
		}
	}
	endpoint := fmt.Sprintf("%s/repos/%s/releases/latest", c.base(), c.repo())
	return c.fetchReleaseJSON(ctx, endpoint, "")
}

// ReleaseByTag fetches metadata for a specific release tag from upstream.
func (c *ReleaseClient) ReleaseByTag(ctx context.Context, tag string) (*ReleaseInfo, error) {
	normTag := "v" + strings.TrimPrefix(strings.TrimSpace(tag), "v")
	endpoint := fmt.Sprintf("%s/repos/%s/releases/tags/%s", c.base(), c.repo(), url.PathEscape(normTag))
	return c.fetchReleaseJSON(ctx, endpoint, "")
}

func (c *ReleaseClient) fetchReleaseJSON(ctx context.Context, endpoint, bearerToken string) (*ReleaseInfo, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "cordloom-updater")
	if strings.TrimSpace(bearerToken) != "" {
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(bearerToken))
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("release check: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("no releases found for %s", c.repo())
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("release check: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var rel ReleaseInfo
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&rel); err != nil {
		return nil, fmt.Errorf("decode release: %w", err)
	}
	return &rel, nil
}

// FindAsset locates an asset by exact name.
func (r *ReleaseInfo) FindAsset(name string) *ReleaseAsset {
	for i := range r.Assets {
		if r.Assets[i].Name == name {
			return &r.Assets[i]
		}
	}
	return nil
}

// DownloadAsset streams an asset to destPath with a hard size cap, HTTP Range
// resume, and transient retry. Returns the sha256 hex of the full file.
func (c *ReleaseClient) DownloadAsset(ctx context.Context, asset *ReleaseAsset, destPath string) (string, error) {
	return c.DownloadReleaseAsset(ctx, "", asset, destPath)
}

// DownloadReleaseAsset tries configured Hub mirrors for (tag, asset.Name)
// first, then falls back to asset.BrowserDownloadURL without sending any
// mirror Bearer token upstream.
func (c *ReleaseClient) DownloadReleaseAsset(ctx context.Context, tag string, asset *ReleaseAsset, destPath string) (string, error) {
	if asset == nil {
		return "", fmt.Errorf("asset is nil")
	}
	if asset.Size > maxAssetBytes {
		return "", fmt.Errorf("asset %s too large: %d bytes > %d", asset.Name, asset.Size, maxAssetBytes)
	}
	client := c.httpClient()
	// Downloads may legitimately take minutes on slow links; the API client
	// timeout is too tight, so use a dedicated client for asset GETs.
	if client.Timeout < 10*time.Minute {
		cp := *client
		cp.Timeout = 10 * time.Minute
		client = &cp
	}

	if strings.TrimSpace(tag) != "" && len(c.Mirrors) > 0 {
		normTag := "v" + strings.TrimPrefix(strings.TrimSpace(tag), "v")
		for _, m := range c.Mirrors {
			base := strings.TrimRight(strings.TrimSpace(m.BaseURL), "/")
			if base == "" {
				continue
			}
			mirrorURL := fmt.Sprintf("%s/api/worker/update/releases/%s/%s",
				base, url.PathEscape(normTag), url.PathEscape(asset.Name))
			sum, err := c.downloadURLWithResume(ctx, client, mirrorURL, m.Token, asset.Name, destPath)
			if err == nil {
				return sum, nil
			}
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
		}
	}

	if asset.BrowserDownloadURL == "" {
		return "", fmt.Errorf("asset has no download URL")
	}
	return c.downloadURLWithResume(ctx, client, asset.BrowserDownloadURL, "", asset.Name, destPath)
}

func (c *ReleaseClient) downloadURLWithResume(ctx context.Context, client *http.Client, rawURL, bearerToken, assetName, destPath string) (string, error) {
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return "", err
	}
	tmp := destPath + ".part"
	const maxAttempts = 4
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			delay := c.baseRetryDelay() << (attempt - 1)
			if delay > 4*time.Second {
				delay = 4 * time.Second
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = os.Remove(tmp)
				return "", ctx.Err()
			case <-timer.C:
			}
		}

		var existing int64
		if fi, err := os.Stat(tmp); err == nil && fi.Size() > 0 && fi.Size() < maxAssetBytes {
			existing = fi.Size()
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			_ = os.Remove(tmp)
			return "", err
		}
		req.Header.Set("User-Agent", "cordloom-updater")
		if strings.TrimSpace(bearerToken) != "" {
			req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(bearerToken))
		}
		if existing > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", existing))
		}

		resp, err := client.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				_ = os.Remove(tmp)
				return "", ctx.Err()
			}
			lastErr = fmt.Errorf("download %s: %w", assetName, err)
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
			_ = resp.Body.Close()
			_ = os.Remove(tmp)
			lastErr = fmt.Errorf("download %s: HTTP 416 range reset", assetName)
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("download %s: HTTP %d", assetName, resp.StatusCode)
			continue
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			_ = resp.Body.Close()
			_ = os.Remove(tmp)
			return "", fmt.Errorf("download %s: HTTP %d", assetName, resp.StatusCode)
		}

		openFlags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
		offset := int64(0)
		if resp.StatusCode == http.StatusPartialContent {
			wantPrefix := fmt.Sprintf("bytes %d-", existing)
			if existing > 0 && strings.HasPrefix(resp.Header.Get("Content-Range"), wantPrefix) {
				openFlags = os.O_WRONLY | os.O_APPEND
				offset = existing
			} else {
				_ = resp.Body.Close()
				_ = os.Remove(tmp)
				lastErr = fmt.Errorf("download %s: unexpected Content-Range %q", assetName, resp.Header.Get("Content-Range"))
				continue
			}
		} else if resp.ContentLength > maxAssetBytes {
			_ = resp.Body.Close()
			_ = os.Remove(tmp)
			return "", fmt.Errorf("asset %s too large: %d > %d", assetName, resp.ContentLength, maxAssetBytes)
		}

		f, err := os.OpenFile(tmp, openFlags, 0o644)
		if err != nil {
			_ = resp.Body.Close()
			_ = os.Remove(tmp)
			return "", err
		}
		limit := maxAssetBytes - offset + 1
		written, copyErr := io.Copy(f, io.LimitReader(resp.Body, limit))
		closeErr := f.Close()
		_ = resp.Body.Close()

		if offset+written > maxAssetBytes {
			_ = os.Remove(tmp)
			return "", fmt.Errorf("asset %s exceeds %d byte limit", assetName, maxAssetBytes)
		}
		if copyErr != nil {
			if ctx.Err() != nil {
				_ = os.Remove(tmp)
				return "", ctx.Err()
			}
			lastErr = fmt.Errorf("download %s: %w", assetName, copyErr)
			continue
		}
		if closeErr != nil {
			_ = os.Remove(tmp)
			return "", closeErr
		}
		if resp.ContentLength > 0 && written < resp.ContentLength {
			if ctx.Err() != nil {
				_ = os.Remove(tmp)
				return "", ctx.Err()
			}
			lastErr = fmt.Errorf("download %s: short read %d/%d", assetName, written, resp.ContentLength)
			continue
		}

		sum, err := hashFileSHA256(tmp)
		if err != nil {
			_ = os.Remove(tmp)
			return "", err
		}
		if err := os.Rename(tmp, destPath); err != nil {
			_ = os.Remove(tmp)
			return "", err
		}
		return sum, nil
	}

	_ = os.Remove(tmp)
	if lastErr == nil {
		lastErr = fmt.Errorf("download %s: exhausted retries", assetName)
	}
	return "", lastErr
}

func hashFileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
