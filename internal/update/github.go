package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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

// ReleaseClient queries the releases API and downloads assets.
type ReleaseClient struct {
	BaseURL string // e.g. https://api.github.com — overridable for tests
	Repo    string // owner/name
	HTTP    *http.Client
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
// GitHub's /releases/latest already excludes drafts and pre-releases.
func (c *ReleaseClient) LatestRelease(ctx context.Context) (*ReleaseInfo, error) {
	url := fmt.Sprintf("%s/repos/%s/releases/latest", c.base(), c.repo())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "cordloom-updater")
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

// DownloadAsset streams an asset to destPath with a hard size cap. It
// verifies Content-Length up front when present and aborts mid-stream past
// maxAssetBytes. Returns the sha256 hex of the downloaded bytes.
func (c *ReleaseClient) DownloadAsset(ctx context.Context, asset *ReleaseAsset, destPath string) (string, error) {
	if asset == nil || asset.BrowserDownloadURL == "" {
		return "", fmt.Errorf("asset has no download URL")
	}
	if asset.Size > maxAssetBytes {
		return "", fmt.Errorf("asset %s too large: %d bytes > %d", asset.Name, asset.Size, maxAssetBytes)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, asset.BrowserDownloadURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "cordloom-updater")
	client := c.httpClient()
	// Downloads may legitimately take minutes on slow links; the API client
	// timeout is too tight, so use a dedicated client for asset GETs.
	if client.Timeout < 10*time.Minute {
		cp := *client
		cp.Timeout = 10 * time.Minute
		client = &cp
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("download %s: %w", asset.Name, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s: HTTP %d", asset.Name, resp.StatusCode)
	}
	if resp.ContentLength > maxAssetBytes {
		return "", fmt.Errorf("asset %s too large: %d > %d", asset.Name, resp.ContentLength, maxAssetBytes)
	}
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return "", err
	}
	tmp := destPath + ".part"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(f, h), io.LimitReader(resp.Body, maxAssetBytes+1))
	closeErr := f.Close()
	if copyErr != nil {
		os.Remove(tmp)
		return "", fmt.Errorf("download %s: %w", asset.Name, copyErr)
	}
	if closeErr != nil {
		os.Remove(tmp)
		return "", closeErr
	}
	if written > maxAssetBytes {
		os.Remove(tmp)
		return "", fmt.Errorf("asset %s exceeds %d byte limit", asset.Name, maxAssetBytes)
	}
	if err := os.Rename(tmp, destPath); err != nil {
		os.Remove(tmp)
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
