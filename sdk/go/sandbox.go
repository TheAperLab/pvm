package sdk

// sandbox.go — E2B-compatible lifecycle surface (root-level /sandboxes,
// X-API-KEY auth): list/create/kill/refresh (=setTimeout), with the
// NEVER_TIMEOUT sentinel (a zero deadline = never).

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// NeverTimeout is the -1 sentinel: the sandbox is never reclaimed on idle.
const NeverTimeout int = -1

// SandboxInfo is the /sandboxes list row.
type SandboxInfo struct {
	SandboxID       string            `json:"sandboxID"`
	Template        string            `json:"templateID"`
	Alias           string            `json:"alias,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	Status          string            `json:"status,omitempty"`
	State           string            `json:"state,omitempty"`
	EnvdVersion     string            `json:"envdVersion,omitempty"`
	EnvdAccessToken string            `json:"envdAccessToken,omitempty"`
	StartedAt       string            `json:"startedAt,omitempty"`
	EndAt           string            `json:"endAt,omitempty"`
	DiskSizeMB      int64             `json:"diskSizeMB,omitempty"`
	RestartAttempts int               `json:"restartAttempts,omitempty"`
	RestartAt       *time.Time        `json:"restartAt,omitempty"`
}

// CreateSandboxOptions controls sandbox creation.
type CreateSandboxOptions struct {
	// Template is a template id; Alias addresses by alias instead.
	Template string
	Alias    string
	// TimeoutSeconds follows the three-value semantics: 0/unset = server
	// default, NeverTimeout (-1) = never, N>0 = idle TTL seconds.
	TimeoutSeconds int
	// Timeout, when set, overrides TimeoutSeconds. Zero requests the legacy default.
	Timeout       *int
	Metadata      map[string]string
	CPUCount      *int
	MemoryMB      *int64
	AutoPause     bool
	RootfsSize    string
	RestartPolicy string
	RestartLimit  int
	PostStart     string
	PreStop       string
}

// ListSandboxes lists sandboxes visible to the API key.
func (c *Client) ListSandboxes(ctx context.Context) ([]SandboxInfo, error) {
	var out []SandboxInfo
	if err := c.e2bJSON(ctx, http.MethodGet, "/sandboxes", nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateSandbox boots a sandbox from a template or alias.
func (c *Client) CreateSandbox(ctx context.Context, opts CreateSandboxOptions) (*SandboxInfo, error) {
	return c.createSandbox(ctx, "/sandboxes", opts)
}

// CreateSandboxV2 boots a sandbox through the current E2B endpoint.
func (c *Client) CreateSandboxV2(ctx context.Context, opts CreateSandboxOptions) (*SandboxInfo, error) {
	return c.createSandbox(ctx, "/v2/sandboxes", opts)
}

func (c *Client) createSandbox(ctx context.Context, path string, opts CreateSandboxOptions) (*SandboxInfo, error) {
	templateID := opts.Template
	if templateID == "" {
		templateID = opts.Alias
	}
	if templateID == "" {
		return nil, fmt.Errorf("sdk: CreateSandbox requires Template or Alias")
	}
	timeout := opts.Timeout
	if timeout == nil && opts.TimeoutSeconds != 0 {
		timeout = &opts.TimeoutSeconds
	}
	if timeout != nil && *timeout < NeverTimeout {
		return nil, fmt.Errorf("sdk: sandbox timeout %d is invalid (must be 0, %d (NeverTimeout), or positive seconds)", *timeout, NeverTimeout)
	}
	body := struct {
		TemplateID    string            `json:"templateID"`
		Timeout       *int              `json:"timeout,omitempty"`
		Metadata      map[string]string `json:"metadata,omitempty"`
		CPUCount      *int              `json:"cpuCount,omitempty"`
		MemoryMB      *int64            `json:"memoryMB,omitempty"`
		RootfsSize    string            `json:"rootfsSize,omitempty"`
		RestartPolicy string            `json:"restartPolicy,omitempty"`
		RestartLimit  int               `json:"restartLimit,omitempty"`
		PostStart     string            `json:"postStart,omitempty"`
		PreStop       string            `json:"preStop,omitempty"`
		AutoPause     bool              `json:"autoPause,omitempty"`
	}{TemplateID: templateID, Timeout: timeout, Metadata: opts.Metadata,
		CPUCount: opts.CPUCount, MemoryMB: opts.MemoryMB, AutoPause: opts.AutoPause,
		RootfsSize: opts.RootfsSize, RestartPolicy: opts.RestartPolicy, RestartLimit: opts.RestartLimit,
		PostStart: opts.PostStart, PreStop: opts.PreStop}
	var out SandboxInfo
	if err := c.e2bJSON(ctx, http.MethodPost, path, body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

type SandboxForkError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type SandboxForkResult struct {
	Sandbox *SandboxInfo      `json:"sandbox,omitempty"`
	Error   *SandboxForkError `json:"error,omitempty"`
}

// ForkSandbox creates cold-boot filesystem forks. Each result carries either
// the new sandbox or the error for that fork.
func (c *Client) ForkSandbox(ctx context.Context, id string, count int, timeout *int) ([]SandboxForkResult, error) {
	body := struct {
		Count   int    `json:"count,omitempty"`
		Timeout *int   `json:"timeout,omitempty"`
		Mode    string `json:"mode"`
	}{Count: count, Timeout: timeout, Mode: "fs-only"}
	var out []SandboxForkResult
	if err := c.e2bJSON(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(id)+"/fork", body, &out); err != nil {
		return nil, err
	}
	return out, nil
}

type ListSandboxPageOptions struct {
	Limit     int
	NextToken string
	State     string
	Metadata  map[string]string
}

// ListSandboxPage reads a page from the v2 endpoint and returns its next cursor.
func (c *Client) ListSandboxPage(ctx context.Context, opts ListSandboxPageOptions) ([]SandboxInfo, string, error) {
	q := url.Values{}
	if opts.Limit != 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	if opts.NextToken != "" {
		q.Set("nextToken", opts.NextToken)
	}
	if opts.State != "" {
		q.Set("state", opts.State)
	}
	if len(opts.Metadata) > 0 {
		metadata := url.Values{}
		for key, value := range opts.Metadata {
			metadata.Set(key, value)
		}
		q.Set("metadata", metadata.Encode())
	}
	var out []SandboxInfo
	var headers http.Header
	err := c.e2bJSONHeaders(ctx, http.MethodGet, "/v2/sandboxes?"+q.Encode(), nil, &out, &headers)
	return out, headers.Get("X-Next-Token"), err
}

// ConnectSandbox resumes a paused sandbox or connects to a running one.
func (c *Client) ConnectSandbox(ctx context.Context, id string, timeout *int) (*SandboxInfo, error) {
	body := struct {
		Timeout *int `json:"timeout,omitempty"`
	}{Timeout: timeout}
	var out SandboxInfo
	if err := c.e2bJSON(ctx, http.MethodPost, "/v2/sandboxes/"+url.PathEscape(id)+"/connect", body, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// KillSandbox deletes a sandbox (idempotent server-side).
func (c *Client) KillSandbox(ctx context.Context, sandboxID string) error {
	return c.e2bJSON(ctx, http.MethodDelete, "/sandboxes/"+url.PathEscape(sandboxID), nil, nil)
}

// RefreshSandbox extends the sandbox deadline by duration seconds
// (setTimeout semantics).
func (c *Client) RefreshSandbox(ctx context.Context, sandboxID string, durationSeconds int) error {
	body := map[string]int{"duration": durationSeconds}
	return c.e2bJSON(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(sandboxID)+"/refreshes", body, nil)
}

// VersionInfo mirrors GET /version.
type VersionInfo struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
	Goos    string `json:"goos"`
	Goarch  string `json:"goarch"`
}

// Health pings GET /healthz (no auth).
func (c *Client) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.APIURL+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 400 {
		return fmt.Errorf("sdk: healthz -> %d", resp.StatusCode)
	}
	return nil
}

// Version fetches build metadata (no auth).
func (c *Client) Version(ctx context.Context) (*VersionInfo, error) {
	var v VersionInfo
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.cfg.APIURL+"/version", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("sdk: version -> %d: %s", resp.StatusCode, b)
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&v); err != nil {
		return nil, err
	}
	return &v, nil
}

// e2bJSON performs a request against the E2B surface: root paths, X-API-KEY
// header (the official SDK convention).
func (c *Client) e2bJSON(ctx context.Context, method, path string, body any, out any) error {
	return c.e2bJSONHeaders(ctx, method, path, body, out, nil)
}

func (c *Client) e2bJSONHeaders(ctx context.Context, method, path string, body any, out any, headers *http.Header) error {
	var raw []byte
	if body != nil {
		var err error
		if raw, err = json.Marshal(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.cfg.APIURL+path, bytesOrNil(raw, body))
	if err != nil {
		return err
	}
	req.Header.Set("X-API-KEY", c.cfg.APIKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if headers != nil {
		*headers = resp.Header
	}
	return decodeInto(resp, out)
}
