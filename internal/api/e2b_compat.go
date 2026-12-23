// E2B SDK compatibility surface (todo #1).
//
// The official E2B SDKs (JS @e2b/sdk, Python e2b) speak a small REST contract
// at the API host ROOT — not under /api:
//
//	GET    /sandboxes                        list sandboxes
//	POST   /sandboxes                        create sandbox
//	GET    /sandboxes/{sandboxID}            sandbox info (getInfo)
//	DELETE /sandboxes/{sandboxID}            kill sandbox
//	POST   /sandboxes/{sandboxID}/refreshes  keep-alive {duration} seconds
//	POST   /sandboxes/{sandboxID}/connect    resume + optional {timeout}
//
// They authenticate with the X-API-KEY header and build the base URL as
// https://api.{E2B_DOMAIN} — or http://localhost:3000 when E2B_DEBUG is set
// (that is the hook the SDK test in tests/10_test_e2b_sdk.sh uses). Error
// bodies must carry {"message": ...}: the SDKs surface that field verbatim.
//
// Scope: these routes make list/kill/refresh drivable by a real E2B SDK
// against PVM. Full lifecycle compatibility additionally requires an
// envd-compatible daemon inside the guest (the SDK's create() waits for a
// WebSocket on port 49982 before reporting the sandbox ready); that is
// deliberately out of scope here. The legacy /api surface is unchanged.

package api

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	"uml-container/internal/cgroup"
	"uml-container/internal/config"
	"uml-container/internal/container"
	"uml-container/internal/image"
	"uml-container/internal/lifecycle"
	"uml-container/internal/snapshot"
	"uml-container/internal/state"
	"uml-container/internal/template"
)

const (
	// neverTimeoutSentinel is the three-value timeout's "never reclaim"
	// marker (SDK NeverTimeout / E2B NEVER_TIMEOUT).
	neverTimeoutSentinel = -1
	// Legacy E2B create and connect use this window for an explicit zero.
	defaultSandboxTimeout = 5 * time.Minute
)

// e2bCompatKeyAuth authenticates the /sandboxes group. Unlike the /api
// middleware, it accepts BOTH headers the ecosystem uses: X-API-KEY
// (official SDKs) and Authorization: Bearer (curl / PVM's own
// conventions). Unknown keys delegate to the auth callback when one is
// configured (fail-closed), so SDK traffic can ride an external IdP too.
func e2bCompatKeyAuth(reg *KeyRegistry) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			key := c.Request().Header.Get("X-API-KEY")
			if key == "" {
				auth := c.Request().Header.Get("Authorization")
				key = strings.TrimPrefix(auth, "Bearer ")
			}
			id, err := reg.Authenticate(key, c.Request().URL.Path, c.Request().Method)
			if err != nil {
				return authError(c, err)
			}
			c.Set("actor", "e2b-sdk:"+id.Operator)
			if id.Tenant != "" {
				c.Set("tenant", id.Tenant)
			}
			return next(c)
		}
	}
}

// e2bSandboxView is one entry of GET /sandboxes. Field names are camelCase
// exactly as the SDKs read them (sandboxID, clientID, templateID, cpuCount,
// memoryMB, startedAt); alias/metadata are omitted when empty, matching the
// SDKs' conditional spread.
type e2bSandboxView struct {
	SandboxID  string            `json:"sandboxID"`
	ClientID   string            `json:"clientID"`
	TemplateID string            `json:"templateID"`
	CPUCount   int               `json:"cpuCount"`
	MemoryMB   int64             `json:"memoryMB"`
	Alias      string            `json:"alias,omitempty"`
	Metadata   map[string]string `json:"metadata,omitempty"`
	StartedAt  time.Time         `json:"startedAt"`
}

// e2bSandboxInfoView is GET /sandboxes/{sandboxID} — the shape the SDKs'
// getInfo() reads. state is the SDK's two-value view ("running"/"paused");
// endAt mirrors the persisted Deadline (a zero Deadline means "never
// reclaimed", surfaced as the far-future sentinel the SDKs format). Labels,
// template and lifecycle survive a pause because they live in the same
// persisted ContainerState the info read loads.
type e2bSandboxInfoView struct {
	SandboxID       string            `json:"sandboxID"`
	ClientID        string            `json:"clientID"`
	TemplateID      string            `json:"templateID"`
	Alias           string            `json:"alias,omitempty"`
	Metadata        map[string]string `json:"metadata,omitempty"`
	EnvdVersion     string            `json:"envdVersion"`
	EnvdAccessToken string            `json:"envdAccessToken,omitempty"`
	StartedAt       time.Time         `json:"startedAt"`
	EndAt           time.Time         `json:"endAt"`
	State           string            `json:"state"`
	CPUCount        int               `json:"cpuCount"`
	MemoryMB        int64             `json:"memoryMB"`
	DiskSizeMB      int64             `json:"diskSizeMB,omitempty"`
	RestartAttempts int               `json:"restartAttempts,omitempty"`
	RestartAt       *time.Time        `json:"restartAt,omitempty"`
	Lifecycle       *e2bLifecycleView `json:"lifecycle,omitempty"`
}

type e2bLifecycleView struct {
	OnTimeout  string `json:"onTimeout"`
	AutoResume bool   `json:"autoResume"`
}

// e2bNeverEndAt is the endAt surfaced for a never-reclaimed sandbox (zero
// Deadline): the SDKs render it as a far-future date rather than a bogus
// epoch. Kept well inside year 9999 so JS Date formatting stays sane.
var e2bNeverEndAt = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// e2bSandboxState maps a PVM lifecycle status onto the SDK-facing state.
// A suspended task (shallow freeze or deep pause) reads as "paused" and
// the booting/reviving transient states read as "running". Everything
// else — stopped, exited, failed, destroy, or a status this build does
// not recognize — maps to "unknown" instead of falling back to "running":
// defaulting to healthy would let a dead sandbox pass for a live one
// (CubeSandbox 28301e32's default-deny mapping).
func e2bSandboxState(st *state.ContainerState) string {
	switch st.Status {
	case state.StatusSuspended:
		return "paused"
	case state.StatusRunning, state.StatusPending, state.StatusProvisioning,
		state.StatusReady, state.StatusResuming:
		return "running"
	default:
		return "unknown"
	}
}

// sandboxTemplateID prefers the persisted create-time templateID; states
// written before that field existed fall back to the historical Name
// mapping.
func sandboxTemplateID(st *state.ContainerState) string {
	if st.Template != "" {
		return st.Template
	}
	return st.Name
}

// buildE2BSandboxInfo renders the info view for a loaded task state. The
// template/alias/metadata/lifecycle fields are read from the persisted
// state, so a paused sandbox keeps reporting its labels and template.
func buildE2BSandboxInfo(st *state.ContainerState) e2bSandboxInfoView {
	endAt := st.Deadline
	if endAt.IsZero() {
		endAt = e2bNeverEndAt
	}
	var restartAt *time.Time
	if !st.RestartAt.IsZero() {
		at := st.RestartAt
		restartAt = &at
	}
	lc := &e2bLifecycleView{AutoResume: st.AutoResume}
	if st.AutoResume {
		lc.OnTimeout = "pause"
	} else {
		lc.OnTimeout = "kill"
	}
	return e2bSandboxInfoView{
		SandboxID:       st.ID,
		TemplateID:      sandboxTemplateID(st),
		Alias:           st.TemplateAlias,
		ClientID:        "",
		Metadata:        sandboxMetadata(st.Metadata),
		EnvdVersion:     envdCompatVersion(),
		StartedAt:       st.StartedAt,
		EndAt:           endAt,
		State:           e2bSandboxState(st),
		Lifecycle:       lc,
		CPUCount:        st.CPUCount,
		MemoryMB:        st.MemoryMB,
		DiskSizeMB:      st.DiskSizeBytes >> 20,
		RestartAttempts: st.RestartAttempts,
		RestartAt:       restartAt,
	}
}

func sandboxMetadata(metadata map[string]string) map[string]string {
	copy := maps.Clone(metadata)
	for _, key := range []string{state.MetaPIDStart, state.MetaPIDBoot, "pause_mode", "pause_memory", "pause_disk_synced", "restored_pid", "_pre_pause_memory_max", "pause_memory_max"} {
		delete(copy, key)
	}
	return copy
}

// resolveSandboxID maps the ID the SDK sends to a PVM task ID. E2B SDKs call
// kill with `fullID.split("-")[0]` — the segment BEFORE the first dash — so a
// PVM id containing dashes ("web-container") arrives truncated ("web").
// Resolution: exact match first, then unique prefix match; no match is 404,
// an ambiguous prefix is 409.
func resolveSandboxID(shortID string) (string, error) {
	all, err := state.ListAll()
	if err != nil {
		return "", err
	}
	var matches []string
	for _, st := range all {
		// An exact ID always wins, even when it is also a prefix of other
		// task IDs — otherwise killing "web" would 409 just because
		// "web-container" exists.
		if st.ID == shortID {
			return st.ID, nil
		}
		if strings.HasPrefix(st.ID, shortID) {
			matches = append(matches, st.ID)
		}
	}
	switch len(matches) {
	case 1:
		return matches[0], nil
	case 0:
		return "", os.ErrNotExist
	default:
		return "", fmt.Errorf("sandbox prefix %q is ambiguous: %v", shortID, matches)
	}
}

// registerE2BCompat wires the SDK-facing routes onto the echo instance at the
// host root. autoMgr mirrors the legacy start handler's lifecycle wiring.
func registerE2BCompat(e *echo.Echo, reg *KeyRegistry, autoMgr *lifecycle.Manager, templates *template.Store) {
	// Register each route directly on the Echo instance with the auth
	// middleware passed per route. An e.Group("", auth) would make Echo's
	// Group.Use register catch-all RouteNotFound handlers ("" and "/*")
	// wrapped with the group middleware, so unauthenticated WebUI SPA
	// fallback requests would be intercepted with a 401 instead of being
	// served index.html.
	auth := e2bCompatKeyAuth(reg)

	// GET /sandboxes — list all tasks in SDK shape.
	e.GET("/sandboxes", func(c echo.Context) error {
		all, err := state.ListAll()
		if err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
		}
		// Deterministic ordering for SDK/UI refreshes: newest first, with
		// the sandbox ID as the tie-breaker so equal timestamps cannot
		// reshuffle between calls (CubeSandbox b8a57318).
		sort.Slice(all, func(i, j int) bool {
			if !all[i].StartedAt.Equal(all[j].StartedAt) {
				return all[i].StartedAt.After(all[j].StartedAt)
			}
			return all[i].ID < all[j].ID
		})
		views := make([]e2bSandboxView, 0, len(all))
		for _, st := range all {
			if !canAccessE2BSandbox(c, st) {
				continue
			}
			views = append(views, e2bSandboxView{
				SandboxID:  st.ID,
				ClientID:   "",
				TemplateID: sandboxTemplateID(st),
				Metadata:   sandboxMetadata(st.Metadata),
				Alias:      st.TemplateAlias,
				StartedAt:  st.StartedAt,
				CPUCount:   st.CPUCount,
				MemoryMB:   st.MemoryMB,
			})
		}
		return c.JSON(http.StatusOK, views)
	}, auth)

	e.GET("/v2/sandboxes", listE2Bv2Sandboxes, auth)
	create := func(c echo.Context) error {
		var req e2bCreateRequest
		if err := c.Bind(&req); err != nil {
			return e2bError(c, http.StatusBadRequest, err)
		}
		v2 := c.Path() == "/v2/sandboxes"
		// Keep old PicoVM Go clients working during rolling upgrades.
		if !v2 && req.TemplateID == "" {
			req.TemplateID = c.QueryParam("template")
			for key, values := range c.QueryParams() {
				if name, ok := strings.CutPrefix(key, "metadata_"); ok && len(values) != 0 {
					if req.Metadata == nil {
						req.Metadata = make(map[string]string)
					}
					if _, exists := req.Metadata[name]; !exists {
						req.Metadata[name] = values[0]
					}
				}
			}
		}
		if strings.TrimSpace(req.TemplateID) == "" {
			return e2bError(c, http.StatusBadRequest, errors.New("templateID is required"))
		}
		mcpJSON, err := normalizeMCPConfig(req.MCP)
		if err != nil {
			return e2bError(c, http.StatusBadRequest, err)
		}
		timeoutRaw := sandboxTimeoutValue(c, req.Timeout)
		idleFor, neverExpire, err := parseSandboxTimeout(timeoutRaw)
		if v2 && timeoutRaw != "" && (neverExpire || idleFor == 0) && err == nil {
			err = errors.New("timeout must be positive")
		}
		if err != nil {
			return e2bError(c, http.StatusBadRequest, err)
		}
		if !v2 && idleFor == 0 && !neverExpire {
			idleFor = defaultSandboxTimeout
		}
		if req.AutoPauseMemory != nil && !*req.AutoPauseMemory {
			return e2bError(c, http.StatusBadRequest, errors.New("autoPauseMemory=false is unsupported"))
		}
		cpu, mem := 1, int64(512)
		if req.CPUCount != nil {
			cpu = *req.CPUCount
		}
		if req.MemoryMB != nil {
			mem = *req.MemoryMB
		}
		if cpu < 1 || cpu > 1024 || mem < 1 || mem > 1<<20 {
			return e2bError(c, http.StatusBadRequest, errors.New("invalid CPU or memory size"))
		}
		if req.RestartPolicy != "" && req.RestartPolicy != "never" && req.RestartPolicy != "on-failure" {
			return e2bError(c, http.StatusBadRequest, errors.New("restartPolicy must be never or on-failure"))
		}
		if req.RestartLimit < 0 || req.RestartLimit > 20 || len(req.PostStart) > 8192 || len(req.PreStop) > 8192 {
			return e2bError(c, http.StatusBadRequest, errors.New("invalid restart limit or lifecycle hook"))
		}
		if req.RestartPolicy == "on-failure" && req.RestartLimit == 0 {
			req.RestartLimit = 3
		}
		var diskBytes int64
		if size := cmp.Or(req.RootfsSize, req.RootfsSizeLegacy); size != "" {
			diskBytes, err = config.ParseMemory(strings.TrimSuffix(size, "i"))
			if err != nil || diskBytes <= 0 || diskBytes > 1<<50 || diskBytes%4096 != 0 {
				return e2bError(c, http.StatusBadRequest, errors.New("rootfsSize must be a positive aligned size, for example 2Gi"))
			}
		}
		base, templateID, alias, err := resolveE2BTemplate(templates, req.TemplateID, contextString(c, "tenant"))
		if err != nil {
			code := http.StatusBadRequest
			if errors.Is(err, template.ErrNotFound) {
				code = http.StatusNotFound
			} else if errors.Is(err, template.ErrConflict) {
				code = http.StatusConflict
			}
			return e2bError(c, code, err)
		}
		st := state.ContainerState{
			Template: templateID, TemplateAlias: alias, Metadata: req.Metadata,
			MCP: mcpJSON, CPUCount: cpu, MemoryMB: mem,
			Caller: contextString(c, "actor"), Tenant: contextString(c, "tenant"),
			AutoResume: req.AutoPause, E2BAutoPause: req.AutoPause,
			DiskSizeBytes: diskBytes, RestartPolicy: req.RestartPolicy, RestartLimit: req.RestartLimit,
			PostStart: req.PostStart, PreStop: req.PreStop,
		}
		created, err := bootE2BSandbox(c.Request().Context(), autoMgr, base, &st, idleFor, neverExpire)
		if err != nil {
			return e2bError(c, http.StatusInternalServerError, err)
		}
		code := http.StatusOK
		if v2 {
			code = http.StatusCreated
		}
		return c.JSON(code, buildE2BConnection(created))
	}
	e.POST("/sandboxes", create, auth)
	e.POST("/v2/sandboxes", create, auth)
	e.POST("/sandboxes/:sandboxID/fork", forkE2BSandbox(autoMgr), auth)

	// GET /sandboxes/:sandboxID — the SDKs' getInfo(). Resolves the short
	// ID the same way kill does, then renders the persisted state: labels,
	// template and lifecycle survive a pause, and a paused sandbox reports
	// state="paused" with its endAt (Deadline) intact.
	e.GET("/sandboxes/:sandboxID", func(c echo.Context) error {
		shortID := c.Param("sandboxID")
		if !idRegex.MatchString(shortID) {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid sandbox ID"})
		}
		id, err := resolveSandboxID(shortID)
		if errors.Is(err, os.ErrNotExist) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		if err != nil {
			return c.JSON(http.StatusConflict, map[string]string{"message": err.Error()})
		}
		st, err := state.LoadState(id)
		if err != nil || !canAccessE2BSandbox(c, st) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		return c.JSON(http.StatusOK, buildE2BSandboxInfo(st))
	}, auth)

	// DELETE /sandboxes/:sandboxID — kill + remove, mirroring the semantics
	// of DELETE /api/containers/:id (PID-reuse-checked process kill, clone
	// guard via snapshot.PrepareDelete, directory removal).
	e.DELETE("/sandboxes/:sandboxID", func(c echo.Context) error {
		shortID := c.Param("sandboxID")
		if !idRegex.MatchString(shortID) {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid sandbox ID"})
		}
		id, err := resolveSandboxID(shortID)
		if errors.Is(err, os.ErrNotExist) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		if err != nil {
			return c.JSON(http.StatusConflict, map[string]string{"message": err.Error()})
		}

		// Serialize against a concurrent refresh of the same sandbox: the
		// refresh handler rewrites state.json, so a delete racing it would
		// resurrect a just-killed sandbox on disk.
		release := taskLock(id)
		defer release()

		// Kill the process if it is really still ours (PID may be reused).
		st, err := state.LoadState(id)
		if err != nil || !canAccessE2BSandbox(c, st) {
			return e2bError(c, http.StatusNotFound, errors.New("sandbox not found"))
		}
		if st.Status == state.StatusResuming {
			return e2bError(c, http.StatusConflict, errors.New("sandbox restore is in progress"))
		}
		if err := snapshot.CheckDelete(id); err != nil {
			if errors.Is(err, snapshot.ErrHasClones) {
				return e2bError(c, http.StatusConflict, err)
			}
			return e2bError(c, http.StatusInternalServerError, err)
		}
		if state.PIDIdentityOK(st) {
			runPreStop(c.Request().Context(), st)
			if proc, perr := os.FindProcess(st.PID); perr == nil {
				if belongs, _ := ProcBelongsToContainer(st.PID, id); belongs {
					if killErr := proc.Kill(); killErr != nil && killErr.Error() != "os: process already finished" {
						return c.JSON(http.StatusInternalServerError, map[string]string{
							"message": fmt.Sprintf("failed to kill process %d: %v", st.PID, killErr),
						})
					}
				}
			}
		}

		dir, err := state.ContainerDir(id)
		if err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
		}
		if err := preserveLifecycleTransitions(st, dir); err != nil {
			return e2bError(c, http.StatusInternalServerError, fmt.Errorf("preserve lifecycle events: %w", err))
		}
		if err := snapshot.RemoveContainer(c.Request().Context(), id); err != nil {
			if errors.Is(err, snapshot.ErrHasClones) {
				return e2bError(c, http.StatusConflict, err)
			}
			return c.JSON(http.StatusInternalServerError, map[string]string{
				"message": fmt.Sprintf("failed to remove sandbox directory: %v", err),
			})
		}
		taskActivity.Delete(id)
		queueLifecycleDeletion(id, st)
		return c.JSON(http.StatusOK, map[string]string{"message": "killed"})
	}, auth)

	// POST /sandboxes/:sandboxID/refreshes — keep-alive: push the task's
	// Deadline out by `duration` seconds (the SDKs cap at 3600; enforce the
	// same bound server-side).
	e.POST("/sandboxes/:sandboxID/refreshes", func(c echo.Context) error {
		shortID := c.Param("sandboxID")
		if !idRegex.MatchString(shortID) {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid sandbox ID"})
		}
		var req struct {
			Duration int64 `json:"duration"`
		}
		if err := c.Bind(&req); err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": err.Error()})
		}
		if req.Duration < neverTimeoutSentinel || req.Duration > 3600 {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": "duration must be -1 (never expire) or between 0 and 3600 seconds"})
		}
		id, err := resolveSandboxID(shortID)
		if errors.Is(err, os.ErrNotExist) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		if err != nil {
			return c.JSON(http.StatusConflict, map[string]string{"message": err.Error()})
		}
		// Serialize with both DELETE and lifecycle writers such as incident freeze.
		release := taskLock(id)
		defer release()
		unlock, err := state.LockLifecycle(id)
		if err != nil {
			return e2bError(c, http.StatusConflict, err)
		}
		defer unlock()
		st, err := state.LoadState(id)
		if err != nil || !canAccessE2BSandbox(c, st) {
			return e2bError(c, http.StatusNotFound, errors.New("sandbox not found"))
		}
		// duration=-1 is the NEVER_TIMEOUT sentinel: clear the deadline so
		// the watchdog stops reclaiming this sandbox (runtime set_timeout
		// with the never value).
		if req.Duration == neverTimeoutSentinel {
			st.Deadline = time.Time{}
		} else {
			st.Deadline = time.Now().UTC().Add(time.Duration(req.Duration) * time.Second)
		}
		if err := state.SaveState(id, st); err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
		}
		return c.JSON(http.StatusOK, map[string]string{"message": "ok"})
	}, auth)

	// POST /sandboxes/:sandboxID/connect — the SDKs' Sandbox.connect():
	// resolve the (possibly short) id, resume the sandbox when it was
	// paused, optionally extend its lifetime by `timeout` seconds (same
	// three-value contract as create), and return the info shape getInfo()
	// reads. An omitted body/field means "just connect", which leaves the
	// deadline untouched.
	connect := func(c echo.Context) error {
		shortID := c.Param("sandboxID")
		if !idRegex.MatchString(shortID) {
			return c.JSON(http.StatusBadRequest, map[string]string{"message": "invalid sandbox ID"})
		}
		var req struct {
			Timeout *int  `json:"timeout"`
			Memory  *bool `json:"memory"`
		}
		if err := c.Bind(&req); err != nil {
			return e2bError(c, http.StatusBadRequest, err)
		}
		if req.Memory != nil && !*req.Memory {
			return e2bError(c, http.StatusBadRequest, errors.New("memory=false is unsupported"))
		}
		v2 := c.Path() == "/v2/sandboxes/:sandboxID/connect"
		timeoutRaw := sandboxTimeoutValue(c, req.Timeout)
		idleFor, neverExpire, terr := parseSandboxTimeout(timeoutRaw)
		if v2 && timeoutRaw != "" && (neverExpire || idleFor == 0) && terr == nil {
			terr = errors.New("timeout must be positive")
		}
		if terr != nil {
			return e2bError(c, http.StatusBadRequest, terr)
		}
		if !v2 && idleFor == 0 && !neverExpire {
			idleFor = defaultSandboxTimeout
		}
		id, err := resolveSandboxID(shortID)
		if errors.Is(err, os.ErrNotExist) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		if err != nil {
			return c.JSON(http.StatusConflict, map[string]string{"message": err.Error()})
		}
		// Same per-sandbox lock as pause/resume/delete: the resume and the
		// deadline rewrite must not interleave with another transition.
		release := taskLock(id)
		defer release()
		st, err := state.LoadState(id)
		if err != nil || !canAccessE2BSandbox(c, st) {
			return c.JSON(http.StatusNotFound, map[string]string{"message": "sandbox not found"})
		}
		switch st.Status {
		case state.StatusSuspended, state.StatusResuming:
			// Connecting to a paused sandbox brings it back, mirroring the
			// SDKs (a deep pause revives via criu, a shallow one via thaw).
			if lifecycle.IsDeepPaused(id) {
				if derr := autoMgr.DeepResume(id); derr != nil {
					return c.JSON(http.StatusConflict, map[string]string{"message": "deep resume failed: " + derr.Error()})
				}
			} else if rerr := autoMgr.Resume(id); rerr != nil {
				return c.JSON(http.StatusConflict, map[string]string{"message": "resume failed: " + rerr.Error()})
			}
			st, err = state.LoadState(id)
			if err != nil {
				return c.JSON(http.StatusInternalServerError, map[string]string{"message": err.Error()})
			}
		case state.StatusRunning:
			// Already live: nothing to resume.
		default:
			return c.JSON(http.StatusConflict, map[string]string{
				"message": fmt.Sprintf("sandbox is %s and cannot be connected to", st.Status),
			})
		}
		// Terminal-state check AFTER any resume + reload, not just as a
		// preflight: a sandbox that exited while being revived must not
		// surface as a successful connect (CubeSandbox cbaf1212).
		if st.Status != state.StatusRunning {
			return c.JSON(http.StatusConflict, map[string]string{
				"message": fmt.Sprintf("sandbox is %s and cannot be connected to", st.Status),
			})
		}
		// A connect WITHOUT a timeout leaves the deadline alone; a supplied
		// one applies the create-time contract (-1 = never, 0 = expire
		// immediately, omitted = default window, N>0 = N seconds).
		if v2 || timeoutRaw != "" || (st.E2BAutoPause && !st.Deadline.IsZero()) {
			unlock, err := state.LockLifecycle(id)
			if err != nil {
				return e2bError(c, http.StatusConflict, err)
			}
			defer unlock()
			st, err = state.LoadState(id)
			if err != nil {
				return e2bError(c, http.StatusInternalServerError, err)
			}
			if !canAccessE2BSandbox(c, st) {
				return e2bError(c, http.StatusNotFound, errors.New("sandbox not found"))
			}
			if st.Status != state.StatusRunning {
				return e2bError(c, http.StatusConflict, fmt.Errorf("sandbox is %s and cannot be connected to", st.Status))
			}
			if !v2 && timeoutRaw == "" && st.Deadline.IsZero() {
				return c.JSON(http.StatusOK, buildE2BConnection(st))
			}
			if neverExpire {
				st.Deadline = time.Time{}
			} else {
				deadline := time.Now().UTC().Add(idleFor)
				if !v2 || (!st.Deadline.IsZero() && st.Deadline.Before(deadline)) {
					st.Deadline = deadline
				}
			}
			if serr := state.SaveState(id, st); serr != nil {
				return c.JSON(http.StatusInternalServerError, map[string]string{"message": serr.Error()})
			}
		}
		return c.JSON(http.StatusOK, buildE2BConnection(st))
	}
	e.POST("/sandboxes/:sandboxID/connect", connect, auth)
	e.POST("/v2/sandboxes/:sandboxID/connect", connect, auth)
}

// normalizeMCPConfig validates the E2B create request's opaque `mcp` field
// and returns the canonical JSON to persist. E2B's Mcp schema is
// additionalProperties:{} and nullable, so any JSON object is accepted and
// a null/absent value yields "". Arrays and scalars are rejected: the
// gateway config is a map of named MCP servers, and accepting a scalar
// would store a value no launcher can consume.
func normalizeMCPConfig(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return "", fmt.Errorf("mcp must be a JSON object of MCP servers: %v", err)
	}
	canon, err := json.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("mcp marshal: %v", err)
	}
	return string(canon), nil
}

// parseSandboxTimeout parses the timeout's wire values. The route determines
// the meaning of zero. The boolean is true only for the never-expire sentinel.
func parseSandboxTimeout(raw string) (time.Duration, bool, error) {
	if raw == "" {
		return defaultSandboxTimeout, false, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false, fmt.Errorf("timeout must be an integer number of seconds")
	}
	switch {
	case n < neverTimeoutSentinel:
		return 0, false, fmt.Errorf("timeout must be 0, -1 (never), or a positive number of seconds")
	case n == neverTimeoutSentinel:
		return 0, true, nil
	case n == 0:
		return 0, false, nil
	default:
		return time.Duration(n) * time.Second, false, nil
	}
}

// teardownBootedSandbox kills a just-booted sandbox whose create must fail,
// reaps it synchronously (no background reaper owns the process yet), and
// removes its state directory. Best-effort: the create is already failing.
func teardownBootedSandbox(mgr *container.Manager, id string, b *container.Booted) {
	if b != nil && b.Process != nil && b.Process.Cmd != nil && b.Process.Cmd.Process != nil {
		_ = b.Process.Cmd.Process.Kill()
	}
	_ = mgr.WaitExit(id, b)
	if dir, err := state.ContainerDir(id); err == nil {
		_ = os.RemoveAll(dir)
	}
}

type e2bCreateRequest struct {
	TemplateID       string            `json:"templateID"`
	Metadata         map[string]string `json:"metadata"`
	Timeout          *int              `json:"timeout"`
	CPUCount         *int              `json:"cpuCount"`
	MemoryMB         *int64            `json:"memoryMB"`
	AutoPause        bool              `json:"autoPause"`
	AutoPauseMemory  *bool             `json:"autoPauseMemory"`
	MCP              json.RawMessage   `json:"mcp"`
	RootfsSize       string            `json:"rootfsSize"`
	RootfsSizeLegacy string            `json:"rootfs_size"`
	RestartPolicy    string            `json:"restartPolicy"`
	RestartLimit     int               `json:"restartLimit"`
	PostStart        string            `json:"postStart"`
	PreStop          string            `json:"preStop"`
}

func e2bError(c echo.Context, status int, err error) error {
	return c.JSON(status, map[string]string{"message": err.Error()})
}

func buildE2BConnection(st *state.ContainerState) e2bSandboxInfoView {
	view := buildE2BSandboxInfo(st)
	if dir, err := state.ContainerDir(st.ID); err == nil {
		if token, err := os.ReadFile(filepath.Join(dir, "envd-token")); err == nil {
			view.EnvdAccessToken = string(token)
		}
	}
	return view
}

func canAccessE2BSandbox(c echo.Context, st *state.ContainerState) bool {
	tenant := contextString(c, "tenant")
	return tenant == "" || tenant == st.Tenant
}

func contextString(c echo.Context, key string) string {
	value, _ := c.Get(key).(string)
	return value
}

func sandboxTimeoutValue(c echo.Context, timeout *int) string {
	raw := c.QueryParam("timeout")
	if raw == "" && timeout != nil {
		raw = strconv.Itoa(*timeout)
	}
	return raw
}

func listE2Bv2Sandboxes(c echo.Context) error {
	limit := 100
	if raw := c.QueryParam("limit"); raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 1000 {
			return e2bError(c, http.StatusBadRequest, errors.New("limit must be between 1 and 1000"))
		}
	}
	wanted := map[string]bool{}
	states := c.QueryParam("state")
	if states == "" {
		states = "running,paused"
	}
	for _, name := range strings.Split(states, ",") {
		switch name {
		case "running", "paused", "unknown":
			wanted[name] = true
		default:
			return e2bError(c, http.StatusBadRequest, fmt.Errorf("invalid sandbox state %q", name))
		}
	}
	metadata, err := url.ParseQuery(c.QueryParam("metadata"))
	if err != nil {
		return e2bError(c, http.StatusBadRequest, errors.New("invalid metadata filter"))
	}
	type cursor struct {
		At time.Time `json:"at"`
		ID string    `json:"id"`
	}
	var after cursor
	if raw := c.QueryParam("nextToken"); raw != "" {
		decoded, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(decoded, &after) != nil || !idRegex.MatchString(after.ID) {
			return e2bError(c, http.StatusBadRequest, errors.New("invalid nextToken"))
		}
	}
	all, err := state.ListAll()
	if err != nil {
		return e2bError(c, http.StatusInternalServerError, err)
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].StartedAt.Equal(all[j].StartedAt) {
			return all[i].StartedAt.After(all[j].StartedAt)
		}
		return all[i].ID < all[j].ID
	})
	page := make([]e2bSandboxInfoView, 0, min(len(all), limit))
	tenant := contextString(c, "tenant")
	for _, st := range all {
		if !wanted[e2bSandboxState(st)] || (tenant != "" && st.Tenant != tenant) {
			continue
		}
		if after.ID != "" && (st.StartedAt.After(after.At) || (st.StartedAt.Equal(after.At) && st.ID <= after.ID)) {
			continue
		}
		match := true
		for key, expected := range metadata {
			value, ok := st.Metadata[key]
			if !ok || len(expected) != 1 || expected[0] != value {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		if len(page) == limit {
			last := page[len(page)-1]
			next, err := json.Marshal(cursor{At: last.StartedAt, ID: last.SandboxID})
			if err != nil {
				return e2bError(c, http.StatusInternalServerError, err)
			}
			c.Response().Header().Set("X-Next-Token", base64.RawURLEncoding.EncodeToString(next))
			break
		}
		page = append(page, buildE2BSandboxInfo(st))
	}
	return c.JSON(http.StatusOK, page)
}

func resolveE2BTemplate(store *template.Store, id, tenant string) (rootfs, templateID, alias string, err error) {
	if filepath.IsAbs(id) {
		rootfs, err = validateAPIRootfs(id)
		if err == nil && tenant != "" && store.OwnsImagePath(rootfs) {
			return "", "", "", template.ErrNotFound
		}
		return rootfs, id, "", err
	}
	if strings.ContainsAny(id, `/\`) {
		return "", "", "", fmt.Errorf("%w: invalid template identifier", template.ErrInvalid)
	}
	templateID, err = store.ResolveIdentifier(id)
	if err != nil {
		return "", "", "", err
	}
	record, err := getAuthorizedTemplate(store, templateID, tenant, false)
	if err != nil {
		return "", "", "", err
	}
	if record.Status != "READY" {
		return "", "", "", fmt.Errorf("%w: template %s is %s", template.ErrConflict, templateID, record.Status)
	}
	rootfs, err = validateAPIRootfs(record.ImagePath)
	if err != nil {
		rootfs, err = store.ResolveSnapshotImage(record)
	}
	return rootfs, templateID, record.Alias, err
}

var errSandboxNotLaunched = errors.New("sandbox did not start")

func bootE2BSandbox(ctx context.Context, autoMgr *lifecycle.Manager, base string, options *state.ContainerState, idleFor time.Duration, neverExpire bool) (_ *state.ContainerState, retErr error) {
	launchAttempted, reservedDir := false, false
	defer func() {
		if retErr != nil && (errors.Is(retErr, container.ErrGuestNotLaunched) ||
			!launchAttempted && (reservedDir || !errors.Is(retErr, os.ErrExist))) {
			retErr = fmt.Errorf("%w: %w", errSandboxNotLaunched, retErr)
		}
	}()
	id := options.ID
	if id == "" {
		id = "sbx" + strings.ReplaceAll(uuid.NewString(), "-", "")
	}
	dir, err := state.ContainerDir(id)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	reservedDir = true
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(dir)
		}
	}()
	disk := filepath.Join(dir, "rootfs.img")
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(dir, "envd-token"), []byte(base64.RawURLEncoding.EncodeToString(token[:])), 0o600); err != nil {
		return nil, err
	}
	if err := image.CloneRootfs(ctx, base, disk); err != nil {
		return nil, err
	}
	if options.DiskSizeBytes > 0 {
		if err := image.GrowExt4(ctx, disk, options.DiskSizeBytes); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mgr := container.NewManager(nil)
	mgr.Autopause = autoMgr
	cfg := e2bBootConfig(id, disk, options)
	launchAttempted = true
	b, err := mgr.Boot(context.WithoutCancel(ctx), cfg)
	if err != nil {
		return nil, err
	}
	if err := container.RunPostStartHook(ctx, id, options.PostStart); err != nil {
		teardownBootedSandbox(mgr, id, b)
		return nil, err
	}
	st, err := state.LoadState(id)
	if err == nil {
		// Keep the host's process stamp separate from user-provided metadata.
		if st.Metadata == nil {
			st.Metadata = make(map[string]string)
		}
		maps.Copy(st.Metadata, sandboxMetadata(options.Metadata))
		st.Template, st.TemplateAlias = options.Template, options.TemplateAlias
		st.CPUCount, st.MemoryMB = options.CPUCount, options.MemoryMB
		st.MCP, st.Tenant, st.Caller = options.MCP, options.Tenant, options.Caller
		st.AutoResume, st.E2BAutoPause = options.AutoResume, options.E2BAutoPause
		st.E2BSandbox = true
		st.RestartPolicy, st.RestartLimit = options.RestartPolicy, options.RestartLimit
		st.PostStart, st.PreStop = options.PostStart, options.PreStop
		if info, statErr := os.Stat(disk); statErr == nil {
			st.DiskSizeBytes = info.Size()
		}
		if !neverExpire {
			st.Deadline = time.Now().UTC().Add(idleFor)
		}
		err = state.SaveState(id, st)
	}
	if err != nil {
		teardownBootedSandbox(mgr, id, b)
		return nil, err
	}
	keep = true
	go func() { _ = mgr.WaitExit(id, b) }()
	return st, nil
}

func e2bBootConfig(id, disk string, options *state.ContainerState) *config.ContainerConfig {
	return &config.ContainerConfig{
		ID: id, Name: id, Rootfs: disk, Kernel: cmp.Or(os.Getenv("PVM_KERNEL"), "./bin/linux"), Init: "/init.sh",
		Memory: strconv.FormatInt(options.MemoryMB, 10) + "M", MemoryBytes: options.MemoryMB << 20, CPU: options.CPUCount,
	}
}

func forkE2BSandbox(autoMgr *lifecycle.Manager) echo.HandlerFunc {
	return func(c echo.Context) error {
		var req struct {
			Count   *int   `json:"count"`
			Timeout *int   `json:"timeout"`
			Mode    string `json:"mode"`
		}
		if err := c.Bind(&req); err != nil {
			return e2bError(c, http.StatusBadRequest, err)
		}
		count := 1
		if req.Count != nil {
			count = *req.Count
		}
		if count < 1 || count > 100 {
			return e2bError(c, http.StatusBadRequest, errors.New("count must be between 1 and 100"))
		}
		if req.Mode != "" && req.Mode != "fs-only" && req.Mode != "filesystem" {
			return e2bError(c, http.StatusBadRequest, errors.New("only filesystem forks are supported"))
		}
		duration, never, err := parseSandboxTimeout(sandboxTimeoutValue(c, req.Timeout))
		if err != nil || duration <= 0 || never {
			return e2bError(c, http.StatusBadRequest, errors.New("timeout must be positive"))
		}
		shortID := c.Param("sandboxID")
		if !idRegex.MatchString(shortID) {
			return e2bError(c, http.StatusBadRequest, errors.New("invalid sandbox ID"))
		}
		id, err := resolveSandboxID(shortID)
		if errors.Is(err, os.ErrNotExist) {
			return e2bError(c, http.StatusNotFound, errors.New("sandbox not found"))
		}
		if err != nil {
			return e2bError(c, http.StatusConflict, err)
		}
		release := taskLock(id)
		defer release()
		unlockLifecycle, err := state.LockLifecycle(id)
		if err != nil {
			return e2bError(c, http.StatusConflict, err)
		}
		defer unlockLifecycle()
		st, err := state.LoadState(id)
		tenant := contextString(c, "tenant")
		if err != nil || (tenant != "" && tenant != st.Tenant) {
			return e2bError(c, http.StatusNotFound, errors.New("sandbox not found"))
		}
		if !st.E2BSandbox || (st.Status != state.StatusRunning && st.Status != state.StatusSuspended) {
			return e2bError(c, http.StatusConflict, errors.New("sandbox cannot be forked in its current state"))
		}
		dir, err := state.ContainerDir(id)
		if err != nil {
			return e2bError(c, http.StatusInternalServerError, err)
		}
		staging, err := os.MkdirTemp(dir, ".fork-")
		if err != nil {
			return e2bError(c, http.StatusInternalServerError, err)
		}
		defer os.RemoveAll(staging)
		base := filepath.Join(staging, "rootfs.img")
		ctx := c.Request().Context()
		cg := cgroup.NewManager()
		deepPaused := st.Status == state.StatusSuspended && st.Metadata["pause_mode"] == "deep"
		if deepPaused {
			if st.Metadata["pause_disk_synced"] != "true" {
				return e2bError(c, http.StatusConflict, errors.New("resume the source sandbox before forking an unflushed deep checkpoint"))
			}
			wait, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := cg.WaitEmpty(wait, id)
			cancel()
			if err != nil {
				return e2bError(c, http.StatusConflict, err)
			}
		} else {
			if !state.PIDIdentityOK(st) {
				return e2bError(c, http.StatusConflict, errors.New("sandbox process is gone"))
			}
			syncGuest := func() error { return container.RunLifecycleHook(ctx, id, "sync") }
			if st.Status == state.StatusSuspended {
				if err := autoMgr.RunWhileShallowPaused(ctx, st, syncGuest); err != nil {
					return e2bError(c, http.StatusConflict, fmt.Errorf("flush and refreeze guest filesystem before fork: %w", err))
				}
			} else {
				if err := syncGuest(); err != nil {
					return e2bError(c, http.StatusConflict, fmt.Errorf("flush guest filesystem before fork: %w", err))
				}
				wait, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := cg.FreezeAndWait(wait, id)
				cancel()
				if err != nil {
					return e2bError(c, http.StatusConflict, errors.Join(err, cg.Thaw(id)))
				}
			}
		}
		err = image.CloneRootfs(ctx, filepath.Join(dir, "rootfs.img"), base)
		if st.Status == state.StatusRunning {
			err = errors.Join(err, cg.Thaw(id))
		}
		if err != nil {
			return e2bError(c, http.StatusInternalServerError, err)
		}
		type forkError struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		type result struct {
			Sandbox *e2bSandboxInfoView `json:"sandbox,omitempty"`
			Error   *forkError          `json:"error,omitempty"`
		}
		opts := &state.ContainerState{
			Template: st.Template, TemplateAlias: st.TemplateAlias, Tenant: st.Tenant,
			Caller: contextString(c, "actor"), CPUCount: st.CPUCount, MemoryMB: st.MemoryMB,
			Metadata: sandboxMetadata(st.Metadata), MCP: st.MCP,
			AutoResume: st.AutoResume, E2BAutoPause: st.E2BAutoPause,
			RestartPolicy: st.RestartPolicy, RestartLimit: st.RestartLimit, PostStart: st.PostStart, PreStop: st.PreStop,
		}
		checkpoint, err := os.Open(base)
		if err != nil {
			return e2bError(c, http.StatusInternalServerError, err)
		}
		defer checkpoint.Close()
		unlockLifecycle()
		release()
		base = fmt.Sprintf("/proc/self/fd/%d", checkpoint.Fd())
		results := make([]result, 0, count)
		for range count {
			child, err := bootE2BSandbox(ctx, autoMgr, base, opts, duration, false)
			if err != nil {
				results = append(results, result{Error: &forkError{Code: http.StatusInternalServerError, Message: err.Error()}})
				continue
			}
			view := buildE2BConnection(child)
			results = append(results, result{Sandbox: &view})
		}
		return c.JSON(http.StatusCreated, results)
	}
}
