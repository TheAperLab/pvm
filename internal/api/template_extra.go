package api

// template_extra.go — snapshot→template promotion, inspection, and live
// preview endpoints.

import (
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/config"
	"uml-container/internal/container"
	"uml-container/internal/snapshot"
	"uml-container/internal/state"
	"uml-container/internal/template"

	"github.com/labstack/echo/v4"
)

func canUseTemplate(rec *template.Record, tenant string, write bool) bool {
	if tenant == "" || !strings.HasPrefix(rec.ImageRef, "snapshot:") {
		return true
	}
	if rec.Shared && !write {
		return true
	}
	// A legacy promotion with no recorded tenant remains operator-only.
	return rec.Tenant == tenant
}

func getAuthorizedTemplate(store *template.Store, id, tenant string, write bool) (*template.Record, error) {
	rec, err := store.Get(id)
	if err != nil {
		return nil, err
	}
	return templateForTenant(store, rec, tenant, write)
}

func templateForTenant(store *template.Store, rec *template.Record, tenant string, write bool) (*template.Record, error) {
	if !canUseTemplate(rec, tenant, write) {
		return nil, template.ErrNotFound
	}
	if tenant == "" {
		return rec, nil
	}
	var path string
	var err error
	switch {
	case strings.HasPrefix(rec.ImageRef, "snapshot:"):
		if rec.ImagePath != "" {
			path, err = store.ResolveSnapshotImage(rec)
		}
	case rec.ImagePath != "":
		path, err = store.ResolveTenantImagePath(rec.ImagePath)
	case filepath.IsAbs(rec.ImageRef):
		_, err = store.ResolveTenantImagePath(rec.ImageRef)
	}
	if err != nil {
		return nil, template.ErrNotFound
	}
	if path == "" {
		return rec, nil
	}
	view := *rec
	view.ImagePath = path
	return &view, nil
}

func templateReadError(c echo.Context, err error) error {
	switch {
	case errors.Is(err, template.ErrNotFound):
		return c.JSON(http.StatusNotFound, map[string]string{"error": "template not found"})
	case errors.Is(err, template.ErrInvalid):
		return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	default:
		return echo.NewHTTPError(http.StatusInternalServerError, "template storage could not be read").SetInternal(err)
	}
}

func registerTemplateExtras(api *echo.Group, tmplStore *template.Store) {
	// POST /api/templates/from-snapshot — promote a task snapshot into a
	// READY template (flattened standalone image).
	api.POST("/templates/from-snapshot", func(c echo.Context) error {
		var req struct {
			Task       string `json:"task"`
			SnapshotID string `json:"snapshot_id"`
			Alias      string `json:"alias"`
			Shared     bool   `json:"shared"`
		}
		if err := c.Bind(&req); err != nil {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		unlock := taskLock(req.Task)
		defer unlock()
		st, err := state.LoadState(req.Task)
		tenant := contextString(c, "tenant")
		if tenant != "" && (err != nil || st.Tenant != tenant) {
			return echo.ErrNotFound
		}
		owner := ""
		if err == nil {
			owner = st.Tenant
		}
		if req.Shared {
			master := os.Getenv("API_SECRET")
			if master == "" || subtle.ConstantTimeCompare([]byte(requestKey(c.Request())), []byte(master)) != 1 {
				return echo.ErrForbidden
			}
		}
		if tenant != "" {
			if req.SnapshotID == "" {
				snaps, err := snapshot.ListEventSnapshotsForTenant(req.Task, tenant)
				if err != nil || len(snaps) == 0 {
					return c.JSON(http.StatusNotFound, map[string]string{"error": "task has no snapshots"})
				}
				req.SnapshotID = snaps[len(snaps)-1].ID
			} else if _, err := snapshot.GetEventSnapshotForTenant(req.Task, req.SnapshotID, tenant); err != nil {
				return c.JSON(http.StatusNotFound, map[string]string{"error": "snapshot not found"})
			}
		} else if req.SnapshotID == "" {
			// Without an explicit snapshot, promote the task's NEWEST one.
			ids, err := template.SnapshotIDs(req.Task)
			if err != nil || len(ids) == 0 {
				return c.JSON(http.StatusNotFound, map[string]string{"error": "task has no snapshots"})
			}
			req.SnapshotID = ids[len(ids)-1]
		}
		rec, err := template.CreateSnapshotTemplate(c.Request().Context(), tmplStore, req.Task, req.SnapshotID, req.Alias, owner, req.Shared)
		if err != nil {
			if errors.Is(err, template.ErrSnapshotNotFound) {
				return c.JSON(http.StatusNotFound, map[string]string{"error": err.Error()})
			}
			if errors.Is(err, template.ErrInvalidSnapshotID) {
				return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
			}
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return c.JSON(http.StatusCreated, rec)
	}, requireSnapshotScope)

	// GET /api/templates/:id/inspect — record + image size/hash.
	api.GET("/templates/:id/inspect", func(c echo.Context) error {
		// Record + image stats; the SHARED store keeps the alias index fresh
		// for the sibling GET routes.
		id := c.Param("id")
		rec, err := getAuthorizedTemplate(tmplStore, id, contextString(c, "tenant"), false)
		if err != nil {
			return templateReadError(c, err)
		}
		tmplStore.FillImageStats(rec)
		return c.JSON(http.StatusOK, rec)
	})

	// POST /api/templates/:id/preview — boot an ephemeral sandbox from the
	// template and return its console output (the "does this image actually
	// work" probe). Best-effort cleanup afterwards.
	api.POST("/templates/:id/preview", func(c echo.Context) error {
		var req struct {
			Command        string `json:"command"`
			TimeoutSeconds int    `json:"timeout_seconds"`
		}
		if err := c.Bind(&req); err != nil && !errors.Is(err, echo.ErrNotFound) {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		}
		timeout := 30 * time.Second
		if req.TimeoutSeconds > 0 {
			timeout = time.Duration(req.TimeoutSeconds) * time.Second
			if timeout > 3*time.Minute {
				timeout = 3 * time.Minute
			}
		}

		rec, err := getAuthorizedTemplate(tmplStore, c.Param("id"), contextString(c, "tenant"), false)
		if err != nil {
			return templateReadError(c, err)
		}
		if rec.Status != "READY" || rec.ImagePath == "" {
			return c.JSON(http.StatusConflict, map[string]string{"error": "template is not READY"})
		}
		if _, err := os.Stat("./bin/linux"); err != nil {
			return c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "UML kernel not available (./bin/linux): preview requires a bootable host"})
		}

		// Cryptographically random suffix: a time-modulo value repeats and
		// is predictable, so two previews (or a predicted name) could share
		// a container id and state directory.
		suffix := make([]byte, 6)
		if _, err := rand.Read(suffix); err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": "preview id: " + err.Error()})
		}
		name := fmt.Sprintf("tplpreview-%s-%x", sanitizePreviewName(rec.TemplateID), suffix)
		memBytes, _ := config.ParseMemory("256M")
		cfg := &config.ContainerConfig{
			ID:          name,
			Name:        name,
			Rootfs:      rec.ImagePath,
			Kernel:      "./bin/linux",
			Init:        "/init.sh",
			Memory:      strconv.FormatInt(memBytes, 10),
			MemoryBytes: memBytes,
			Ephemeral:   true, // read-only rootfs: preview never mutates the template
		}
		mgr := container.NewManager(nil)
		// NON-BLOCKING boot: Start (Boot+WaitExit) would hold the handler
		// until the ephemeral guest exits, making the timeout below
		// unenforceable. Boot returns as soon as the process exists; the
		// reaping runs in the background, and cleanupPreview (deferred,
		// always executed) kills whatever is still running when the probe
		// ends — timeout or client disconnect alike.
		booted, err := mgr.Boot(c.Request().Context(), cfg)
		if err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": "preview boot failed: " + err.Error()})
		}
		defer cleanupPreview(name)
		go func() { _ = mgr.WaitExit(name, booted) }()

		// Wait for console output (boot noise or the guest init's banner),
		// bounded by BOTH the probe timeout and the request lifetime.
		dir, err := state.ContainerDir(name)
		if err != nil {
			return c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		logPath := filepath.Join(dir, "logs", "console.log")
		reqCtx := c.Request().Context()
		deadline := time.Now().Add(timeout)
		var out []byte
		for time.Now().Before(deadline) {
			if reqCtx.Err() != nil {
				break // client went away: cleanupPreview (deferred) kills it
			}
			if data, err := os.ReadFile(logPath); err == nil && len(strings.TrimSpace(string(data))) > 0 {
				out = data
				if len(out) > 16*1024 {
					out = out[len(out)-16*1024:]
				}
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
		return c.JSON(http.StatusOK, map[string]interface{}{
			"template_id": rec.TemplateID,
			"name":        name,
			"console":     string(out),
			"timeout":     len(out) == 0,
		})
	})
}

func sanitizePreviewName(id string) string {
	var b strings.Builder
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}

// cleanupPreview kills the preview container and removes its state.
func cleanupPreview(name string) {
	if st, err := state.LoadState(name); err == nil && st.PID > 0 {
		if belongs, _ := ProcBelongsToContainer(st.PID, name); belongs {
			_ = syscall.Kill(st.PID, syscall.SIGKILL)
		}
	}
	if dir, err := state.ContainerDir(name); err == nil {
		_ = os.RemoveAll(dir)
	}
}
