package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"uml-container/internal/snapshot"
	"uml-container/internal/state"

	"github.com/labstack/echo/v4"
)

func setupTestServer(t *testing.T) (*echo.Echo, string) {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("PVM_STATE_ROOT", filepath.Join(tmp, "containers"))
	t.Setenv("PVM_AUDIT_ROOT", filepath.Join(tmp, "audit"))
	t.Setenv("PVM_VOLUME_ROOT", filepath.Join(tmp, "volumes"))
	t.Setenv("API_SECRET", "test-secret")

	origStateRoot := state.Root()
	state.SetRoot(filepath.Join(tmp, "containers"))
	t.Cleanup(func() {
		state.SetRoot(origStateRoot)
	})

	e, err := NewE2BServer()
	if err != nil {
		t.Fatalf("NewE2BServer: %v", err)
	}

	return e, tmp
}

func TestAPI_SnapshotsEnforceTenantOwnership(t *testing.T) {
	t.Setenv("PVM_API_KEYS", "owner-key:owner:tenant-a,peer-key:peer:tenant-b,unscoped-key:master")
	t.Setenv("PVM_APPROVER_KEYS", "approval-key")
	e, _ := setupTestServer(t)
	const taskID = "tenant-task"
	st := &state.ContainerState{ID: taskID, Status: state.StatusReady, Tenant: "tenant-a"}
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatal(err)
	}
	request := func(method, path, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+key)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}
	task := "/api/tasks/" + taskID
	snapshots := task + "/snapshots"
	created := request(http.MethodPost, snapshots, "owner-key", `{"filesystem_only":true}`)
	if created.Code != http.StatusOK {
		t.Fatalf("owner create: %d %s", created.Code, created.Body)
	}
	var snap snapshot.EventSnapshot
	if err := json.Unmarshal(created.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	target := snapshots + "/" + snap.ID
	rollback := `{"snapshot_id":"` + snap.ID + `","force":true}`
	for _, tc := range []struct{ name, method, path, body string }{
		{"create", http.MethodPost, snapshots, "{}"},
		{"list", http.MethodGet, snapshots, ""},
		{"get", http.MethodGet, target, ""},
		{"delete", http.MethodDelete, target, ""},
		{"clone", http.MethodPost, task + "/clone", `{"new_id":"tenant-clone"}`},
		{"rollback", http.MethodPost, task + "/rollback", rollback},
		{"legacy rollback", http.MethodPost, "/api/containers/" + taskID + "/rollback", rollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := request(tc.method, tc.path, "peer-key", tc.body)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("foreign tenant got %d %s", rec.Code, rec.Body)
			}
			for _, key := range []string{"unscoped-key", "approval-key"} {
				rec := request(tc.method, tc.path, key, tc.body)
				if rec.Code != http.StatusForbidden {
					t.Fatalf("unscoped credential got %d %s", rec.Code, rec.Body)
				}
			}
		})
	}
	if rec := request(http.MethodPost, task+"/rollback", "owner-key", rollback); rec.Code != http.StatusOK {
		t.Fatalf("owner rollback: %d %s", rec.Code, rec.Body)
	}
	st.Tenant = "tenant-b"
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatal(err)
	}
	if rec := request(http.MethodGet, snapshots, "peer-key", ""); rec.Code != http.StatusOK || rec.Body.String() != "[]\n" {
		t.Fatalf("new tenant listed historical snapshots: %d %s", rec.Code, rec.Body)
	}
	if rec := request(http.MethodPost, task+"/rollback", "peer-key", rollback); rec.Code != http.StatusNotFound {
		t.Fatalf("new tenant accessed the former tenant's snapshot: %d %s", rec.Code, rec.Body)
	}
	promote := `{"task":"` + taskID + `","snapshot_id":"` + snap.ID + `","alias":"tenant-template"}`
	if rec := request(http.MethodPost, "/api/templates/from-snapshot", "peer-key", promote); rec.Code != http.StatusNotFound {
		t.Fatalf("new tenant promoted the former tenant's snapshot: %d %s", rec.Code, rec.Body)
	}
	if rec := request(http.MethodGet, target, "test-secret", ""); rec.Code != http.StatusOK {
		t.Fatalf("operator get: %d %s", rec.Code, rec.Body)
	}
}

func TestAPI_EventSnapshotLifecycle(t *testing.T) {
	e, _ := setupTestServer(t)

	taskID := "task-api-snap"
	cDir, _ := state.ContainerDir(taskID)
	_ = os.MkdirAll(cDir, 0755)
	_ = state.SaveState(taskID, &state.ContainerState{
		ID:        taskID,
		Status:    state.StatusRunning,
		StartedAt: time.Now().UTC(),
	})

	// 1. POST /api/tasks/:id/snapshots
	body := `{"event_id":"step-1","audit_hash":"hash-123","metadata":{"action":"init"}}`
	req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/snapshots", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("POST snapshot code = %d, body: %s", rec.Code, rec.Body.String())
	}
	var snap snapshot.EventSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if snap.EventID != "step-1" || snap.AuditHash != "hash-123" {
		t.Errorf("unexpected snapshot: %+v", snap)
	}

	// 2. GET /api/tasks/:id/snapshots
	reqList := httptest.NewRequest(http.MethodGet, "/api/tasks/"+taskID+"/snapshots", nil)
	reqList.Header.Set("Authorization", "Bearer test-secret")
	recList := httptest.NewRecorder()
	e.ServeHTTP(recList, reqList)

	if recList.Code != http.StatusOK {
		t.Fatalf("GET snapshots code = %d", recList.Code)
	}
	var list []snapshot.EventSnapshot
	if err := json.Unmarshal(recList.Body.Bytes(), &list); err != nil || len(list) != 1 {
		t.Fatalf("unexpected list: %s (err=%v)", recList.Body.String(), err)
	}

	// 3. GET /api/tasks/:id/snapshots/:snapId
	reqGet := httptest.NewRequest(http.MethodGet, "/api/tasks/"+taskID+"/snapshots/"+snap.ID, nil)
	reqGet.Header.Set("Authorization", "Bearer test-secret")
	recGet := httptest.NewRecorder()
	e.ServeHTTP(recGet, reqGet)

	if recGet.Code != http.StatusOK {
		t.Fatalf("GET single snapshot code = %d", recGet.Code)
	}

	// 4. POST /api/tasks/:id/clone
	cloneBody := `{"new_id":"task-api-cloned"}`
	reqClone := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/clone", bytes.NewBufferString(cloneBody))
	reqClone.Header.Set("Content-Type", "application/json")
	reqClone.Header.Set("Authorization", "Bearer test-secret")
	recClone := httptest.NewRecorder()
	e.ServeHTTP(recClone, reqClone)

	if recClone.Code != http.StatusOK {
		t.Fatalf("POST clone code = %d, body: %s", recClone.Code, recClone.Body.String())
	}

	// 5. POST /api/tasks/:id/rollback
	rbBody := `{"snapshot_id":"` + snap.ID + `"}`
	reqRb := httptest.NewRequest(http.MethodPost, "/api/tasks/"+taskID+"/rollback", bytes.NewBufferString(rbBody))
	reqRb.Header.Set("Content-Type", "application/json")
	reqRb.Header.Set("Authorization", "Bearer test-secret")
	recRb := httptest.NewRecorder()
	e.ServeHTTP(recRb, reqRb)

	if recRb.Code != http.StatusOK {
		t.Fatalf("POST rollback code = %d, body: %s", recRb.Code, recRb.Body.String())
	}
	var rbResp struct {
		State *state.ContainerState `json:"state"`
	}
	if err := json.Unmarshal(recRb.Body.Bytes(), &rbResp); err != nil {
		t.Fatalf("unmarshal rollback resp: %v", err)
	}
	if rbResp.State == nil {
		t.Fatalf("rollback response must carry the reloaded state, got null: %s", recRb.Body.String())
	}

	// 6. Error scenarios: duplicate clone (409), unknown snapshot rollback
	// (404), and a clone request missing new_id (400).
	doReq := func(t *testing.T, path, body string) int {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer test-secret")
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec.Code
	}

	t.Run("DuplicateCloneReturns409", func(t *testing.T) {
		if code := doReq(t, "/api/tasks/"+taskID+"/clone", `{"new_id":"task-api-cloned"}`); code != http.StatusConflict {
			t.Errorf("duplicate clone code = %d, want 409", code)
		}
	})

	t.Run("UnknownSnapshotRollbackReturns404", func(t *testing.T) {
		if code := doReq(t, "/api/tasks/"+taskID+"/rollback", `{"snapshot_id":"snap-does-not-exist"}`); code != http.StatusNotFound {
			t.Errorf("unknown snapshot rollback code = %d, want 404", code)
		}
	})

	t.Run("CloneMissingNewIDReturns400", func(t *testing.T) {
		if code := doReq(t, "/api/tasks/"+taskID+"/clone", `{}`); code != http.StatusBadRequest {
			t.Errorf("clone without new_id code = %d, want 400", code)
		}
	})
}
