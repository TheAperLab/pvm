package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"uml-container/internal/state"
	"uml-container/internal/template"

	"github.com/labstack/echo/v4"
)

func TestClusterDiskAndLostWorkerRecovery(t *testing.T) {
	t.Setenv("API_SECRET", "cluster-admin")
	root := filepath.Join(t.TempDir(), "cluster")
	t.Setenv("PVM_CLUSTER_ROOT", root)
	t.Setenv("PVM_CLUSTER_WORKER_ID", "")
	ds, err := openDiskCluster(root)
	if err != nil {
		t.Fatal(err)
	}
	disk := filepath.Join(t.TempDir(), "rootfs.img")
	if err := os.WriteFile(disk, []byte("rootfs fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	digest, err := ds.publish(context.Background(), disk)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(ds.blob(digest))
	if err != nil || string(raw) != "rootfs fixture" {
		t.Fatalf("shared disk %q: %v", raw, err)
	}
	if again, err := ds.publish(context.Background(), disk); err != nil || again != digest {
		t.Fatalf("publishing unchanged disk gave %q, %v", again, err)
	}
	now := time.Now()
	if err := ds.transaction(true, func(db *clusterState) error {
		db.Nodes["lost"] = clusterNode{Arch: "arm64", Slots: 1, Seen: now.Add(-time.Minute)}
		db.Nodes["draining"] = clusterNode{Arch: "arm64", Slots: 1, Seen: now, Drain: true}
		db.Nodes["ready"] = clusterNode{Arch: "arm64", Slots: 1, Seen: now}
		j := clusterJob{ID: "job", Arch: "arm64", Artifact: digest, Checkpoint: digest, Phase: "running", Node: "lost", Sandbox: "sbxold"}
		db.Jobs[j.ID] = j
		if target := chooseClusterNode(db, j, now); target != "ready" {
			t.Fatalf("selected %q", target)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	e := echo.New()
	if err := registerDiskCluster(e.Group("/api"), nil, template.NewStore(t.TempDir())); err != nil {
		t.Fatal(err)
	}
	request := func(method, route, body, key string) int {
		r := httptest.NewRequest(method, "/api/cluster"+route, strings.NewReader(body))
		r.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		r.Header.Set(echo.HeaderAuthorization, "Bearer "+key)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, r)
		return rec.Code
	}
	if got := request(http.MethodPost, "/jobs/job/recover", "", "cluster-admin"); got != http.StatusConflict {
		t.Fatalf("stale heartbeat permitted recovery: %d", got)
	}
	if got := request(http.MethodPut, "/nodes/lost", `{"fenced":true}`, "named-user"); got != http.StatusForbidden {
		t.Fatalf("non-master could fence: %d", got)
	}
	if got := request(http.MethodPut, "/nodes/lost", `{"fenced":true}`, "cluster-admin"); got != http.StatusAccepted {
		t.Fatalf("fence: %d", got)
	}
	if got := request(http.MethodPost, "/jobs/job/recover", "", "cluster-admin"); got != http.StatusAccepted {
		t.Fatalf("recover: %d", got)
	}
	if err := ds.transaction(false, func(db *clusterState) error {
		j := db.Jobs["job"]
		if j.Phase != "queued" || j.Node != "" || j.Sandbox != "" || j.Avoid != "lost" || j.Checkpoint != digest {
			t.Fatalf("recover left job %+v", j)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("recover a park whose job writeback was interrupted", func(t *testing.T) {
		receipt := ds.parkReceipt("park-operation")
		if err := os.WriteFile(receipt, []byte("new stopped disk"), 0o400); err != nil {
			t.Fatal(err)
		}
		newDigest, err := diskDigest(context.Background(), receipt)
		if err != nil {
			t.Fatal(err)
		}
		if err := ds.transaction(true, func(db *clusterState) error {
			db.Jobs["park-job"] = clusterJob{ID: "park-job", Phase: "running", Node: "lost",
				Sandbox: "old", Action: "park", ActionID: "park-operation", Checkpoint: digest}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if got := request(http.MethodPost, "/jobs/park-job/recover", "", "cluster-admin"); got != http.StatusAccepted {
			t.Fatalf("recover returned %d", got)
		}
		if err := ds.transaction(false, func(db *clusterState) error {
			job := db.Jobs["park-job"]
			if job.Phase != "queued" || job.Checkpoint != newDigest {
				t.Fatalf("recovery chose the wrong checkpoint: %+v", job)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestClusterTransactionWaitsForConcurrentWriter(t *testing.T) {
	cluster, err := openDiskCluster(filepath.Join(t.TempDir(), "cluster"))
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(filepath.Join(cluster.root, "cluster.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cluster.transaction(true, func(db *clusterState) error {
			db.Nodes["second"] = clusterNode{Slots: 2}
			return nil
		})
	}()
	select {
	case err := <-done:
		t.Fatalf("second writer returned before the first released its lock: %v", err)
	case <-time.After(35 * time.Millisecond):
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("second writer did not retry: %v", err)
	}
}

func TestTaskMCPAndPersistentLifecycleDelivery(t *testing.T) {
	t.Setenv("PVM_MCP_ENABLED", "1")
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	st := &state.ContainerState{ID: "mcp-test", Tenant: "first", Status: state.StatusRunning, StartedAt: time.Now()}
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}

	e := echo.New()
	group := e.Group("/api", func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Set("tenant", c.Request().Header.Get("X-Test-Tenant"))
			return next(c)
		}
	})
	registerMCP(group)
	call := func(tenant, origin string) *httptest.ResponseRecorder {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"task_status"}}`
		req := httptest.NewRequest(http.MethodPost, "/api/tasks/"+st.ID+"/mcp", strings.NewReader(body))
		req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
		req.Header.Set("X-Test-Tenant", tenant)
		req.Header.Set("Origin", origin)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		return rec
	}
	if rec := call("first", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), st.ID) {
		t.Fatalf("MCP status: %d %s", rec.Code, rec.Body)
	}
	if rec := call("other", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("MCP tenant mismatch: %d", rec.Code)
	}
	if rec := call("first", "https://different.example"); rec.Code != http.StatusForbidden {
		t.Fatalf("MCP origin mismatch: %d", rec.Code)
	}

	received := make(chan lifecycleDelivery, 4)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event lifecycleDelivery
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil || r.Header.Get("Idempotency-Key") != event.ID {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- event
		w.WriteHeader(http.StatusNoContent)
	}))
	defer s.Close()
	t.Setenv("PVM_LIFECYCLE_WEBHOOK_URL", s.URL)
	dir, _ := state.ContainerDir(st.ID)
	at := time.Now().Add(-time.Minute).UTC()
	st.Transitions = []state.Transition{{From: state.StatusReady, To: state.StatusRunning, At: at}}
	if err := preserveLifecycleTransitions(st, dir); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	queueLifecycleDeletion(st.ID, st)
	deliverLifecycleEvents()
	deliverLifecycleEvents()
	if len(received) != 2 {
		t.Fatalf("got %d webhook deliveries", len(received))
	}
	if event := <-received; event.Sandbox != st.ID || event.Phase != state.StatusRunning || !event.Time.Equal(at) {
		t.Fatalf("outstanding lifecycle event changed: %+v", event)
	}
	if event := <-received; event.Sandbox != st.ID || event.Phase != state.StatusDestroy {
		t.Fatalf("unexpected event %+v", event)
	}
}

func TestVolumeFingerprintAndTemplatePage(t *testing.T) {
	parent := t.TempDir()
	host := filepath.Join(parent, "export")
	if err := os.Mkdir(host, 0o700); err != nil {
		t.Fatal(err)
	}
	binding, err := state.InspectVolume("test", "nfs", host, "/mnt/export", true)
	if err != nil {
		t.Fatal(err)
	}
	volumes := []state.VolumeBinding{binding}
	if err := state.VerifyVolumeBindings(volumes); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(host, host+"-old"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(host, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := state.VerifyVolumeBindings(volumes); err == nil {
		t.Fatal("replacement directory was accepted")
	}
	limit, offset, err := templatePage("3", "2")
	if err != nil || limit != 3 || offset != 2 {
		t.Fatalf("page %d %d: %v", limit, offset, err)
	}
	if _, _, err := templatePage("1001", "-1"); err == nil {
		t.Fatal("invalid pagination was accepted")
	}
}

func TestNFSExportValidation(t *testing.T) {
	for _, source := range []string{"192.0.2.40:/pvm/cache", "[2001:db8::20]:/pvm/cache"} {
		if !nfsSource(source) {
			t.Fatalf("rejected configured export %q", source)
		}
	}
	for _, source := range []string{"server:/export", "192.0.2.40:/pvm/../tmp", "192.0.2.40:/two words", "[192.0.2.40:/export"} {
		if nfsSource(source) {
			t.Fatalf("accepted malformed export %q", source)
		}
	}
}
