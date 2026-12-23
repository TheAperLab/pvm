package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"uml-container/internal/cgroup"
	"uml-container/internal/incident"
	"uml-container/internal/lifecycle"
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
	if err := registerDiskCluster(e.Group("/api"), nil, template.NewStore(t.TempDir()), true); err != nil {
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

func TestClusterWorkerRestartKeepsOriginalJobFenced(t *testing.T) {
	ds, err := openDiskCluster(filepath.Join(t.TempDir(), "cluster"))
	if err != nil {
		t.Fatal(err)
	}
	first, err := ds.registerWorkerInstance("pod-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.transaction(true, func(db *clusterState) error {
		node := db.Nodes[first]
		node.Fenced = true
		node.Seen = node.Seen.Add(-time.Hour)
		db.Nodes[first] = node
		db.Jobs["job"] = clusterJob{Node: first, Phase: "running"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	second, err := ds.registerWorkerInstance("pod-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.transaction(false, func(db *clusterState) error {
		old, current := db.Nodes[first], db.Nodes[second]
		if first == second || !old.Fenced || current.Fenced || current.Worker != "pod-a" || current.Seen.Sub(old.Seen) < time.Hour {
			t.Fatalf("restart registrations = %q %+v, %q %+v", first, old, second, current)
		}
		if db.Jobs["job"].Node != first {
			t.Fatal("restart moved the original job to the new worker")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBootSandboxDistinguishesUnlaunchedFromExisting(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	opts := &state.ContainerState{ID: "sbx-fixture"}
	missing := filepath.Join(state.Root(), "missing.img")
	_, err := bootE2BSandbox(context.Background(), nil, missing, opts, 0, true)
	if !errors.Is(err, errSandboxNotLaunched) {
		t.Fatalf("pre-launch failure = %v", err)
	}
	dir := filepath.Join(state.Root(), opts.ID)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("pre-launch failure left its reservation: %v", err)
	}
	_, err = bootE2BSandbox(context.Background(), nil, missing, opts, 0, true)
	if !errors.Is(err, os.ErrExist) || errors.Is(err, errSandboxNotLaunched) {
		t.Fatalf("existing directory failure = %v", err)
	}

	base := filepath.Join(state.Root(), "fixture.img")
	if err := os.WriteFile(base, []byte("disk fixture"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PVM_KERNEL", filepath.Join(state.Root(), "missing-kernel"))
	_, err = bootE2BSandbox(context.Background(), nil, base, &state.ContainerState{ID: "sbx-no-kernel"}, 0, true)
	if !errors.Is(err, errSandboxNotLaunched) {
		t.Fatalf("boot manager failure before guest launch = %v", err)
	}
}

func TestSnapshotTemplateAccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ref    string
		owner  string
		tenant string
		shared bool
		write  bool
		allow  bool
	}{
		{name: "owner manages private", ref: "snapshot:one", owner: "a", tenant: "a", write: true, allow: true},
		{name: "another tenant cannot read private", ref: "snapshot:one", owner: "a", tenant: "b"},
		{name: "another tenant can read shared", ref: "snapshot:one", owner: "a", tenant: "b", shared: true, allow: true},
		{name: "another tenant cannot manage shared", ref: "snapshot:one", owner: "a", tenant: "b", shared: true, write: true},
		{name: "legacy promotion is private", ref: "snapshot:one", tenant: "a"},
		{name: "operator can manage legacy", ref: "snapshot:one", write: true, allow: true},
		{name: "regular image remains accessible", ref: "ubuntu:latest", tenant: "b", allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &template.Record{ImageRef: tc.ref, Tenant: tc.owner, Shared: tc.shared}
			if allowed := canUseTemplate(rec, tc.tenant, tc.write); allowed != tc.allow {
				t.Fatalf("access = %t, want %t", allowed, tc.allow)
			}
		})
	}
}

func TestDeadlineRunsWhenHookSlotsAreBusy(t *testing.T) {
	for range cap(deadlineSlots) {
		deadlineSlots <- struct{}{}
	}
	t.Cleanup(func() {
		for range cap(deadlineSlots) {
			<-deadlineSlots
		}
	})
	busy := taskLock("busy-maintenance")
	defer busy()
	queueDeadlineWork("busy-maintenance", func(bool) { t.Error("deadline took a held task lock") })
	ran := false
	queueDeadlineWork("expired-unrelated", func(hook bool) {
		ran = true
		if hook {
			t.Error("deadline ran a guest hook while all hook slots were busy")
		}
	})
	if !ran {
		t.Fatal("unrelated task deadline was deferred")
	}
}

func TestFreezerWorkRetriesWhenSlotsAreBusy(t *testing.T) {
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	ran := make(chan struct{}, 1)
	work := func() { ran <- struct{}{} }
	queueTaskWork(slots, "slow-freezer", work)
	select {
	case <-ran:
		t.Fatal("freezer ran on the sweep while the worker pool was full")
	default:
	}
	<-slots
	queueTaskWork(slots, "slow-freezer", work)
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("retry did not run after a worker slot became available")
	}
}

func TestFreezerSweepReservesFirstTaskBlockedByCapacity(t *testing.T) {
	slots := make(chan struct{}, 1)
	slots <- struct{}{}
	sweep := freezerSweep{slots: slots}
	ran := make(chan string, 2)
	sweep.queue(4, "waiting-freezer", func() { ran <- "waiting" })
	<-slots // another worker completes before the end of the sweep
	sweep.queue(0, "later-freezer", func() { ran <- "later" })
	if len(slots) != 0 || sweep.next != 4 {
		t.Fatalf("sweep lost the first waiting task: next = %d, slots used = %d", sweep.next, len(slots))
	}
	sweep = freezerSweep{slots: slots, next: sweep.next}
	sweep.queue(sweep.next, "waiting-freezer", func() { ran <- "waiting" })
	select {
	case who := <-ran:
		if who != "waiting" {
			t.Fatalf("resumed sweep ran %s first", who)
		}
	case <-time.After(time.Second):
		t.Fatal("next sweep did not start the waiting task")
	}
}

func TestIncidentFreezeRequestSurvivesLockTimeout(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	st := &state.ContainerState{ID: "incident-busy", Status: state.StatusRunning}
	state.StampPID(st, os.Getpid())
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	unlock, err := state.LockLifecycle(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := requestIncidentFreeze(ctx, st.ID); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("contended incident freeze returned %v", err)
	}
	if pending, err := state.IncidentFreezePending(st); err != nil || !pending {
		t.Fatalf("timed-out freeze did not leave a retry request: %v", err)
	}
	// A replacement runtime does not inherit the pending containment action.
	st.PID++
	if pending, err := state.IncidentFreezePending(st); err != nil || pending {
		t.Fatalf("replacement runtime inherited incident freeze: %v", err)
	}
	st.PID--
	st.Status = state.StatusDestroy
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	unlock()
	release := taskLock(st.ID)
	defer release()
	sweep := freezerSweep{slots: make(chan struct{}, 1)}
	queueFreezeRecovery(&sweep, 0, st)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if pending, err := state.IncidentFreezePending(st); err == nil && !pending {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("HTTP task lock blocked the incident freezer worker")
}

func TestExpiredAutoPauseStillRetriesIncidentFreeze(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	t.Setenv("PVM_CGROUP_ROOT", t.TempDir())
	st := &state.ContainerState{
		ID: "expired-incident", Status: state.StatusRunning,
		Deadline: time.Now().Add(-time.Minute), E2BAutoPause: true,
	}
	state.StampPID(st, os.Getpid())
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := requestIncidentFreeze(ctx, st.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("queue incident freeze: %v", err)
	}
	// The missing cgroup makes the retry observable without a native freezer.
	if err := reconcileTaskFreezes(st.ID); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incident retry after auto-pause expiry returned %v", err)
	}
	if pending, err := state.IncidentFreezePending(st); err != nil || !pending {
		t.Fatalf("failed retry lost the incident request: %v", err)
	}
}

func TestExpiredSandboxIsEnforcedDespiteUnrecoverableSnapshotIntent(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	st := &state.ContainerState{ID: "deadline-with-freeze", Status: state.StatusRunning, Deadline: time.Now().Add(-time.Minute)}
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	dir, err := state.ContainerDir(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".snapshot-freeze.json"), []byte("invalid JSON"), 0o600); err != nil {
		t.Fatal(err)
	}
	sweepDeadlines(lifecycle.New(nil))
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if current, err := state.LoadState(st.ID); err == nil && current.Status == state.StatusDestroy {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("unrecoverable snapshot intent blocked the expired task")
}

func TestReconcileOnlineCheckpointFreeze(t *testing.T) {
	for _, tt := range []struct {
		name       string
		expired    bool
		stale      bool
		wantFreeze string
		wantStatus state.Status
		wantErr    bool
	}{
		{name: "resume original runtime", wantFreeze: "0", wantStatus: state.StatusRunning},
		{name: "reject expired runtime fake freezer", expired: true, wantFreeze: "1", wantStatus: state.StatusRunning, wantErr: true},
		{name: "ignore replaced runtime", stale: true, wantFreeze: "1", wantStatus: state.StatusRunning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			oldRoot := state.Root()
			state.SetRoot(t.TempDir())
			t.Cleanup(func() { state.SetRoot(oldRoot) })
			root := t.TempDir()
			t.Setenv("PVM_CGROUP_ROOT", root)
			st := &state.ContainerState{ID: "checkpoint-src", Status: state.StatusRunning, StartedAt: time.Now().UTC(), E2BAutoPause: true}
			state.StampPID(st, os.Getpid())
			if tt.expired {
				st.Deadline = time.Now().Add(-time.Minute)
			}
			if err := state.SaveState(st.ID, st); err != nil {
				t.Fatal(err)
			}
			cgDir := filepath.Join(root, st.ID)
			if err := os.Mkdir(cgDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for name, value := range map[string]string{"cgroup.freeze": "1", "cgroup.procs": strconv.Itoa(st.PID)} {
				if err := os.WriteFile(filepath.Join(cgDir, name), []byte(value), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			stamp := stampTaskProcess(st)
			if tt.stale {
				stamp.StartedAt = stamp.StartedAt.Add(-time.Minute)
			}
			data, err := json.Marshal(stamp)
			if err != nil {
				t.Fatal(err)
			}
			intent := filepath.Join(state.Root(), st.ID, clusterFreezeIntent)
			if err := os.WriteFile(intent, data, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := finishClusterFreeze(lifecycle.New(cgroup.NewManager()), st.ID, intent); (err != nil) != tt.wantErr {
				t.Fatalf("reconcile error = %v, want error %v", err, tt.wantErr)
			}
			frozen, err := os.ReadFile(filepath.Join(cgDir, "cgroup.freeze"))
			if err != nil || string(frozen) != tt.wantFreeze {
				t.Fatalf("cgroup.freeze = %q, %v", frozen, err)
			}
			current, err := state.LoadState(st.ID)
			if err != nil || current.Status != tt.wantStatus || clusterFreezePending(st.ID) != tt.wantErr {
				t.Fatalf("state after checkpoint reconciliation = %+v, %v", current, err)
			}
		})
	}
}

func TestBudgetIncidentRetriesForStoppedOriginalRuntime(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	st := &state.ContainerState{ID: "budget-stopped", Status: state.StatusStopped, StartedAt: time.Now().UTC()}
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	stamp := stampTaskProcess(st)
	file := budgetIncidentPath(filepath.Join(state.Root(), st.ID), stamp)
	pending := budgetIncident{Runtime: stamp, Used: 2 << 20, Limit: 1 << 20}
	data, err := json.Marshal(pending)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	called := make(chan string, 1)
	RegisterIncidentController(incident.NewController(nil, nil, incident.Hooks{
		Preserve: func(id string) error { called <- id; return nil },
	}))
	t.Cleanup(func() { RegisterIncidentController(nil) })
	for range cap(budgetIncidentSlots) {
		budgetIncidentSlots <- struct{}{}
	}
	checkNetworkBudget(st, 1)
	for range cap(budgetIncidentSlots) {
		<-budgetIncidentSlots
	}
	checkNetworkBudget(st, 1)
	select {
	case id := <-called:
		if id != st.ID {
			t.Fatalf("incident reported for %q", id)
		}
	case <-time.After(time.Second):
		t.Fatal("pending incident was not delivered after capacity returned")
	}
	lock := taskLock(st.ID)
	defer lock()
	data, err = os.ReadFile(file)
	if err != nil || json.Unmarshal(data, &pending) != nil || !pending.Delivered {
		t.Fatalf("budget incident acknowledgement = %s, %v", data, err)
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

func TestWatchdogRestartSkipsOwnedRestart(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	st := &state.ContainerState{
		ID: "restart-task", Status: state.StatusExited, E2BSandbox: true,
		RestartPolicy: "on-failure", RestartLimit: 2,
	}
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(filepath.Join(state.Root(), st.ID, ".restart.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err := restartSandbox(nil, st.ID); err != nil {
		t.Fatal(err)
	}
	current, err := state.LoadState(st.ID)
	if err != nil || current.RestartAttempts != 0 || !current.RestartAt.IsZero() {
		t.Fatalf("competing watchdog altered restart state: %+v, %v", current, err)
	}
}

func TestClusterBackupRequiresHostConfirmation(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	st := &state.ContainerState{ID: "running-task", Status: state.StatusRunning, E2BSandbox: true}
	state.StampPID(st, os.Getpid())
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state.Root(), st.ID, "live-volumes.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := diskCluster{}
	if _, err := d.capture(context.Background(), clusterJob{Action: "backup", Sandbox: st.ID}); err == nil ||
		!strings.Contains(err.Error(), "cannot be independently verified") {
		t.Fatalf("online backup with empty guest-attested journal: %v", err)
	}
}

func TestWebUIRegistersClusterRoutesWithoutAWorker(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cluster")
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PVM_CLUSTER_ROOT", root)
	t.Setenv("PVM_CLUSTER_WORKER_ID", "worker-shared-by-services")
	t.Setenv("PVM_CLUSTER_SLOTS", "1")
	lock, err := os.OpenFile(filepath.Join(root, "worker-worker-shared-by-services.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	e := echo.New()
	if err := registerDiskCluster(e.Group("/api"), nil, template.NewStore(t.TempDir()), false); err != nil {
		t.Fatalf("WebUI with API-owned worker: %v", err)
	}
	for _, route := range e.Routes() {
		if route.Method == http.MethodGet && route.Path == "/api/cluster" {
			return
		}
	}
	t.Fatal("WebUI lost the HTTP route for cluster state")
}
