package container

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"uml-container/internal/audit"
	"uml-container/internal/cow"
	"uml-container/internal/jail"
	"uml-container/internal/snapshot"
	"uml-container/internal/spec"
	"uml-container/internal/state"
	"uml-container/internal/uml"
)

func TestConsumeRestoredOverlayWaitsForLifecycle(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	launched := &state.ContainerState{ID: "restored", PID: os.Getpid(), Status: state.StatusRunning, ReuseOverlay: true}
	if err := state.SaveState(launched.ID, launched); err != nil {
		t.Fatal(err)
	}
	unlock, err := state.LockLifecycle(launched.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := consumeRestoredOverlay(ctx, launched)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("handoff stopped while a snapshot still held the lifecycle lock: %v", err)
	case <-time.After(5200 * time.Millisecond):
	}
	paused := *launched
	paused.Status = state.StatusSuspended
	if err := state.SaveState(paused.ID, &paused); err != nil {
		t.Fatal(err)
	}
	unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	current, err := state.LoadState(launched.ID)
	if err != nil || current.Status != state.StatusSuspended || current.ReuseOverlay {
		t.Fatalf("handoff failed to preserve the current lifecycle state: %+v, %v", current, err)
	}
}

func TestStartTaskUsesAndCompactsAuthorizedRestoredOverlay(t *testing.T) {
	ctx := context.Background()
	oldRoot := state.Root()
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	mgr, launcher := newTestManager(t)
	launcher.pid = 1 << 30
	t.Setenv("PVM_VHOST_BACKEND", "")
	base := testBaseImage(t)
	s := minimalSpec(base)
	s.Kernel.UseVhostBlk = true
	s.Workspace.CompactOnExit = true
	s.Lifecycle.PostStart = "true"
	launcher.postStart = &postStartConsole{}
	id := s.Runtime.Name
	if err := mgr.StartTask(ctx, id, s); err != nil {
		t.Fatal(err)
	}
	overlay := filepath.Join(state.Root(), id, "rootfs.qcow2")
	disk, err := cow.OpenWritable(overlay)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("restored guest data")
	_, err = disk.WriteAt(payload, 0)
	if err := errors.Join(err, disk.Close()); err != nil {
		t.Fatal(err)
	}
	snap, err := snapshot.CreateEventSnapshotWithOptions(id, "disk", "", nil, snapshot.SnapshotOptions{FilesystemOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Rollback(id, snap.ID); err != nil {
		t.Fatal(err)
	}
	different := *s
	different.Workspace.BaseImage = filepath.Join(filepath.Dir(base), "different.img")
	if err := os.WriteFile(different.Workspace.BaseImage, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	launcher.kernel = ""
	if err := mgr.StartTask(ctx, id, &different); !errors.Is(err, snapshot.ErrSpecMismatch) || launcher.kernel != "" {
		t.Fatalf("launch with changed base reached %q, error %v", launcher.kernel, err)
	}
	launcher.postStart.observe = func() {
		current, err := state.LoadState(id)
		if err != nil || current.Status != state.StatusRunning || !current.ReuseOverlay {
			t.Fatalf("during post_start the restored runtime was not published with its handoff: %+v, %v", current, err)
		}
	}
	launcher.postStart.fail = true
	if err := mgr.StartTask(ctx, id, s); err == nil || !strings.Contains(err.Error(), "post_start hook failed") {
		t.Fatalf("launch with failing post-start hook returned %v", err)
	}
	st, err := state.LoadState(id)
	if err != nil || st.Status != state.StatusFailed || !st.ReuseOverlay || st.OverlayRestore == nil {
		t.Fatalf("failed launch lost the restored-disk handoff: %+v, %v", st, err)
	}
	launcher.postStart.fail = false
	if err := mgr.StartTask(ctx, id, s); err != nil {
		t.Fatal(err)
	}
	st, err = state.LoadState(id)
	if err != nil || st.ReuseOverlay || st.OverlayRestore != nil {
		t.Fatalf("successful launch did not consume the restored-disk handoff: %+v, %v", st, err)
	}
	restored, err := cow.OpenReadOnly(overlay)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	got := make([]byte, len(payload))
	if _, err := restored.ReadAt(got, 0); err != nil || string(got) != string(payload) {
		t.Fatalf("rebooted overlay contains %q, error %v", got, err)
	}
	l, err := audit.Open(id)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	records, err := l.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	compactions := 0
	for _, record := range records {
		if record.Action == "overlay_compact" && record.Decision == audit.DecisionAllow {
			compactions++
		}
	}
	if compactions != 2 {
		t.Fatalf("successful overlay compactions = %d, want 2", compactions)
	}
}

// trackingLauncher records the kernel/args it was started with and never blocks.
type trackingLauncher struct {
	kernel    string
	args      []string
	pid       int
	postStart *postStartConsole
}

func (t *trackingLauncher) Start(ctx context.Context, kernel string, args []string, logFile io.Writer) (int, *uml.Process, error) {
	t.kernel = kernel
	t.args = args
	p := &uml.Process{}
	if t.postStart != nil {
		t.postStart.out, _ = ctx.Value(uml.KeyConsoleTee).(io.Writer)
		p.Stdin = t.postStart
	}
	return t.pid, p, nil
}
func (t *trackingLauncher) Wait(*uml.Process) error { return nil }

type postStartConsole struct {
	out     io.Writer
	fail    bool
	observe func()
}

func (c *postStartConsole) Write(p []byte) (int, error) {
	if c.out == nil {
		return 0, io.ErrClosedPipe
	}
	lines := strings.Split(string(p), "\n")
	if len(lines) != 5 {
		return 0, io.ErrUnexpectedEOF
	}
	status := "0"
	if lines[2] == "true" {
		if c.observe != nil {
			c.observe()
		}
		if c.fail {
			status = "1"
		}
	}
	marker := func(line string) string { return strings.Trim(strings.TrimPrefix(line, "echo "), `"`) }
	output := marker(lines[1]) + "\n" + strings.Replace(marker(lines[3]), "$?", status, 1) + "\n"
	_, err := io.WriteString(c.out, output)
	return len(p), err
}

func (c *postStartConsole) Close() error { return nil }

func newTestManager(t *testing.T) (*Manager, *trackingLauncher) {
	t.Helper()
	state.SetRoot(t.TempDir())
	audit.LedgerRoot = t.TempDir()
	os.Setenv("PVM_CGROUP_ROOT", t.TempDir()) // throwaway, no real cgroup writes
	jail.ResetHostCapabilitiesForTest(&jail.HostCapabilities{
		HasLandlock: true,
		HasUserNS:   true,
		HasMountNS:  true,
		HasSeccomp:  true,
		Details:     "test-simulated-full",
	})
	tl := &trackingLauncher{pid: 999}
	return &Manager{Launcher: tl}, tl
}

func minimalSpec(baseImage string) *spec.TaskSpec {
	return &spec.TaskSpec{
		Version:   1,
		Caller:    "alice",
		Tenant:    "eng",
		Runtime:   spec.RuntimeSpec{Name: "task-x", CPU: 1, Memory: "256M"},
		Workspace: spec.WorkspaceSpec{BaseImage: baseImage, Init: "/sbin/init"}, // ubd path mounts this verbatim
		Kernel:    spec.KernelSpec{Path: "/usr/lib/uml/linux"},
		Network:   spec.NetworkSpec{Enabled: false},
		Lifecycle: spec.LifecycleSpec{OnAnomaly: "pause"},
	}
}

// testBaseImage materializes a real raw image inside a directory registered
// as the test's trusted image root (PVM_IMAGE_ROOT). validateRootfs/
// validateRootfsContained reject nonexistent or out-of-root images, so every
// StartTask test must mount an actual file — not a hardcoded /tmp path that
// may or may not exist on the host.
func testBaseImage(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("PVM_IMAGE_ROOT", dir)
	p := filepath.Join(dir, "base.img")
	if err := os.WriteFile(p, make([]byte, 4096), 0o600); err != nil {
		t.Fatalf("write base image: %v", err)
	}
	return p
}

// wantSequence mirrors the expected FSM path for a clean StartTask run.
var wantSequence = []state.Status{
	state.StatusProvisioning,
	state.StatusReady,
	state.StatusRunning,
	state.StatusReview,
}

// TestStartTask is the table-driven form of the StartTask flow tests: the
// clean success run (FSM transitions + kernel args), the ubd raw-base direct
// mount, and the overlay failure / vhost backing-image validation paths.
// Each case reuses the same newTestManager → minimalSpec → StartTask
// pipeline; case-specific setup and assertions live in the table's
// setup/assert closures.
func TestStartTask(t *testing.T) {
	tests := []struct {
		name    string
		taskID  string
		wantErr bool
		// setup builds the spec for the case (and any case-specific
		// fixtures, e.g. a trusted image root via t.Setenv).
		setup func(t *testing.T) *spec.TaskSpec
		// assert verifies the outcome; it runs only after the wantErr
		// expectation itself was checked by the driver below. err is the
		// StartTask error (nil unless wantErr).
		assert func(t *testing.T, tl *trackingLauncher, s *spec.TaskSpec, taskID string, err error)
	}{
		{
			name:   "success drives FSM to review",
			taskID: "task-x",
			setup: func(t *testing.T) *spec.TaskSpec {
				return minimalSpec(testBaseImage(t))
			},
			assert: func(t *testing.T, tl *trackingLauncher, _ *spec.TaskSpec, taskID string, _ error) {
				if tl.kernel != "/usr/lib/uml/linux" {
					t.Errorf("kernel = %s", tl.kernel)
				}
				st, err := state.LoadState(taskID)
				if err != nil {
					t.Fatalf("load state: %v", err)
				}
				// Should have landed in Review (clean exit, awaiting artifact gate).
				if st.Status != state.StatusReview {
					t.Errorf("status = %s, want review", st.Status)
				}
				// FSM must have recorded the full path Pending->Provisioning->Ready->Running->Review
				if len(st.Transitions) < len(wantSequence) {
					t.Fatalf("only %d transitions recorded: %+v", len(st.Transitions), st.Transitions)
				}
				for i, want := range wantSequence {
					if st.Transitions[i].To != want {
						t.Errorf("transition[%d].To = %s, want %s", i, st.Transitions[i].To, want)
					}
				}
				if st.SpecFP == "" {
					t.Error("spec fingerprint not recorded on state")
				}
			},
		},
		{
			// ubd path (UseVhostBlk=false): the raw BaseImage is mounted
			// directly as ubd0=<base> with no qcow2 CoW layer. This is the
			// verified-working configuration for networking — vec0 (the
			// coexists with ubd0 but not with virtio_uml block (see the TODO
			// in buildTaskArgs). The kernel cmdline must reference the base
			// file verbatim.
			name:   "raw base ubd direct mount",
			taskID: "task-ubd",
			setup: func(t *testing.T) *spec.TaskSpec {
				dir := t.TempDir()
				base := filepath.Join(dir, "rootfs.img")
				if err := os.WriteFile(base, make([]byte, 1<<20), 0644); err != nil {
					t.Fatalf("write base: %v", err)
				}
				// The temp dir must be a trusted image root; the assertion
				// below resolves the symlink-free path itself:
				// validateRootfsContained boots the resolved file, which can
				// differ from the lexical temp path.
				t.Setenv("PVM_IMAGE_ROOT", dir)
				return minimalSpec(base)
			},
			assert: func(t *testing.T, tl *trackingLauncher, s *spec.TaskSpec, _ string, _ error) {
				if _, rerr := filepath.EvalSymlinks(s.Workspace.BaseImage); rerr != nil {
					t.Fatalf("resolve base: %v", rerr)
				}
				// The jail is active in tests (TestMain pins capabilities), so
				// the kernel cmdline carries the IN-JAIL bind-mount path; the
				// resolved base path moves into the jail volume mapping. The
				// point of this case — no overlay, base mounted directly via
				// ubd0 — is preserved: ubd0= (not ubd0r=) is present.
				found := false
				for _, a := range tl.args {
					if a == "ubd0="+jailGuestRootfs {
						found = true
						break
					}
				}
				if !found {
					t.Errorf("raw base not mounted directly via ubd0; kernel args = %v", tl.args)
				}
			},
		},
		{
			// Optional fields (review fix): Runtime.Memory and BaseImage are
			// optional — a spec that leaves both unset must pass the hoisted
			// validation in StartTask and boot init-only, emitting NO mem=/
			// ubd0=/root= kernel args (empty mem= or ubd0= would be a broken
			// kernel parameter).
			name:   "optional memory and rootfs omitted",
			taskID: "task-opt",
			setup: func(t *testing.T) *spec.TaskSpec {
				s := minimalSpec("")
				s.Runtime.Memory = ""
				return s
			},
			assert: func(t *testing.T, tl *trackingLauncher, _ *spec.TaskSpec, taskID string, _ error) {
				for _, a := range tl.args {
					if strings.HasPrefix(a, "mem=") || strings.HasPrefix(a, "ubd0=") || strings.HasPrefix(a, "root=") {
						t.Errorf("unset optional field emitted kernel arg %q: %v", a, tl.args)
					}
				}
				joined := strings.Join(tl.args, "\n")
				if !strings.Contains(joined, "init=/sbin/init") || !strings.Contains(joined, "rw") {
					t.Errorf("base args missing: %v", tl.args)
				}
				st, ferr := state.LoadState(taskID)
				if ferr != nil {
					t.Fatalf("load state: %v", ferr)
				}
				if st.Status != state.StatusReview {
					t.Errorf("status = %s, want review", st.Status)
				}
			},
		},
		{
			// Overlay failure fails closed: when vhost IS enabled, a backing
			// path that cannot be used (here: absent and outside the trusted
			// roots, so it fails validation before CreateOverlay even runs)
			// must fail the task rather than degrade to a writable mount of
			// the shared base. No qemu-img / qemu-storage-daemon needed.
			name:    "overlay failure fails closed",
			taskID:  "task-z",
			wantErr: true,
			setup: func(t *testing.T) *spec.TaskSpec {
				dir := t.TempDir()
				base := filepath.Join(dir, "does-not-exist.qcow2") // absent: fails closed
				s := minimalSpec(base)
				s.Workspace.Overlay = filepath.Join(dir, "ov.qcow2")
				s.Kernel.UseVhostBlk = true // correct config; only the backing file is missing
				return s
			},
			assert: func(t *testing.T, _ *trackingLauncher, _ *spec.TaskSpec, taskID string, _ error) {
				st, ferr := state.LoadState(taskID)
				if ferr != nil {
					t.Fatalf("load state: %v", ferr)
				}
				if st.Status != state.StatusFailed {
					t.Errorf("status = %s, want failed (unsafe fallback would leave it running)", st.Status)
				}
			},
		},
		{
			// vhost backing-image symlink escape: a symlink inside a trusted
			// image root that resolves OUTSIDE the roots must be rejected
			// BEFORE cow.CreateOverlay runs — the overlay file (defaulted
			// under the task's container dir) must never be created and the
			// task must land in Failed.
			name:    "vhost base image symlink escape rejected",
			taskID:  "task-esc",
			wantErr: true,
			setup: func(t *testing.T) *spec.TaskSpec {
				outside := t.TempDir()
				real := filepath.Join(outside, "real.img")
				if err := os.WriteFile(real, make([]byte, 4096), 0o600); err != nil {
					t.Fatalf("write outside base: %v", err)
				}
				root := t.TempDir()
				t.Setenv("PVM_IMAGE_ROOT", root)
				link := filepath.Join(root, "escape.img")
				if err := os.Symlink(real, link); err != nil {
					t.Fatalf("symlink: %v", err)
				}
				s := minimalSpec(link)
				s.Kernel.UseVhostBlk = true
				return s // Workspace.Overlay empty → default <containerDir>/rootfs.qcow2
			},
			assert: func(t *testing.T, _ *trackingLauncher, _ *spec.TaskSpec, taskID string, err error) {
				// The rejection must come from the trusted-root gate BEFORE
				// CreateOverlay — not from a later overlay/daemon failure whose
				// deferred cleanup would remove the evidence anyway.
				if err == nil || !strings.Contains(err.Error(), "failed trusted-root validation") {
					t.Errorf("want a trusted-root validation error, got: %v", err)
				}
				dir, derr := state.ContainerDir(taskID)
				if derr != nil {
					t.Fatalf("container dir: %v", derr)
				}
				overlay := filepath.Join(dir, "rootfs.qcow2")
				if _, serr := os.Stat(overlay); !os.IsNotExist(serr) {
					t.Errorf("overlay %s created despite validation failure (CreateOverlay must not run)", overlay)
				}
				st, ferr := state.LoadState(taskID)
				if ferr != nil {
					t.Fatalf("load state: %v", ferr)
				}
				if st.Status != state.StatusFailed {
					t.Errorf("status = %s, want failed", st.Status)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, tl := newTestManager(t)
			s := tt.setup(t)
			err := m.StartTask(context.Background(), tt.taskID, s)
			if tt.wantErr != (err != nil) {
				t.Fatalf("starttask error = %v, wantErr = %v", err, tt.wantErr)
			}
			if tt.wantErr {
				// The error must name the offending base image and/or task so
				// an operator can see WHICH path was rejected and why.
				if !strings.Contains(err.Error(), s.Workspace.BaseImage) && !strings.Contains(err.Error(), tt.taskID) {
					t.Errorf("error should name the offending path or task: %v", err)
				}
			}
			tt.assert(t, tl, s, tt.taskID, err)
		})
	}
}

func TestStartTask_InvalidSpecRejectedBeforePersist(t *testing.T) {
	m, _ := newTestManager(t)

	// Happy-path control: a VALID spec must still persist spec.json (the
	// validation/persistence reorder must not drop persistence).
	if err := m.StartTask(context.Background(), "task-ok", minimalSpec(testBaseImage(t))); err != nil {
		t.Fatalf("valid spec: %v", err)
	}
	okDir, err := state.ContainerDir("task-ok")
	if err != nil {
		t.Fatalf("container dir: %v", err)
	}
	if _, serr := os.Stat(filepath.Join(okDir, "spec.json")); serr != nil {
		t.Fatalf("valid spec must persist spec.json: %v", serr)
	}

	// Regression (validation was AFTER persistence): a spec that Validate
	// rejects (here: negative runtime.memory, a pure spec-layer check that
	// needs no kernel) must fail StartTask BEFORE anything touches the disk
	// — no task dir, hence no spec.json either.
	bad := minimalSpec("")
	bad.Runtime.Memory = "-512M" // parseMem parses it to -512; Validate rejects
	err = m.StartTask(context.Background(), "task-bad", bad)
	if err == nil || !strings.Contains(err.Error(), "invalid task spec") {
		t.Fatalf("want invalid-task-spec error, got: %v", err)
	}
	badDir, derr := state.ContainerDir("task-bad")
	if derr != nil {
		t.Fatalf("container dir: %v", derr)
	}
	if _, serr := os.Stat(badDir); !os.IsNotExist(serr) {
		t.Errorf("task dir %s created despite invalid spec (stat err = %v); validation must precede MkdirAll", badDir, serr)
	}
	if _, serr := os.Stat(filepath.Join(badDir, "spec.json")); !os.IsNotExist(serr) {
		t.Errorf("spec.json written despite invalid spec (stat err = %v)", serr)
	}
	// The rejected task must leave no state file behind either.
	if st, lerr := state.LoadState("task-bad"); lerr == nil && st != nil {
		t.Errorf("state recorded for rejected spec: %+v", st)
	}
}

func TestStartTask_RecordsAuditAndFingerprint(t *testing.T) {
	m, _ := newTestManager(t)
	s := minimalSpec(testBaseImage(t))

	_ = m.StartTask(context.Background(), "task-y", s)

	l, err := audit.Open("task-y")
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	records, err := l.ReadAll()
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("audit ledger is empty after StartTask")
	}
	// phase 02 (SPEC+VERSION) must be recorded.
	var sawSpec bool
	for _, r := range records {
		if r.Phase == audit.PhaseSpec {
			sawSpec = true
		}
	}
	if !sawSpec {
		t.Error("expected a PhaseSpec audit record (SPEC+VERSION evidence)")
	}
}
