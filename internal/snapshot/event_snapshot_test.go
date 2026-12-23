package snapshot

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"uml-container/internal/cow"
	"uml-container/internal/fsjson"
	"uml-container/internal/spec"
	"uml-container/internal/state"
	"uml-container/internal/vhost"
)

func TestLiveVhostSnapshotLeavesGuestFreezerUntouched(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	t.Setenv("PVM_VHOST_BACKEND", "")
	t.Setenv("PVM_CGROUP_ROOT", t.TempDir())
	const taskID = "vhost-live"
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		t.Fatal(err)
	}
	disk := filepath.Join(dir, "rootfs.qcow2")
	base := filepath.Join(state.Root(), "base.img")
	if err := os.WriteFile(base, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := cow.CreateOverlay(context.Background(), base, disk); err != nil {
		t.Fatal(err)
	}
	_, backend, err := vhost.StartBlk(taskID, disk)
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	st := &state.ContainerState{
		ID: taskID, Status: state.StatusSuspended, ActiveOverlay: disk, VhostDiskGate: vhost.SupportsLiveSnapshot(backend),
	}
	state.StampPID(st, os.Getpid())
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatal(err)
	}
	release, err := state.ClaimRuntime(taskID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	_, err = CreateEventSnapshotWithOptions(taskID, "old-backend", "", nil, SnapshotOptions{FilesystemOnly: true})
	if !errors.Is(err, ErrSnapshotInUse) || !strings.Contains(err.Error(), "snapshot stream protocol") {
		t.Fatalf("gate-only backend returned %v, want an actionable protocol error", err)
	}
	st.VhostSnapshotProtocol = vhost.DiskSnapshotProtocol
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateEventSnapshotWithOptions(taskID, "disk", "", nil, SnapshotOptions{FilesystemOnly: true}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	unlock, err := vhost.QuiesceDisk(ctx, taskID)
	if err != nil {
		t.Fatalf("disk gate remained locked after snapshot: %v", err)
	}
	defer unlock()
	current, err := state.LoadState(taskID)
	if err != nil || current.Status != state.StatusSuspended {
		t.Fatalf("snapshot changed paused task: %+v, %v", current, err)
	}
	_, err = CreateEventSnapshotWithOptions(taskID, "busy", "", nil, SnapshotOptions{FilesystemOnly: true})
	if !errors.Is(err, ErrSnapshotInUse) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("busy disk capture returned %v, want a conflict wrapping the timeout", err)
	}
}

func TestRollbackConvertsHistoricalRawCaptureToVhostOverlay(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	for _, tc := range []struct {
		name     string
		relative bool
	}{
		{name: "default-overlay"},
		{name: "relative-overlay", relative: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			taskID := tc.name
			dir, err := state.ContainerDir(taskID)
			if err != nil {
				t.Fatal(err)
			}
			base := filepath.Join(dir, "rootfs.img")
			configured := filepath.Join(dir, "rootfs.qcow2")
			if tc.relative {
				configured = filepath.Join(t.TempDir(), "custom.qcow2")
			}
			current := &state.ContainerState{ID: taskID, Status: state.StatusReady}
			task := &spec.TaskSpec{Workspace: spec.WorkspaceSpec{BaseImage: base}}
			task.Kernel.UseVhostBlk = true
			if tc.relative {
				task.Workspace.Overlay = "custom.qcow2"
			}
			current.SpecFP = task.Fingerprint()
			if err := state.SaveState(taskID, current); err != nil {
				t.Fatal(err)
			}
			backing := make([]byte, 4096)
			copy(backing, "historical contents")
			if err := os.WriteFile(base, backing, 0o600); err != nil {
				t.Fatal(err)
			}
			// Older releases recognized only the default raw disk in this layout.
			snap, err := CreateEventSnapshotWithOptions(taskID, "legacy", "", nil, SnapshotOptions{FilesystemOnly: true})
			if err != nil || filepath.Base(snap.DiskOverlay) != "rootfs.img" {
				t.Fatalf("legacy capture = %+v, %v", snap, err)
			}
			copy(backing, "replacement backing")
			if err := os.WriteFile(base, backing, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := fsjson.Write(filepath.Join(dir, "spec.json"), task); err != nil {
				t.Fatal(err)
			}
			if err := cow.CreateOverlay(context.Background(), base, configured); err != nil {
				t.Fatal(err)
			}
			if err := Rollback(taskID, snap.ID); err != nil {
				t.Fatal(err)
			}
			st, err := state.LoadState(taskID)
			if err != nil || !st.ReuseOverlay {
				t.Fatalf("vhost handoff was not recorded: %+v, %v", st, err)
			}
			restoredPath, err := RestoredOverlayPath(st, task, configured)
			if err != nil {
				t.Fatal(err)
			}
			if tc.relative {
				if want := filepath.Join(dir, recoveredOverlayName); restoredPath != want {
					t.Fatalf("restored overlay path = %s, want %s", restoredPath, want)
				}
				if _, err := os.Stat(configured); err != nil {
					t.Fatalf("legacy custom overlay was moved: %v", err)
				}
			}
			restored, err := cow.OpenReadOnly(restoredPath)
			if err != nil {
				t.Fatal(err)
			}
			defer restored.Close()
			const want = "historical contents"
			got := make([]byte, len(want))
			if _, err := restored.ReadAt(got, 0); err != nil || string(got) != want {
				t.Fatalf("restored overlay contains %q, %v", got, err)
			}
			raw, err := os.ReadFile(base)
			if err != nil || len(raw) < len("replacement backing") || string(raw[:len("replacement backing")]) != "replacement backing" {
				t.Fatalf("rollback replaced the backing disk, error %v", err)
			}
		})
	}
}

func TestEventSnapshot_CreateListGetDelete(t *testing.T) {
	tmpDir := t.TempDir()
	orig := state.Root()
	state.SetRoot(tmpDir)
	defer func() { state.SetRoot(orig) }()

	taskID := "test-event-task"
	cDir, err := state.ContainerDir(taskID)
	if err != nil {
		t.Fatalf("ContainerDir: %v", err)
	}
	if err := os.MkdirAll(cDir, 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	st := &state.ContainerState{
		ID:        taskID,
		Status:    state.StatusRunning,
		StartedAt: time.Now().UTC(),
	}
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatalf("SaveState: %v", err)
	}

	var snap1 *EventSnapshot

	t.Run("CreateSnapshots", func(t *testing.T) {
		meta := map[string]string{"action": "exec_test", "user": "alice"}
		var err error
		snap1, err = CreateEventSnapshot(taskID, "event-001", "hash-abc-123", meta)
		if err != nil {
			t.Fatalf("CreateEventSnapshot: %v", err)
		}
		if snap1.TaskID != taskID {
			t.Errorf("snap1.TaskID = %q, want %q", snap1.TaskID, taskID)
		}
		if snap1.EventID != "event-001" {
			t.Errorf("snap1.EventID = %q, want %q", snap1.EventID, "event-001")
		}
		if snap1.AuditHash != "hash-abc-123" {
			t.Errorf("snap1.AuditHash = %q, want %q", snap1.AuditHash, "hash-abc-123")
		}

		snap2, err := CreateEventSnapshot(taskID, "event-002", "hash-def-456", nil)
		if err != nil || snap2 == nil {
			t.Fatalf("CreateEventSnapshot 2: %v", err)
		}
	})

	t.Run("ListSnapshots", func(t *testing.T) {
		list, err := ListEventSnapshots(taskID)
		if err != nil {
			t.Fatalf("ListEventSnapshots: %v", err)
		}
		if len(list) != 2 {
			t.Fatalf("ListEventSnapshots count = %d, want 2", len(list))
		}
	})

	t.Run("GetSnapshot", func(t *testing.T) {
		got, err := GetEventSnapshot(taskID, snap1.ID)
		if err != nil {
			t.Fatalf("GetEventSnapshot: %v", err)
		}
		if got.ID != snap1.ID || got.Metadata["action"] != "exec_test" {
			t.Errorf("GetEventSnapshot mismatch: %+v", got)
		}
	})

	t.Run("DeleteSnapshot", func(t *testing.T) {
		if err := DeleteEventSnapshot(taskID, snap1.ID); err != nil {
			t.Fatalf("DeleteEventSnapshot: %v", err)
		}
		listAfter, err := ListEventSnapshots(taskID)
		if err != nil {
			t.Fatalf("ListEventSnapshots after delete: %v", err)
		}
		if len(listAfter) != 1 {
			t.Fatalf("ListEventSnapshots after delete count = %d, want 1", len(listAfter))
		}
	})

	t.Run("GetNonExistentSnapshot", func(t *testing.T) {
		if _, err := GetEventSnapshot(taskID, "non-existent"); err == nil {
			t.Fatal("expected error getting non-existent snapshot")
		}
	})
}

func TestEventSnapshot_Validation(t *testing.T) {
	tmpDir := t.TempDir()
	orig := state.Root()
	state.SetRoot(tmpDir)
	defer func() { state.SetRoot(orig) }()

	cases := []struct {
		name    string
		taskID  string
		wantErr bool
	}{
		{"SlashInTaskID", "bad/id", true},
		{"TraversalInTaskID", "../../etc", true},
		{"EmptyTaskID", "", true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := CreateEventSnapshot(tc.taskID, "event-1", "", nil); (err != nil) != tc.wantErr {
				t.Errorf("CreateEventSnapshot(%q) err = %v, wantErr = %v", tc.taskID, err, tc.wantErr)
			}
			if _, err := ListEventSnapshots(tc.taskID); (err != nil) != tc.wantErr {
				t.Errorf("ListEventSnapshots(%q) err = %v, wantErr = %v", tc.taskID, err, tc.wantErr)
			}
		})
	}
}

// TestEventSnapshot_FilesystemOnly verifies the disk-only capture mode: no
// CRIU memory images are written and the snapshot is tagged with its scope,
// even for a Running task with a live pid.
func TestEventSnapshot_FilesystemOnly(t *testing.T) {
	tmpDir := t.TempDir()
	orig := state.Root()
	state.SetRoot(tmpDir)
	defer func() { state.SetRoot(orig) }()

	taskID := "test-fs-only"
	cDir, err := state.ContainerDir(taskID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(cDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A dummy overlay so the disk capture has something to branch/copy.
	if err := os.WriteFile(cDir+"/overlay.qcow2", []byte("not-a-real-qcow2"), 0o644); err != nil {
		t.Fatal(err)
	}
	st := &state.ContainerState{
		ID:        taskID,
		Status:    state.StatusRunning,
		StartedAt: time.Now().UTC(),
	}
	if err := state.SaveState(taskID, st); err != nil {
		t.Fatal(err)
	}

	snap, err := CreateEventSnapshotWithOptions(taskID, "ev-fs", "", nil,
		SnapshotOptions{FilesystemOnly: true})
	if err != nil {
		t.Fatalf("filesystem-only snapshot: %v", err)
	}
	if snap.Metadata["snapshot_scope"] != "filesystem" {
		t.Errorf("scope = %q, want filesystem", snap.Metadata["snapshot_scope"])
	}
	if snap.Metadata["memory_state"] != string(MemoryNotAttempt) {
		t.Errorf("memory_state = %q, want %q", snap.Metadata["memory_state"], MemoryNotAttempt)
	}
	// The disk overlay must still have been captured.
	if _, err := os.Stat(snap.DiskOverlay); err != nil {
		t.Errorf("disk overlay not captured: %v", err)
	}
	// No memory images directory was written alongside the snapshot.
	snapDir := filepath.Dir(snap.DiskOverlay)
	if _, err := os.Stat(MemoryImagesDir(snapDir)); !os.IsNotExist(err) {
		t.Errorf("filesystem-only snapshot wrote a criu memory dir (err=%v)", err)
	}
}

func TestEventSnapshotTTLRespectsMemoryDependencies(t *testing.T) {
	root := t.TempDir()
	previous := state.Root()
	state.SetRoot(root)
	t.Cleanup(func() { state.SetRoot(previous) })
	const task = "ttl-task"
	if err := state.SaveState(task, &state.ContainerState{ID: task, Status: state.StatusReady}); err != nil {
		t.Fatal(err)
	}
	parent, err := CreateEventSnapshotWithOptions(task, "parent", "", nil, SnapshotOptions{FilesystemOnly: true, TTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	child, err := CreateEventSnapshot(task, "child", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, task, "snapshots")
	mem := MemoryImagesDir(filepath.Join(dir, child.ID))
	if err := os.MkdirAll(mem, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("..", "..", parent.ID, "criu"), filepath.Join(mem, "parent")); err != nil {
		t.Fatal(err)
	}
	if err := DeleteEventSnapshot(task, parent.ID); !errors.Is(err, ErrSnapshotInUse) {
		t.Fatalf("delete parent while referenced: %v", err)
	}
	now := parent.CreatedAt.Add(2 * time.Second)
	if err := SweepExpiredEventSnapshots(task, now); err != nil {
		t.Fatal(err)
	}
	if _, err := GetEventSnapshot(task, parent.ID); err != nil {
		t.Fatalf("TTL removed a referenced parent: %v", err)
	}
	if err := DeleteEventSnapshot(task, child.ID); err != nil {
		t.Fatal(err)
	}
	if err := SweepExpiredEventSnapshots(task, now); err != nil {
		t.Fatal(err)
	}
	if _, err := GetEventSnapshot(task, parent.ID); err == nil {
		t.Fatal("TTL did not collect the now-unreferenced parent")
	}
}

func TestEventRawDiskSnapshotRetainsCapturedBytes(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	const task = "raw-task"
	if err := state.SaveState(task, &state.ContainerState{ID: task, Status: state.StatusReady}); err != nil {
		t.Fatal(err)
	}
	live := filepath.Join(state.Root(), task, "rootfs.img")
	if err := os.WriteFile(live, []byte("before"), 0o600); err != nil {
		t.Fatal(err)
	}
	snap, err := CreateEventSnapshotWithOptions(task, "raw", "", nil, SnapshotOptions{FilesystemOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(live, []byte("after!"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(snap.DiskOverlay)
	if err != nil || string(got) != "before" {
		t.Fatalf("snapshot data = %q, err = %v", got, err)
	}
	unlock, err := state.LockLifecycle(task)
	if err != nil {
		t.Fatal(err)
	}
	err = Rollback(task, snap.ID)
	unlock()
	if !errors.Is(err, ErrSnapshotInUse) {
		t.Fatalf("rollback while the lifecycle is locked: %v", err)
	}
	if got, err := os.ReadFile(live); err != nil || string(got) != "after!" {
		t.Fatalf("blocked rollback changed the disk to %q: %v", got, err)
	}
	if err := Rollback(task, snap.ID); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(live)
	if err != nil || string(got) != "before" {
		t.Fatalf("rollback data = %q, err = %v", got, err)
	}
}

func TestLiveRawSnapshotRequiresVerifiedFreezer(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	t.Setenv("PVM_CGROUP_ROOT", t.TempDir())
	pid, _ := startSleepChild(t)
	st := &state.ContainerState{ID: "live-raw", Status: state.StatusRunning, StartedAt: time.Now()}
	state.StampPID(st, pid)
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	dir, err := state.ContainerDir(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rootfs.img"), []byte("live disk"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := CreateEventSnapshotWithOptions(st.ID, "disk", "", nil, SnapshotOptions{FilesystemOnly: true}); !errors.Is(err, ErrSnapshotInUse) {
		t.Fatalf("live raw capture without a verified cgroup: %v", err)
	}
	snaps, err := ListEventSnapshots(st.ID)
	if err != nil || len(snaps) != 0 {
		t.Fatalf("unsafe capture published a snapshot: %v, %v", snaps, err)
	}
}

func TestRecoverRawFreezePreservesLifecyclePause(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	cgroupRoot := t.TempDir()
	t.Setenv("PVM_CGROUP_ROOT", cgroupRoot)
	st := &state.ContainerState{ID: "raw-recovery", Status: state.StatusRunning}
	state.StampPID(st, os.Getpid())
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	cgDir := filepath.Join(cgroupRoot, st.ID)
	if err := os.Mkdir(cgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	freeze := filepath.Join(cgDir, "cgroup.freeze")
	if err := os.WriteFile(freeze, []byte("1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := recordRawFreezeIntent(st); err != nil {
		t.Fatal(err)
	}
	unlock, err := state.LockLifecycle(st.ID)
	if err != nil {
		t.Fatal(err)
	}
	err = ReconcileRawFreeze(st.ID)
	unlock()
	if !errors.Is(err, syscall.EWOULDBLOCK) || !RawFreezePending(st.ID) {
		t.Fatalf("recovery took a live snapshot's freeze: %v", err)
	}
	// The copied marker belongs to the same process, but a durable pause
	// now owns the freezer. Recovery may remove the marker only.
	st.Status = state.StatusSuspended
	if err := state.SaveState(st.ID, st); err != nil {
		t.Fatal(err)
	}
	if err := ReconcileRawFreeze(st.ID); err != nil || RawFreezePending(st.ID) {
		t.Fatalf("did not retire obsolete snapshot intent: %v", err)
	}
	if got, err := os.ReadFile(freeze); err != nil || string(got) != "1" {
		t.Fatalf("recovery modified the lifecycle freeze: %q, %v", got, err)
	}
}

func TestEventSnapshotCapturesWritableVhostOverlay(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })

	for _, custom := range []bool{false, true} {
		name := "default"
		if custom {
			name = "custom"
		}
		t.Run(name, func(t *testing.T) {
			dir, err := state.ContainerDir(name)
			if err != nil {
				t.Fatal(err)
			}
			base := filepath.Join(dir, "rootfs.img")
			live := filepath.Join(dir, "rootfs.qcow2")
			task := spec.TaskSpec{}
			task.Kernel.UseVhostBlk = true
			task.Workspace.BaseImage = base
			task.Workspace.RootfsSizeMB = 1
			st := &state.ContainerState{ID: name, Status: state.StatusReady}
			if custom {
				live = filepath.Join(dir, "custom.qcow2")
				task.Workspace.Overlay = live
				st.ActiveOverlay = live
			}
			if err := state.SaveState(name, st); err != nil {
				t.Fatal(err)
			}
			if err := fsjson.Write(filepath.Join(dir, "spec.json"), task); err != nil {
				t.Fatal(err)
			}
			backing := make([]byte, 1<<20)
			copy(backing[1<<19:], "original backing")
			if err := os.WriteFile(base, backing, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := cow.CreateOverlay(context.Background(), base, live); err != nil {
				t.Fatal(err)
			}
			write := func(value string) {
				t.Helper()
				disk, err := cow.OpenWritable(live)
				if err != nil {
					t.Fatal(err)
				}
				defer disk.Close()
				if _, err := disk.WriteAt([]byte(value), 0); err != nil {
					t.Fatal(err)
				}
			}
			read := func(path string, offset int64, want string) {
				t.Helper()
				disk, err := cow.OpenReadOnly(path)
				if err != nil {
					t.Fatal(err)
				}
				defer disk.Close()
				out := make([]byte, len(want))
				if _, err := disk.ReadAt(out, offset); err != nil || string(out) != want {
					t.Fatalf("read %s = %q, %v; want %q", path, out, err, want)
				}
			}

			write("captured")
			snap, err := CreateEventSnapshotWithOptions(name, "disk", "", nil, SnapshotOptions{FilesystemOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			write("new data")
			copy(backing[1<<19:], "replaced backing")
			staged := filepath.Join(dir, "new-rootfs.img")
			if err := os.WriteFile(staged, backing, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := ReplaceRootfs(context.Background(), name, staged); err != nil {
				t.Fatal(err)
			}
			read(snap.DiskOverlay, 0, "captured")
			read(snap.DiskOverlay, 1<<19, "original backing")
			release, err := state.ClaimRuntime(name)
			if err != nil {
				t.Fatal(err)
			}
			err = Rollback(name, snap.ID)
			release()
			if !errors.Is(err, ErrSnapshotInUse) {
				t.Fatalf("rollback during task startup returned %v", err)
			}
			if err := Rollback(name, snap.ID); err != nil {
				t.Fatal(err)
			}
			read(live, 0, "captured")
			read(live, 1<<19, "original backing")
			rolledBack, err := state.LoadState(name)
			if err != nil || rolledBack.ActiveOverlay != live || !rolledBack.ReuseOverlay {
				t.Fatalf("restored overlay state = %+v, %v", rolledBack, err)
			}
			if _, err := RestoredOverlayPath(rolledBack, &task, live); err != nil {
				t.Fatal(err)
			}
			task.Workspace.BaseImage = staged
			if _, err := RestoredOverlayPath(rolledBack, &task, live); !errors.Is(err, ErrSpecMismatch) {
				t.Fatalf("changed base with the same overlay returned %v", err)
			}
		})
	}
}

func TestCompleteOverlayRestoreAfterInterruptedRollback(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	for _, tc := range []struct {
		name    string
		renamed bool
	}{
		{"before_disk_rename", false},
		{"after_disk_rename", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := state.ContainerDir(tc.name)
			if err != nil {
				t.Fatal(err)
			}
			staged := filepath.Join(dir, ".rollback-test", "overlay.qcow2")
			target := filepath.Join(dir, "active.qcow2")
			if err := os.MkdirAll(filepath.Dir(staged), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(staged, []byte("restored"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(target, []byte("previous"), 0o600); err != nil {
				t.Fatal(err)
			}
			dev, ino, err := overlayInode(staged)
			if err != nil {
				t.Fatal(err)
			}
			st := &state.ContainerState{ID: tc.name, Status: state.StatusReady, ActiveOverlay: target, ReuseOverlay: true,
				OverlayRestore: &state.OverlayRestore{Device: dev, Inode: ino, StagedPath: staged}}
			if err := state.SaveState(st.ID, st); err != nil {
				t.Fatal(err)
			}
			if tc.renamed {
				if err := os.Rename(staged, target); err != nil {
					t.Fatal(err)
				}
			}
			st, err = state.LoadState(st.ID)
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := CompleteOverlayRestore(context.Background(), st); err != nil {
					t.Fatal(err)
				}
			}
			saved, err := state.LoadState(st.ID)
			if err != nil || saved.OverlayRestore == nil || saved.OverlayRestore.StagedPath != "" || !saved.ReuseOverlay {
				t.Fatalf("state after recovery = %+v, %v", saved, err)
			}
			if contents, err := os.ReadFile(target); err != nil || string(contents) != "restored" {
				t.Fatalf("active overlay = %q, %v", contents, err)
			}
		})
	}
}

func TestRawRollbackProtectsCloneBacking(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	const task = "parent"
	if err := state.SaveState(task, &state.ContainerState{ID: task, Status: state.StatusReady}); err != nil {
		t.Fatal(err)
	}
	base := filepath.Join(state.Root(), task, "rootfs.img")
	if err := os.WriteFile(base, []byte("first"), 0o600); err != nil {
		t.Fatal(err)
	}
	snap, err := CreateEventSnapshotWithOptions(task, "disk", "", nil, SnapshotOptions{FilesystemOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base, []byte("later"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Clone(task, "dependent"); err != nil {
		t.Fatal(err)
	}
	if err := RollbackWithForce(task, snap.ID, true); !errors.Is(err, ErrHasClones) {
		t.Fatalf("rollback with dependent clone = %v", err)
	}
	data, err := os.ReadFile(base)
	if err != nil || string(data) != "later" {
		t.Fatalf("clone backing = %q, %v", data, err)
	}
}

func TestWithSnapshotFilesHonorsExternalLock(t *testing.T) {
	old := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(old) })
	lock, err := os.OpenFile(filepath.Join(state.Root(), ".clone.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := WithSnapshotFiles(ctx, func() error {
		t.Fatal("snapshot files were accessed under a conflicting file lock")
		return nil
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting on snapshot file lock: %v", err)
	}
}
