package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"uml-container/internal/state"
	"uml-container/internal/volume"
)

func TestDeepPauseModeBookkeeping(t *testing.T) {
	state.SetRoot(t.TempDir())
	m := New(nil)
	cases := []struct {
		name string
		set  bool
		want bool
	}{
		{"arm records deep mode", true, true},
		{"disarm clears deep mode", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m.SetDeepPause("t1", tc.set)
			if got := m.deepPauseWanted("t1"); got != tc.want {
				t.Fatalf("deepPauseWanted = %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("unknown tasks default to shallow", func(t *testing.T) {
		if m.deepPauseWanted("unknown") {
			t.Fatal("unknown tasks default to shallow")
		}
	})
}

func TestIsDeepPausedRequiresState(t *testing.T) {
	state.SetRoot(t.TempDir())
	cases := []struct {
		name string
		id   string
		mk   func(id string) *state.ContainerState
		want bool
	}{
		{"missing state is not deep-paused", "ghost", nil, false},
		{"Running task is not deep-paused", "run", func(id string) *state.ContainerState {
			return &state.ContainerState{ID: id, Status: state.StatusRunning}
		}, false},
		{"plain Suspended is not deep-paused", "plain", func(id string) *state.ContainerState {
			return &state.ContainerState{ID: id, Status: state.StatusSuspended}
		}, false},
		{"Suspended+deep metadata reports deep-paused", "dp", func(id string) *state.ContainerState {
			return &state.ContainerState{ID: id, Status: state.StatusSuspended,
				Metadata: map[string]string{"pause_mode": "deep"}}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.mk != nil {
				if err := state.SaveState(tc.id, tc.mk(tc.id)); err != nil {
					t.Fatal(err)
				}
			}
			if got := IsDeepPaused(tc.id); got != tc.want {
				t.Fatalf("IsDeepPaused = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDeepResumeFailureLeavesCheckpointRetryable(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	t.Setenv("PVM_CGROUP_ROOT", t.TempDir())
	worker := filepath.Join(t.TempDir(), "criu")
	if err := os.WriteFile(worker, []byte("#!/bin/sh\nexit 3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PVM_CRIU_BIN", worker)
	const id = "resume-retry"
	checkpoint := filepath.Join(state.Root(), id, "deeppause", "criu")
	if err := os.MkdirAll(checkpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := state.SaveState(id, &state.ContainerState{ID: id, Status: state.StatusSuspended,
		Metadata: map[string]string{"pause_mode": "deep", "pause_memory": checkpoint},
	}); err != nil {
		t.Fatal(err)
	}
	manager := New(nil)
	for range 2 {
		if err := manager.DeepResume(id); err == nil {
			t.Fatal("expected CRIU restore error")
		}
		st, err := state.LoadState(id)
		if err != nil || st.Status != state.StatusSuspended || st.DeepResume != nil || st.Metadata["pause_memory"] != checkpoint {
			t.Fatalf("failed restore left state %+v, err=%v", st, err)
		}
	}
}

func TestResumeReconciliationWaitsForExistingCRIUWorker(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	const id = "resume-in-progress"
	pid := os.Getpid()
	start, err := state.ProcStartTime(pid)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(state.Root(), id, "deeppause", "criu")
	st := &state.ContainerState{ID: id, Status: state.StatusResuming,
		Metadata:   map[string]string{"pause_mode": "deep", "pause_memory": checkpoint},
		DeepResume: &state.DeepResumeIntent{BootID: state.BootID(), WorkerPID: pid, WorkerStart: start},
	}
	if err := state.SaveState(id, st); err != nil {
		t.Fatal(err)
	}
	if err := New(nil).ReconcileResume(id); err == nil || !strings.Contains(err.Error(), "worker is still running") {
		t.Fatalf("expected in-progress restore, got %v", err)
	}
	loaded, err := state.LoadState(id)
	if err != nil || loaded.Status != state.StatusResuming {
		t.Fatalf("reconciliation mutated an active attempt: %+v %v", loaded, err)
	}
	st.DeepResume = &state.DeepResumeIntent{BootID: state.BootID(), Gated: true}
	if err := state.SaveState(id, st); err != nil {
		t.Fatal(err)
	}
	if err := New(nil).ReconcileResume(id); err != nil {
		t.Fatal(err)
	}
	loaded, err = state.LoadState(id)
	if err != nil || loaded.Status != state.StatusSuspended || loaded.DeepResume != nil {
		t.Fatalf("unreleased restore should remain resumable: %+v %v", loaded, err)
	}
}

func TestDeepPauseRequiresVolumesThatSurviveDetach(t *testing.T) {
	oldRoot := state.Root()
	state.SetRoot(t.TempDir())
	t.Cleanup(func() { state.SetRoot(oldRoot) })
	m := New(nil)
	m.Volumes = volume.NewManager(t.TempDir())
	m.Volumes.MustRegister(context.Background(),
		volume.PluginConfig{Name: "builtin", Type: volume.PluginTypeBuiltin}, volume.NewBuiltin("builtin"))
	host := t.TempDir()
	yes, no := true, false
	for _, tc := range []struct {
		name     string
		driver   string
		survives *bool
		wantErr  string
	}{
		{"explicitly unsupported", "builtin", &no, "external volume attachments cannot be retained"},
		{"explicitly supported", "builtin", &yes, "no live PID recorded"},
		{"legacy builtin", "builtin", nil, "no live PID recorded"},
		{"legacy unknown driver", "s3", nil, "external volume attachments cannot be retained"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding, err := state.InspectVolume("export", tc.driver, host, "/mnt", false)
			if err != nil {
				t.Fatal(err)
			}
			st := &state.ContainerState{
				ID: "mounted", Status: state.StatusRunning, VolumeBindings: []state.VolumeBinding{binding},
				VolumesSurviveDetach: tc.survives,
			}
			if err := state.SaveState(st.ID, st); err != nil {
				t.Fatal(err)
			}
			if err := m.DeepPause(st.ID); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("DeepPause returned %v, want %q", err, tc.wantErr)
			}
			if tc.name == "legacy builtin" {
				got, err := state.LoadState(st.ID)
				if err != nil || got.VolumesSurviveDetach == nil || !*got.VolumesSurviveDetach {
					t.Fatalf("legacy capability was not recorded: %v, %v", got, err)
				}
			}
		})
	}
}
