package container

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"uml-container/internal/state"
)

func TestLockExecInputRevalidatesAdmission(t *testing.T) {
	oldRoot := state.Root()
	t.Cleanup(func() { state.SetRoot(oldRoot) })

	tests := []struct {
		name        string
		transitions []state.Status
		freeze      string
		events      string
		wantErr     string
	}{
		{name: "running"},
		{name: "pause committed", transitions: []state.Status{state.StatusSuspended}, wantErr: "not running"},
		{
			name:        "pause and resume before submission",
			transitions: []state.Status{state.StatusSuspended, state.StatusResuming, state.StatusRunning},
			wantErr:     "changed while exec was queued",
		},
		{name: "freeze requested", freeze: "1", wantErr: "frozen"},
		{name: "frozen by ancestor", events: "frozen 1\n", wantErr: "frozen"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state.SetRoot(t.TempDir())
			cgroupRoot := t.TempDir()
			t.Setenv("PVM_CGROUP_ROOT", cgroupRoot)
			const id = "queued-exec"
			st := &state.ContainerState{ID: id, Status: state.StatusRunning}
			if err := state.SaveState(id, st); err != nil {
				t.Fatal(err)
			}
			admitted, err := execRunningState(id)
			if err != nil {
				t.Fatal(err)
			}

			lifecycleUnlock, err := state.LockLifecycle(id)
			if err != nil {
				t.Fatal(err)
			}
			defer lifecycleUnlock()
			if unlock, err := lockExecInput(id, admitted); !errors.Is(err, syscall.EWOULDBLOCK) {
				if unlock != nil {
					unlock()
				}
				t.Fatalf("exec input with lifecycle lock held = %v", err)
			}
			for _, status := range tc.transitions {
				if err := st.Transition(status, state.ActorController, "test lifecycle transition"); err != nil {
					t.Fatal(err)
				}
			}
			if err := state.SaveState(id, st); err != nil {
				t.Fatal(err)
			}
			if tc.freeze != "" || tc.events != "" {
				dir := filepath.Join(cgroupRoot, id)
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
				for name, value := range map[string]string{"cgroup.freeze": tc.freeze, "cgroup.events": tc.events} {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			lifecycleUnlock()

			unlock, err := lockExecInput(id, admitted)
			if tc.wantErr != "" {
				if unlock != nil {
					unlock()
				}
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("exec input error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			if otherUnlock, err := state.LockLifecycle(id); !errors.Is(err, syscall.EWOULDBLOCK) {
				if otherUnlock != nil {
					otherUnlock()
				}
				t.Fatalf("lifecycle lock while exec input owns it = %v", err)
			}
		})
	}
}
