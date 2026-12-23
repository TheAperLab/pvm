package snapshot

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"uml-container/internal/cgroup"
	"uml-container/internal/fsjson"
	"uml-container/internal/state"
)

const rawFreezeIntentFile = ".snapshot-freeze.json"

// The installer takes an exclusive flock on the state directory while
// checking freezer intents and publishing a rollback.
func lockRawFreezeRoot() (func(), error) {
	dir, err := os.Open(state.Root())
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_SH|unix.LOCK_NB); err != nil {
		_ = dir.Close()
		return nil, fmt.Errorf("lock state root for live raw snapshot: %w", err)
	}
	return func() { _ = dir.Close() }, nil
}

type rawFreezeIntent struct {
	PID      int    `json:"pid"`
	PIDStart string `json:"pid_start"`
	BootID   string `json:"boot_id"`
}

func rawFreezeIntentPath(taskID string) (string, error) {
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, rawFreezeIntentFile), nil
}

// RawFreezePending reports whether a snapshot left a freezer intent to check.
func RawFreezePending(taskID string) bool {
	path, err := rawFreezeIntentPath(taskID)
	if err != nil {
		return false
	}
	_, err = os.Stat(path)
	return err == nil
}

// ReconcileRawFreeze releases an abandoned temporary freeze. A live snapshot
// holds the lifecycle lock, so recovery must retry when the lock is busy.
func ReconcileRawFreeze(taskID string) error {
	unlock, err := state.LockLifecycle(taskID)
	if err != nil {
		return err
	}
	defer unlock()
	st, err := state.LoadState(taskID)
	if err != nil {
		return err
	}
	return ReconcileRawFreezeLocked(st)
}

// ReconcileRawFreezeLocked is also used during snapshot retry and Resume.
// The caller owns the lifecycle lock and has loaded the current task state.
func ReconcileRawFreezeLocked(st *state.ContainerState) error {
	path, err := rawFreezeIntentPath(st.ID)
	if err != nil {
		return err
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var intent rawFreezeIntent
	if err := json.Unmarshal(raw, &intent); err != nil {
		return fmt.Errorf("snapshot: read freezer intent: %w", err)
	}
	// A lifecycle pause supersedes temporary ownership. A replaced or
	// exited runtime cannot authorize thawing a cgroup for this task ID.
	if st.Status == state.StatusRunning && intent.PID == st.PID && intent.PIDStart != "" &&
		intent.PIDStart == st.Metadata[state.MetaPIDStart] && intent.BootID != "" {
		bootID := state.BootID()
		if bootID == "" {
			return errors.New("snapshot: cannot verify freezer intent boot ID")
		}
		if intent.BootID == bootID {
			start, err := state.ProcStartTime(st.PID)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err // retry if procfs is temporarily unreadable
			}
			if err == nil && start == intent.PIDStart {
				pending, err := state.IncidentFreezePending(st)
				if err != nil {
					return err
				}
				if pending || (!st.Deadline.IsZero() && !time.Now().Before(st.Deadline)) {
					return nil // the pending incident or expiry owns the next freezer action
				}
				if err := thawOwnedRawFreeze(cgroup.NewManager(), st); err != nil {
					return err
				}
			}
		}
	}
	return removeRawFreezeIntent(path)
}

func recordRawFreezeIntent(st *state.ContainerState) error {
	path, err := rawFreezeIntentPath(st.ID)
	if err != nil {
		return err
	}
	intent := rawFreezeIntent{PID: st.PID, PIDStart: st.Metadata[state.MetaPIDStart], BootID: state.BootID()}
	if intent.BootID == "" {
		return errors.New("snapshot: cannot identify the current host boot")
	}
	return fsjson.Write(path, intent)
}

// AdoptRawFreezeLocked transfers any temporary freezer ownership to a
// containment action. The caller holds the lifecycle lock and has applied
// the containment freeze.
func AdoptRawFreezeLocked(taskID string) error {
	path, err := rawFreezeIntentPath(taskID)
	if err != nil {
		return err
	}
	return removeRawFreezeIntent(path)
}

func removeRawFreezeIntent(path string) error {
	if err := os.Remove(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	return syncDiskDirectory(filepath.Dir(path))
}

func thawOwnedRawFreeze(cg *cgroup.Manager, st *state.ContainerState) error {
	if err := cg.VerifyV2(st.ID); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	member, err := cg.ContainsPID(st.ID, st.PID)
	if errors.Is(err, os.ErrNotExist) || (err == nil && !member) {
		return nil
	}
	if err != nil {
		return err
	}
	requested, err := cg.FreezeRequested(st.ID)
	if errors.Is(err, os.ErrNotExist) || (err == nil && !requested) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := cg.Thaw(st.ID); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
