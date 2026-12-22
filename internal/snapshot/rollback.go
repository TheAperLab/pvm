package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	"uml-container/internal/cow"
	"uml-container/internal/image"
	"uml-container/internal/spec"
	"uml-container/internal/state"
)

var rollbackMu sync.Mutex

// ErrSpecMismatch is returned by Rollback when the task's CURRENT TaskSpec
// fingerprint differs from the one recorded alongside the snapshot. Rolling
// back would pair an old disk with a new configuration — the disk-edition
// analog of a start_vm config guard. Callers may bypass it only by
// passing force=true.
var ErrSpecMismatch = errors.New("snapshot: spec fingerprint mismatch")

// Rollback restores a container's filesystem state and FSM state back to a
// specified historical EventSnapshot, refusing on spec mismatch.
func Rollback(taskID, snapshotID string) error {
	return RollbackWithForce(taskID, snapshotID, false)
}

// RollbackWithForce is Rollback with an explicit override for the spec
// alignment guard.
func RollbackWithForce(taskID, snapshotID string, force bool) error {
	return RollbackForTenant(taskID, snapshotID, force, "")
}

// RollbackForTenant restricts the task and its historical snapshot to a tenant.
// An empty tenant uses the operator's unrestricted view.
func RollbackForTenant(taskID, snapshotID string, force bool, tenant string) error {
	if !validContainerID.MatchString(taskID) {
		return fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	if !validContainerID.MatchString(snapshotID) {
		return fmt.Errorf("snapshot: invalid snapshot id %q", snapshotID)
	}
	if err := checkCurrentTaskTenant(taskID, tenant); err != nil {
		return err
	}

	rollbackMu.Lock()
	defer rollbackMu.Unlock()
	releaseRuntime, err := state.ClaimRuntime(taskID)
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("%w: task runtime is active", ErrSnapshotInUse)
		}
		return err
	}
	defer releaseRuntime()
	unlock, err := lockSnapshotFiles(context.Background())
	if err != nil {
		return err
	}
	defer unlock()
	unlockLifecycle, err := state.LockLifecycle(taskID)
	if err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("%w: task lifecycle is active", ErrSnapshotInUse)
		}
		return err
	}
	defer unlockLifecycle()

	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return err
	}
	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return err
	}

	targetSnapDir := filepath.Join(snapDir, snapshotID)
	currentState, curStateErr := state.LoadState(taskID)
	if err := checkTaskTenant(currentState, tenant); err != nil {
		return err
	}
	if err := checkSnapshotTenant(targetSnapDir, tenant); err != nil {
		return err
	}
	if _, err := os.Stat(targetSnapDir); err != nil {
		return fmt.Errorf("snapshot: snapshot %q not found for %s: %w", snapshotID, taskID, err)
	}

	// 1. Read snapshot metadata
	metaPath := filepath.Join(targetSnapDir, "snapshot.json")
	metaData, err := os.ReadFile(metaPath)
	if err != nil {
		return fmt.Errorf("snapshot: failed to read snapshot metadata: %w", err)
	}
	var snap EventSnapshot
	if err := json.Unmarshal(metaData, &snap); err != nil {
		return fmt.Errorf("snapshot: failed to parse snapshot metadata: %w", err)
	}

	// Spec alignment guard (start_vm pattern, disk edition): refuse
	// to roll a task whose current spec fingerprint differs from the one
	// recorded in the snapshot's state copy — "old snapshot + new config"
	// silently misconfigures the restored task. Runs BEFORE any mutation, so
	// a refusal leaves both disk and state untouched. Legacy containers whose
	// state copy parses cleanly but records no fingerprint skip the check.
	//
	// A state copy that cannot be READ or PARSED is NOT legacy: silently
	// treating it as "no fingerprint" would let a corrupt snapshot bypass the
	// guard and roll the disk back underneath a mismatched spec. Fail closed
	// unless the caller explicitly forces the rollback.
	snapStateBytes, snapStateErr := os.ReadFile(filepath.Join(targetSnapDir, "state.json"))
	snapSpecFP := ""
	var snapBindings []state.VolumeBinding
	switch {
	case snapStateErr != nil:
		if !force {
			return fmt.Errorf("snapshot: failed to read snapshot state copy: %w (retry with force)", snapStateErr)
		}
	default:
		var probe state.ContainerState
		if err := json.Unmarshal(snapStateBytes, &probe); err != nil {
			if !force {
				return fmt.Errorf("snapshot: failed to parse snapshot state copy: %w (retry with force)", err)
			}
		} else {
			// Legacy snapshots (predating SpecFP) parse fine but record an
			// empty fingerprint — only this case skips the guard below.
			snapSpecFP = probe.SpecFP
			snapBindings = probe.VolumeBindings
		}
	}
	// The CURRENT state must load too: its load error was previously
	// discarded, which silently skipped the spec guard below (currentState
	// == nil) and rolled the disk back underneath a possibly-mismatched
	// spec. Fail closed on missing/corrupt current state unless forced,
	// exactly like the snapshot state copy above.
	if curStateErr != nil {
		if !force {
			return fmt.Errorf("snapshot: failed to load current state: %w (retry with force)", curStateErr)
		}
		currentState = nil
	}
	if currentState != nil && currentState.OverlayRestore != nil && currentState.OverlayRestore.StagedPath != "" {
		if currentState.Status == state.StatusResuming || state.PIDIdentityOK(currentState) {
			return fmt.Errorf("%w: cannot finish an overlay restore for a running task", ErrSnapshotInUse)
		}
		if err := completeOverlayRestore(currentState); err != nil {
			return fmt.Errorf("snapshot: finish previous overlay restore: %w", err)
		}
	}
	// Older snapshots lacked fingerprints. Preserve the bindings already
	// recorded for the task when rolling back to those snapshots.
	if len(snapBindings) == 0 && currentState != nil {
		snapBindings = currentState.VolumeBindings
	}
	if err := state.VerifyVolumeBindings(snapBindings); err != nil {
		return fmt.Errorf("snapshot: restore external volumes: %w", err)
	}
	if len(snapBindings) > 0 && currentState != nil && !slices.Equal(snapBindings, currentState.VolumeBindings) {
		return fmt.Errorf("snapshot: external volume bindings differ from the task")
	}
	var currentSpec spec.TaskSpec
	specBytes, specErr := os.ReadFile(filepath.Join(dir, "spec.json"))
	specKnown := specErr == nil && json.Unmarshal(specBytes, &currentSpec) == nil
	if !force && snapSpecFP != "" && currentState != nil && currentState.SpecFP != "" &&
		snapSpecFP != currentState.SpecFP &&
		(!specKnown || !currentSpec.MatchesFingerprint(snapSpecFP) || !currentSpec.MatchesFingerprint(currentState.SpecFP)) {
		return fmt.Errorf("%w: snapshot spec %q != current spec %q (retry with force)", ErrSpecMismatch, snapSpecFP, currentState.SpecFP)
	}

	// A historical raw capture of a vhost task becomes a standalone overlay.
	// Its base image and configured writable disk may already have diverged.
	src := filepath.Join(targetSnapDir, "overlay.qcow2")
	rawCapture := false
	if _, err := os.Stat(src); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		src = filepath.Join(targetSnapDir, "rootfs.img")
		if _, err := os.Stat(src); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			src = ""
		} else {
			rawCapture = true
		}
	}
	var rawRestored, vhostRestored bool
	var restoredOverlay string
	var restore *state.OverlayRestore
	var intentPublished bool
	if src != "" {
		target, activeVhost, err := taskOverlay(dir, currentState)
		if errors.Is(err, errLegacyRelativeOverlay) {
			// The legacy task has no authoritative absolute path. Install
			// the recovered image in its state directory and hand that path
			// to the next launch of the authorized spec.
			target, err = filepath.Abs(filepath.Join(dir, recoveredOverlayName))
		}
		if err != nil {
			return err
		}
		if (activeVhost || rawCapture) && currentState != nil &&
			(currentState.Status == state.StatusResuming || state.PIDIdentityOK(currentState)) {
			return fmt.Errorf("%w: stop the task before restoring its disk", ErrSnapshotInUse)
		}
		rawRestored = rawCapture && !activeVhost
		if rawRestored {
			target = filepath.Join(dir, "rootfs.img")
		}
		tmp, err := os.MkdirTemp(filepath.Dir(target), ".rollback-")
		if err != nil {
			return err
		}
		defer func() {
			if !intentPublished {
				_ = os.RemoveAll(tmp)
			}
		}()
		staged := filepath.Join(tmp, "overlay.qcow2")
		if rawRestored {
			err = image.CloneRootfs(context.Background(), src, staged)
		} else {
			// Flatten the source so the restored disk has no dependency on
			// the snapshot or a live overlay about to be replaced.
			err = cow.ConvertToQcow2(context.Background(), src, staged, cow.ConvertDefaultOpt)
		}
		if err != nil {
			return fmt.Errorf("snapshot: failed to stage restored disk: %w", err)
		}
		if activeVhost {
			if err := CheckDelete(taskID); err != nil {
				return err
			}
			fp := snapSpecFP
			if currentState != nil && currentState.SpecFP != "" {
				fp = currentState.SpecFP
			}
			if specKnown && (fp == "" || currentSpec.MatchesFingerprint(fp)) {
				fp = currentSpec.Fingerprint()
			}
			if fp == "" {
				return fmt.Errorf("%w: cannot identify the specification authorized for restore", ErrSpecMismatch)
			}
			device, inode, err := overlayInode(staged)
			if err != nil {
				return err
			}
			if err := syncDiskDirectory(tmp); err != nil {
				return err
			}
			if err := syncDiskDirectory(filepath.Dir(tmp)); err != nil {
				return err
			}
			restore = &state.OverlayRestore{SpecFP: fp, Device: device, Inode: inode, StagedPath: staged}
		} else if err := replaceDisk(taskID, staged, target); err != nil {
			return fmt.Errorf("snapshot: failed to replace disk: %w", err)
		}
		vhostRestored = activeVhost
		restoredOverlay = target
	}

	// 3. Restore state machine (currentState was loaded pre-mutation by the
	// spec guard; the overlay restore above does not touch state.json).
	fromStatus := state.StatusRunning
	if currentState != nil {
		fromStatus = currentState.Status
	}

	snapStatePath := filepath.Join(targetSnapDir, "state.json")
	targetState := &state.ContainerState{}
	stateLoaded := false
	if stateBytes, err := os.ReadFile(snapStatePath); err == nil {
		if err := json.Unmarshal(stateBytes, targetState); err == nil {
			stateLoaded = true
		}
	}
	if !stateLoaded && currentState != nil {
		targetState = &state.ContainerState{
			ID:          currentState.ID,
			Name:        currentState.Name,
			Tenant:      currentState.Tenant,
			Caller:      currentState.Caller,
			Status:      currentState.Status,
			StartedAt:   currentState.StartedAt,
			SpecFP:      currentState.SpecFP,
			IdleTimeout: currentState.IdleTimeout,
			AutoResume:  currentState.AutoResume,
			Retries:     currentState.Retries,
			Deadline:    currentState.Deadline,
			// Metadata must be carried over too: dropping it here would make
			// SaveState persist a state without the labels, and the E2B list
			// response would silently lose the sandbox metadata.
			Metadata:    currentState.Metadata,
			Transitions: append([]state.Transition(nil), currentState.Transitions...),
		}
	}

	targetStatus := state.Status(snap.StateStatus)
	if targetStatus == "" {
		targetStatus = targetState.Status
	}
	if targetStatus == "" {
		targetStatus = state.StatusReady
	}
	if rawRestored || vhostRestored {
		targetStatus = state.StatusReady
		delete(targetState.Metadata, "pause_mode")
		delete(targetState.Metadata, "pause_memory")
		targetState.DeepResume = nil
	}

	now := time.Now().UTC()
	targetState.VolumeBindings = snapBindings
	targetState.ID = taskID
	targetState.Name = taskID
	if currentState != nil {
		// History describes the disk and FSM, not current ownership.
		targetState.Tenant = currentState.Tenant
	}
	targetState.Status = targetStatus
	state.StampPID(targetState, 0)
	targetState.OverlayRestore = nil
	targetState.ReuseOverlay = false
	if vhostRestored {
		targetState.ActiveOverlay = restoredOverlay
		targetState.ReuseOverlay = true
		targetState.OverlayRestore = restore
		targetState.SpecFP = restore.SpecFP
	}

	// Record rollback in the transition log
	rollbackTrans := state.Transition{
		From:   fromStatus,
		To:     targetStatus,
		Actor:  state.ActorHuman,
		Reason: fmt.Sprintf("rollback to snapshot %s (event=%s)", snapshotID, snap.EventID),
		At:     now,
	}
	targetState.Transitions = append(targetState.Transitions, rollbackTrans)

	if err := state.SaveState(taskID, targetState); err != nil {
		return fmt.Errorf("snapshot: failed to persist rolled-back state: %w", err)
	}
	if vhostRestored {
		intentPublished = true
		if err := completeOverlayRestore(targetState); err != nil {
			return fmt.Errorf("snapshot: finish overlay restore: %w", err)
		}
	}

	return nil
}
