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
	if !validContainerID.MatchString(taskID) {
		return fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	if !validContainerID.MatchString(snapshotID) {
		return fmt.Errorf("snapshot: invalid snapshot id %q", snapshotID)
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

	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return err
	}
	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return err
	}

	targetSnapDir := filepath.Join(snapDir, snapshotID)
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
	currentState, curStateErr := state.LoadState(taskID)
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

	// 2. Restore disk overlay if present in snapshot
	snapOverlay := filepath.Join(targetSnapDir, "overlay.qcow2")
	var rawRestored, vhostRestored bool
	var restoredOverlay string
	var restore *state.OverlayRestore
	var intentPublished bool
	if _, err := os.Stat(snapOverlay); err == nil {
		currOverlay, activeVhost, err := taskOverlay(dir, currentState)
		if err != nil {
			return err
		}
		if activeVhost && currentState != nil && (currentState.Status == state.StatusResuming || state.PIDIdentityOK(currentState)) {
			return fmt.Errorf("%w: stop the task before restoring its active overlay", ErrSnapshotInUse)
		}
		tmp, err := os.MkdirTemp(filepath.Dir(currOverlay), ".rollback-")
		if err != nil {
			return err
		}
		defer func() {
			if !intentPublished {
				_ = os.RemoveAll(tmp)
			}
		}()
		tmpOverlay := filepath.Join(tmp, "overlay.qcow2")
		// Flatten the snapshot into a STANDALONE image (mirrors
		// cow.RollbackVolume's convert+rename): the restored overlay must NOT
		// keep backing into the snapshot file under <dir>/snapshots/ —
		// deleting that event snapshot later would break the live chain.
		// Branching is NOT a fallback here: the snapshot's own backing IS the
		// live overlay path, so an overlay branched from the snapshot and
		// renamed over the live file creates a reference CYCLE (live → snap
		// → live) — exactly the pre-flattening behavior, which left the disk
		// unopenable after every rollback (the copyFile fallback was the same
		// class of bug: a self-referential overlay). If conversion fails,
		// abort with the disk untouched.
		if err := cow.ConvertToQcow2(context.Background(), snapOverlay, tmpOverlay, cow.ConvertDefaultOpt); err != nil {
			_ = os.Remove(tmpOverlay)
			return fmt.Errorf("snapshot: failed to restore overlay: %w", err)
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
			device, inode, err := overlayInode(tmpOverlay)
			if err != nil {
				return err
			}
			if err := syncDiskDirectory(tmp); err != nil {
				return err
			}
			if err := syncDiskDirectory(filepath.Dir(tmp)); err != nil {
				return err
			}
			restore = &state.OverlayRestore{SpecFP: fp, Device: device, Inode: inode, StagedPath: tmpOverlay}
		} else if err := replaceDisk(taskID, tmpOverlay, currOverlay); err != nil {
			return fmt.Errorf("snapshot: failed to replace overlay: %w", err)
		}
		vhostRestored = activeVhost
		restoredOverlay = currOverlay
	} else if errors.Is(err, os.ErrNotExist) {
		raw := filepath.Join(targetSnapDir, "rootfs.img")
		if _, err := os.Stat(raw); err == nil {
			if _, activeVhost, err := taskOverlay(dir, currentState); err != nil {
				return err
			} else if activeVhost {
				return fmt.Errorf("snapshot: raw capture cannot restore an active vhost overlay")
			}
			if currentState != nil && (currentState.Status == state.StatusResuming || state.PIDIdentityOK(currentState)) {
				return fmt.Errorf("%w: stop the task before restoring its raw rootfs", ErrSnapshotInUse)
			}
			tmp, err := os.MkdirTemp(dir, ".rollback-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(tmp)
			staged := filepath.Join(tmp, "rootfs.img")
			if err := image.CloneRootfs(context.Background(), raw, staged); err != nil {
				return err
			}
			if err := replaceDisk(taskID, staged, filepath.Join(dir, "rootfs.img")); err != nil {
				return err
			}
			rawRestored = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	} else {
		return err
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
