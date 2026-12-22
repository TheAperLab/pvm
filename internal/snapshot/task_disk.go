package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"uml-container/internal/spec"
	"uml-container/internal/state"
)

// CompleteOverlayRestore finishes a durable rollback intent. The caller
// owns the task's runtime lock.
func CompleteOverlayRestore(ctx context.Context, st *state.ContainerState) error {
	if st.OverlayRestore == nil || st.OverlayRestore.StagedPath == "" {
		return nil
	}
	return WithSnapshotFiles(ctx, func() error { return completeOverlayRestore(st) })
}

func completeOverlayRestore(st *state.ContainerState) error {
	restore := st.OverlayRestore
	if restore == nil || restore.StagedPath == "" {
		return nil
	}
	stagingDir := filepath.Dir(restore.StagedPath)
	targetDir := filepath.Dir(st.ActiveOverlay)
	if !st.ReuseOverlay || !filepath.IsAbs(st.ActiveOverlay) ||
		filepath.Dir(stagingDir) != targetDir ||
		!strings.HasPrefix(filepath.Base(stagingDir), ".rollback-") ||
		filepath.Base(restore.StagedPath) != "overlay.qcow2" {
		return errors.New("snapshot: invalid staged overlay restore")
	}
	stateDir, err := state.ContainerDir(st.ID)
	if err != nil {
		return err
	}
	switch err := verifyRestoredInode(restore.StagedPath, restore); {
	case err == nil:
		if err := syncDiskDirectory(stateDir); err != nil {
			return err
		}
		if err := replaceDisk(st.ID, restore.StagedPath, st.ActiveOverlay); err != nil {
			return err
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	if err := verifyRestoredInode(st.ActiveOverlay, restore); err != nil {
		return err
	}
	if err := os.Remove(stagingDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := syncDiskDirectory(targetDir); err != nil {
		return err
	}
	complete := *restore
	complete.StagedPath = ""
	st.OverlayRestore = &complete
	if err := state.SaveState(st.ID, st); err != nil {
		return err
	}
	return syncDiskDirectory(stateDir)
}

func overlayInode(path string) (device, inode uint64, err error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, 0, fmt.Errorf("snapshot: %s is not a regular overlay", path)
	}
	stat := info.Sys().(*syscall.Stat_t)
	return uint64(stat.Dev), stat.Ino, nil
}

func verifyRestoredInode(path string, restore *state.OverlayRestore) error {
	device, inode, err := overlayInode(path)
	if err != nil {
		return err
	}
	if device != restore.Device || inode != restore.Inode {
		return fmt.Errorf("snapshot: restored overlay %s changed identity", path)
	}
	return nil
}

var errLegacyRelativeOverlay = errors.New("snapshot: unavailable working directory for a stopped task's relative overlay")

const recoveredOverlayName = "restored-rootfs.qcow2"

// RestoredOverlayPath validates the handoff and returns the disk to open.
func RestoredOverlayPath(st *state.ContainerState, s *spec.TaskSpec, configuredPath string) (string, error) {
	restore := st.OverlayRestore
	if restore == nil {
		return "", fmt.Errorf("%w: overlay restore authorization is missing; repeat rollback", ErrSpecMismatch)
	}
	if restore.StagedPath != "" || !s.Kernel.UseVhostBlk ||
		s.Workspace.Ephemeral || s.Workspace.BaseImage == "" ||
		!s.MatchesFingerprint(restore.SpecFP) {
		return "", fmt.Errorf("%w: launch does not match the restored overlay authorization", ErrSpecMismatch)
	}
	path := st.ActiveOverlay
	if configuredPath != path {
		dir, err := state.ContainerDir(st.ID)
		if err != nil {
			return "", err
		}
		recovered, err := filepath.Abs(filepath.Join(dir, recoveredOverlayName))
		if err != nil {
			return "", err
		}
		if s.Workspace.Overlay == "" || filepath.IsAbs(s.Workspace.Overlay) || path != recovered {
			return "", fmt.Errorf("%w: launch path does not match the restored overlay", ErrSpecMismatch)
		}
	}
	if err := verifyRestoredInode(path, restore); err != nil {
		return "", err
	}
	return path, nil
}

func syncDiskDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// taskOverlay resolves the writable vhost top layer. Older TaskSpec launches
// recorded the overlay configuration in spec.json only.
func taskOverlay(dir string, st *state.ContainerState) (path string, activeVhost bool, err error) {
	if st != nil && st.ActiveOverlay != "" {
		return st.ActiveOverlay, true, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, "spec.json"))
	if errors.Is(err, os.ErrNotExist) {
		return filepath.Join(dir, "overlay.qcow2"), false, nil
	}
	if err != nil {
		return "", false, err
	}
	var s spec.TaskSpec
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false, fmt.Errorf("snapshot: load task disk configuration: %w", err)
	}
	if s.Kernel.UseVhostBlk && !s.Workspace.Ephemeral && s.Workspace.BaseImage != "" {
		path := s.Workspace.Overlay
		switch {
		case path == "":
			path = filepath.Join(dir, "rootfs.qcow2")
		case !filepath.IsAbs(path):
			if !state.PIDIdentityOK(st) {
				return "", true, errLegacyRelativeOverlay
			}
			cwd, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", st.PID))
			if err != nil {
				return "", true, fmt.Errorf("snapshot: resolve running task's relative overlay: %w", err)
			}
			path = filepath.Join(cwd, path)
		}
		abs, err := filepath.Abs(path)
		return abs, true, err
	}
	return filepath.Join(dir, "overlay.qcow2"), false, nil
}
