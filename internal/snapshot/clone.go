package snapshot

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"uml-container/internal/cow"
	"uml-container/internal/state"
)

var cloneMu sync.Mutex

func copyFile(ctx context.Context, src, dst string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer out.Close()

	// Wrap the source so io.Copy checks cancellation between reads instead
	// of handing the entire transfer to a file-to-file fast path.
	if _, err := io.Copy(out, cancelableReader{ctx: ctx, Reader: in}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return out.Sync()
}

type cancelableReader struct {
	ctx context.Context
	io.Reader
}

func (r cancelableReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// Clone performs an instant Copy-on-Write clone of an existing container/task.
// It branches the disk overlay in O(1) time and initializes a clean, isolated
// state for the new container ID.
func Clone(sourceID, newID string) error {
	return CloneForTenant(sourceID, newID, "")
}

// CloneForTenant restricts a clone to storage owned by the tenant.
func CloneForTenant(sourceID, newID, tenant string) error {
	if !validContainerID.MatchString(sourceID) {
		return fmt.Errorf("snapshot: invalid source ID %q", sourceID)
	}
	if !validContainerID.MatchString(newID) {
		return fmt.Errorf("snapshot: invalid target ID %q", newID)
	}
	if sourceID == newID {
		return fmt.Errorf("snapshot: source and target ID cannot be identical (%q)", sourceID)
	}
	if err := checkCurrentTaskTenant(sourceID, tenant); err != nil {
		return err
	}

	cloneMu.Lock()
	defer cloneMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	unlock, err := lockSnapshotFiles(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if err := checkCurrentTaskTenant(sourceID, tenant); err != nil {
		return err
	}

	srcDir, err := state.ContainerDir(sourceID)
	if err != nil {
		return err
	}
	dstDir, err := state.ContainerDir(newID)
	if err != nil {
		return err
	}

	if _, err := os.Stat(srcDir); err != nil {
		return fmt.Errorf("snapshot: source container %q not found: %w", sourceID, err)
	}
	if _, err := os.Stat(dstDir); err == nil {
		return fmt.Errorf("snapshot: target container %q already exists", newID)
	}

	// Atomically reserve destination directory
	if err := os.Mkdir(dstDir, 0755); err != nil {
		return fmt.Errorf("snapshot: failed to create target directory %q: %w", dstDir, err)
	}

	cloneOk, refRegistered := false, false
	defer func() {
		if !cloneOk && os.RemoveAll(dstDir) == nil && refRegistered {
			unregisterCloneRef(sourceID, newID)
		}
	}()

	// 1. Branch storage layer via Copy-on-Write
	srcOverlay := filepath.Join(srcDir, "overlay.qcow2")
	dstOverlay := filepath.Join(dstDir, "overlay.qcow2")
	srcRootfs := filepath.Join(srcDir, "rootfs.img")

	storageBranched := false
	if _, err := os.Stat(srcOverlay); err == nil {
		// Create a new overlay with srcOverlay as its backing image (zero-copy instant branch)
		if err := cow.CreateOverlay(context.Background(), srcOverlay, dstOverlay); err != nil {
			// Fallback: copy overlay file directly
			if err := copyFile(context.Background(), srcOverlay, dstOverlay); err != nil {
				return fmt.Errorf("snapshot: failed to clone overlay: %w", err)
			}
		}
		storageBranched = true
	} else if _, err := os.Stat(srcRootfs); err == nil {
		// Base rootfs exists; create an overlay backed by the base rootfs
		if err := cow.CreateOverlay(context.Background(), srcRootfs, dstOverlay); err != nil {
			// Fallback: copy rootfs
			if err := copyFile(context.Background(), srcRootfs, filepath.Join(dstDir, "rootfs.img")); err != nil {
				return fmt.Errorf("snapshot: failed to clone rootfs: %w", err)
			}
		}
		storageBranched = true
	}
	if storageBranched {
		// Both branches above leave the clone's backing chain reaching into
		// srcDir: CreateOverlay records an ABSOLUTE backing path there, and
		// copyFile byte-copies the source's own backing reference. Record the
		// parent link so deleting the source container is vetoed while this
		// clone lives (RemoveContainer).
		if err := registerCloneRef(sourceID, newID); err != nil {
			return fmt.Errorf("snapshot: register clone reference: %w", err)
		}
		refRegistered = true
		if err := os.WriteFile(filepath.Join(dstDir, cloneParentFile), []byte(sourceID), 0644); err != nil {
			return fmt.Errorf("snapshot: record clone parent: %w", err)
		}
	}

	// 2. Clone and derive task state
	st, err := state.LoadState(sourceID)
	if err := checkTaskTenant(st, tenant); err != nil {
		return err
	}
	if err != nil {
		// If source state is missing, create a minimal initial state
		st = &state.ContainerState{
			ID:     sourceID,
			Name:   sourceID,
			Status: state.StatusReady,
		}
	}

	now := time.Now().UTC()
	newState := &state.ContainerState{
		ID:          newID,
		Name:        newID,
		Tenant:      st.Tenant,
		Caller:      st.Caller,
		Status:      state.StatusReady,
		PID:         0,
		StartedAt:   now,
		SpecFP:      st.SpecFP,
		IdleTimeout: st.IdleTimeout,
		AutoResume:  st.AutoResume,
		Transitions: []state.Transition{
			{
				From:   state.StatusPending,
				To:     state.StatusReady,
				Actor:  state.ActorSystem,
				Reason: fmt.Sprintf("instant clone from %s", sourceID),
				At:     now,
			},
		},
	}

	if err := state.SaveState(newID, newState); err != nil {
		return fmt.Errorf("snapshot: failed to persist cloned state: %w", err)
	}

	cloneOk = true
	return nil
}
