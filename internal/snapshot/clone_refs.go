package snapshot

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/state"
)

// Serialize backing changes across the API and CLI, which can share a state root.
func lockCloneFiles(ctx context.Context) (func(), error) {
	lock, err := os.OpenFile(filepath.Join(state.Root(), ".clone.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = lock.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = lock.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = lock.Close()
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

// Clone→parent reference tracking.
//
// An instant clone's overlay records an ABSOLUTE backing path into the
// source container's directory (cow.CreateOverlay resolves the backing to
// absolute before writing it into the qcow2 header), and the copyFile
// fallback byte-copies that same reference. Removing the source container
// directory would therefore break every clone's backing chain. These
// helpers record the dependency so deletion can be vetoed while clones
// still branch from a container, and unrecord it when a clone goes away.

const (
	// cloneRefsDir lives inside the PARENT's container dir; each file named
	// <clone-id> marks one live clone whose backing chain reaches into this
	// directory.
	cloneRefsDir = ".clones"
	// cloneParentFile lives inside the CLONE's dir and names the parent it
	// branches from, so deleting the clone can drop its marker from the
	// parent's cloneRefsDir.
	cloneParentFile = "clone-of"
)

// ErrHasClones reports that a container's disk files are the live backing
// of one or more instant clones; deleting the container would corrupt the
// clones' backing chains.
var ErrHasClones = errors.New("snapshot: container is branched-from by live clones")

// registerCloneRef records that newID's storage branches from sourceID's.
// Must only be called after the clone's storage was actually created —
// a marker without a real backing dependency would veto the parent's
// deletion forever.
func registerCloneRef(sourceID, newID string) error {
	srcDir, err := state.ContainerDir(sourceID)
	if err != nil {
		return err
	}
	refs := filepath.Join(srcDir, cloneRefsDir)
	if err := os.MkdirAll(refs, 0755); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(refs, newID), nil, 0644)
}

// unregisterCloneRef best-effort removes newID's marker from sourceID.
// Best-effort on purpose: a stale marker only delays the parent's deletion
// until manually cleaned, whereas failing hard here could block the clone's
// own cleanup path.
func unregisterCloneRef(sourceID, newID string) {
	srcDir, err := state.ContainerDir(sourceID)
	if err != nil {
		return
	}
	_ = os.Remove(filepath.Join(srcDir, cloneRefsDir, newID))
}

// ClonesOf returns the ids of containers whose storage branches from id's.
// A container with no cloneRefsDir (never cloned from) yields nil, nil.
func ClonesOf(id string) ([]string, error) {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(dir, cloneRefsDir))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, ent := range entries {
		if ent.IsDir() || !validContainerID.MatchString(ent.Name()) {
			continue
		}
		out = append(out, ent.Name())
	}
	return out, nil
}

func cloneParent(dir, id string) string {
	data, err := os.ReadFile(filepath.Join(dir, cloneParentFile))
	if err == nil {
		if parent := strings.TrimSpace(string(data)); parent != id && validContainerID.MatchString(parent) {
			return parent
		}
	}
	return ""
}

// CheckDelete checks for dependent clones without releasing any backing reference.
func CheckDelete(id string) error {
	clones, err := ClonesOf(id)
	if err != nil {
		// Fail closed like the cow engine's reference scan: an unreadable
		// refs dir must not degrade into deleting a live backing parent.
		return fmt.Errorf("snapshot: scan clones of %q: %w", id, err)
	}
	if len(clones) > 0 {
		return fmt.Errorf("%w: %q <- [%s] (delete the clones first)", ErrHasClones, id, strings.Join(clones, ", "))
	}
	return nil
}

// RemoveContainer keeps the backing reference until the clone is removed.
func RemoveContainer(ctx context.Context, id string) error {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return err
	}
	return WithSnapshotFiles(ctx, func() error {
		unlock, err := lockCloneFiles(ctx)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		defer unlock()
		if err := CheckDelete(id); err != nil {
			return err
		}
		parent := cloneParent(dir, id)
		if err := os.RemoveAll(dir); err != nil {
			return err
		}
		if parent != "" {
			unregisterCloneRef(parent, id)
		}
		return nil
	})
}

// ReplaceRootfs publishes a staged expansion only while the old disk is unreferenced.
func ReplaceRootfs(ctx context.Context, id, staged string) error {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return err
	}
	return WithSnapshotFiles(ctx, func() error {
		unlock, err := lockCloneFiles(ctx)
		if err != nil {
			return err
		}
		defer unlock()
		if err := CheckDelete(id); err != nil {
			return err
		}
		return os.Rename(staged, filepath.Join(dir, "rootfs.img"))
	})
}
