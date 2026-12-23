package state

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// ClaimRuntime excludes other launches and disk restores until cleanup ends.
// Keep the lock outside the task directory so removing it cannot split the lock.
func ClaimRuntime(id string) (func(), error) {
	dir, err := ContainerDir(id)
	if err != nil {
		return nil, err
	}
	locks := filepath.Join(filepath.Dir(dir), ".runtime-locks")
	if err := os.MkdirAll(locks, 0o700); err != nil {
		return nil, err
	}
	return tryFileLock(filepath.Join(locks, id))
}

// LockLifecycle serializes changes to the task's freeze and restore state.
func LockLifecycle(id string) (func(), error) {
	dir, err := ContainerDir(id)
	if err != nil {
		return nil, err
	}
	return tryFileLock(filepath.Join(dir, ".resume.lock"))
}

// WaitLifecycle waits for another lifecycle operation without changing the
// fail-fast behavior of LockLifecycle.
func WaitLifecycle(ctx context.Context, id string) (func(), error) {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		unlock, err := LockLifecycle(id)
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return unlock, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

func tryFileLock(path string) (func(), error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return func() { _ = file.Close() }, nil
}
