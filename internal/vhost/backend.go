// Package vhost wires up virtio devices to UML via the vhost-user protocol.
//
// The default backend is the in-process Go vhost-user-blk server
// (internal/vhost/vu) backed by the pure-Go qcow2/raw storage
// (internal/cow) — no qemu-storage-daemon subprocess needed. Setting
// PVM_VHOST_BACKEND=qemu falls back to launching qemu-storage-daemon as a
// subprocess (escape hatch for A/B debugging against the reference).
//
// UML connects via virtio_uml.device=<socket>:<virtio_id>.
package vhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/cow"
	"uml-container/internal/state"
	"uml-container/internal/vhost/vu"
)

// Virtio device IDs as defined in the kernel's virtio_ids.h. Used by the UML
// virtio_uml driver command line: virtio_uml.device=<socket>:<virtio_id>.
const (
	VirtioIDBlock = 2
)

// StartBlk starts a vhost-user-blk backend for imagePath (raw or qcow2,
// sniffed by content) serving on a unix socket under the container's state
// dir. The returned closer tears the backend down (server or subprocess);
// callers must also remove the socket path.
func StartBlk(containerID string, imagePath string) (string, io.Closer, error) {
	return startBlkMode(containerID, imagePath, false)
}

// StartBlkReadOnly starts a READ-ONLY vhost-user-blk backend: the device
// advertises VIRTIO_BLK_F_RO and rejects guest writes, and the underlying
// image is opened O_RDONLY. Used by ephemeral (non-persistent) sandboxes,
// which serve the base image directly instead of a writable CoW overlay.
func StartBlkReadOnly(containerID string, imagePath string) (string, io.Closer, error) {
	return startBlkMode(containerID, imagePath, true)
}

// startBlkMode dispatches to the configured backend (pure-Go default,
// PVM_VHOST_BACKEND=qemu fallback) with the requested write mode.
func startBlkMode(containerID string, imagePath string, readOnly bool) (string, io.Closer, error) {
	if os.Getenv("PVM_VHOST_BACKEND") == "qemu" {
		return startQemuDaemon(containerID, imagePath, readOnly)
	}
	return startGoServer(containerID, imagePath, readOnly)
}

// startGoServer runs the pure-Go vhost-user-blk server in-process.
func startGoServer(containerID string, imagePath string, readOnly bool) (string, io.Closer, error) {
	socketPath, err := prepareSocket(containerID)
	if err != nil {
		return "", nil, err
	}
	var be cow.WritableBackend
	var writable *snapshotBackend
	if readOnly {
		be, err = cow.OpenReadOnly(imagePath)
	} else {
		be, err = cow.OpenWritable(imagePath)
		if err == nil {
			writable = &snapshotBackend{WritableBackend: be}
			be = writable
		}
	}
	if err != nil {
		return "", nil, fmt.Errorf("vhost: open image: %w", err)
	}
	dev, err := vu.NewBlkDev(be, readOnly)
	if err != nil {
		be.Close()
		return "", nil, fmt.Errorf("vhost: blk device: %w", err)
	}
	var gate *os.File
	var closeSnapshots func()
	if !readOnly {
		gate, err = openDiskGate(containerID)
		if err != nil {
			be.Close()
			return "", nil, fmt.Errorf("vhost: open disk gate: %w", err)
		}
		closeSnapshots, err = serveDiskSnapshots(filepath.Dir(socketPath), writable)
		if err != nil {
			_ = gate.Close()
			be.Close()
			return "", nil, fmt.Errorf("vhost: serve disk snapshots: %w", err)
		}
		dev.SetBatchLock(func() (func(), error) {
			if err := flockDisk(gate, syscall.LOCK_SH); err != nil {
				return nil, err
			}
			return func() { _ = flockDisk(gate, syscall.LOCK_UN) }, nil
		})
	}
	srv, err := vu.Serve(socketPath, dev)
	if err != nil {
		if gate != nil {
			closeSnapshots()
			_ = gate.Close()
		}
		be.Close()
		return "", nil, fmt.Errorf("vhost: serve: %w", err)
	}
	return socketPath, &goBackend{srv: srv, be: be, gate: gate, closeSnapshots: closeSnapshots}, nil
}

type goBackend struct {
	srv            *vu.Server
	be             cow.WritableBackend
	gate           *os.File
	closeSnapshots func()
}

func (g *goBackend) Close() error {
	if g.closeSnapshots != nil {
		g.closeSnapshots()
	}
	err := g.srv.Close()
	if berr := g.be.Close(); err == nil {
		err = berr
	}
	if g.gate != nil {
		err = errors.Join(err, g.gate.Close())
	}
	return err
}

// SupportsLiveSnapshot reports whether the writable backend coordinates with
// snapshot readers in another process.
func SupportsLiveSnapshot(backend io.Closer) bool {
	g, ok := backend.(*goBackend)
	return ok && g.closeSnapshots != nil
}

// QuiesceDisk waits for the current request batch and excludes further I/O
// until the caller releases the gate. The caller must verify the live
// backend supports this protocol before acquiring it.
func QuiesceDisk(ctx context.Context, taskID string) (func(), error) {
	gate, err := openDiskGate(taskID)
	if err != nil {
		return nil, err
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			_ = gate.Close()
			return nil, err
		}
		err := flockDisk(gate, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = gate.Close() }, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = gate.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
		case <-tick.C:
		}
	}
}

func openDiskGate(taskID string) (*os.File, error) {
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return nil, err
	}
	return os.OpenFile(filepath.Join(dir, ".vhost-disk.lock"), os.O_RDWR|os.O_CREATE, 0o600)
}

func flockDisk(file *os.File, operation int) error {
	for {
		if err := syscall.Flock(int(file.Fd()), operation); err != syscall.EINTR {
			return err
		}
	}
}

// prepareSocket creates the container state dir and returns the socket path.
func prepareSocket(containerID string) (string, error) {
	dir, err := state.ContainerDir(containerID)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", fmt.Errorf("failed to create dir: %v", err)
	}
	// MkdirAll leaves an existing dir's mode untouched; tighten it so the
	// vhost-user socket never lives in a world-readable directory. The
	// backend runs as root, so no compatibility concern.
	if err := os.Chmod(dir, 0700); err != nil {
		return "", fmt.Errorf("failed to tighten state dir %s: %v", dir, err)
	}
	return filepath.Join(dir, "vhost-blk.sock"), nil
}

// qemuDaemon adapts a qemu-storage-daemon subprocess to io.Closer.
type qemuDaemon struct {
	cmd *exec.Cmd
}

func (q *qemuDaemon) Close() error {
	if q.cmd.Process == nil {
		return nil
	}
	_ = q.cmd.Process.Kill()
	_ = q.cmd.Wait()
	return nil
}

// startQemuDaemon launches qemu-storage-daemon as a subprocess serving a
// vhost-user-blk socket (reference backend; requires qemu installed).
// readOnly switches the export to writable=off.
func startQemuDaemon(containerID string, imagePath string, readOnly bool) (string, io.Closer, error) {
	socketPath, err := prepareSocket(containerID)
	if err != nil {
		return "", nil, err
	}
	if err := os.Remove(socketPath); err != nil && !os.IsNotExist(err) {
		return "", nil, fmt.Errorf("failed to remove socket: %v", err)
	}

	formatDriver := "raw"
	if filepath.Ext(imagePath) == ".qcow2" {
		formatDriver = "qcow2"
	}

	// imagePath is interpolated directly into qemu-storage-daemon args; a comma
	// would inject a new option, so reject it before exec.
	if strings.Contains(imagePath, ",") {
		return "", nil, fmt.Errorf("invalid imagePath: cannot contain comma")
	}

	aioMode := "threads"
	if supportsIoUring() {
		aioMode = "io_uring"
	}

	writable := "on"
	if readOnly {
		writable = "off"
	}

	cmd := exec.Command("qemu-storage-daemon",
		"--blockdev", fmt.Sprintf("driver=file,node-name=disk0,filename=%s,aio=%s", imagePath, aioMode),
		"--blockdev", fmt.Sprintf("driver=%s,node-name=format0,file=disk0", formatDriver),
		"--export", fmt.Sprintf("type=vhost-user-blk,id=export0,node-name=format0,addr.type=unix,addr.path=%s,writable=%s", socketPath, writable),
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}

	if err := cmd.Start(); err != nil {
		return "", nil, fmt.Errorf("failed to start qemu-storage-daemon: %v", err)
	}

	// Wait for socket to be created (the daemon takes a moment to set up the
	// export). Bail early if the daemon dies before publishing the socket.
	found := false
	for i := 0; i < 10; i++ {
		if _, err := os.Stat(socketPath); err == nil {
			found = true
			break
		}
		if cmd.Process != nil {
			if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
				break // process dead
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	if !found {
		if cmd.Process != nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
		return "", nil, fmt.Errorf("timeout waiting for socket to be created: %s", socketPath)
	}

	return socketPath, &qemuDaemon{cmd: cmd}, nil
}

// supportsIoUring reports whether the installed qemu-img advertises io_uring
// support, so the qemu fallback can pick the faster AIO backend when present.
func supportsIoUring() bool {
	out, _ := exec.Command("qemu-img", "--help").CombinedOutput()
	return strings.Contains(string(out), "io_uring")
}
