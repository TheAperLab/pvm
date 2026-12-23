package vhost

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"uml-container/internal/cow"
	"uml-container/internal/state"
)

type spaceLimitedDisk struct {
	cow.WritableBackend
	scratch *os.File
}

func (d *spaceLimitedDisk) WriteAt(p []byte, off int64) (int, error) {
	if _, err := d.scratch.Stat(); err == nil {
		n, err := d.WritableBackend.WriteAt(p[:1], off)
		if err != nil {
			return n, err
		}
		return n, syscall.ENOSPC
	}
	return d.WritableBackend.WriteAt(p, off)
}

func TestGuestWriteReclaimsSnapshotSpaceBeforeRetry(t *testing.T) {
	dir := t.TempDir()
	img := filepath.Join(dir, "base.img")
	if err := os.WriteFile(img, make([]byte, 4096), 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := cow.OpenWritable(img)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	scratch, err := os.CreateTemp(dir, "snapshot-*")
	if err != nil {
		t.Fatal(err)
	}
	defer scratch.Close()
	view := &diskView{f: scratch, saved: make(map[int64]struct{})}
	b := &snapshotBackend{WritableBackend: &spaceLimitedDisk{WritableBackend: raw, scratch: scratch}, view: view}
	payload := []byte("guest write survives")
	if n, err := b.WriteAt(payload, 0); err != nil || n != len(payload) {
		t.Fatalf("guest write after scratch contention: %d, %v", n, err)
	}
	got := make([]byte, len(payload))
	if _, err := b.ReadAt(got, 0); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("retry wrote %q: %v", got, err)
	}
	if !errors.Is(view.err, syscall.ENOSPC) {
		t.Fatalf("snapshot did not abort on space contention: %v", view.err)
	}
}

func TestDiskSnapshotRetainsUnsentBlocksAfterGateRelease(t *testing.T) {
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "")
	img := filepath.Join(t.TempDir(), "base.img")
	original := bytes.Repeat([]byte{0x41}, 4<<20)
	if err := os.WriteFile(img, original, 0o600); err != nil {
		t.Fatal(err)
	}
	_, backend, err := StartBlk("task", img)
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	dir, err := state.ContainerDir("task")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o711); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, snapshotSocket))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("capture socket is not owner-only: %v, %v", info, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release, err := QuiesceDisk(ctx, "task")
	if err != nil {
		t.Fatal(err)
	}
	view, size, err := OpenDiskSnapshot(ctx, "task")
	release()
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	g := backend.(*goBackend)
	if err := flockDisk(g.gate, syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		t.Fatalf("guest could not acquire the gate during capture: %v", err)
	}
	// Overwrite an unread chunk twice, including a write spanning its boundary.
	off := int64(len(original) - snapshotChunk - 1)
	for _, p := range [][]byte{[]byte("changed"), []byte("rewritten")} {
		if _, err := g.be.WriteAt(p, off); err != nil {
			t.Fatal(err)
		}
	}
	if err := flockDisk(g.gate, syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(view)
	if err != nil || size != int64(len(original)) || !bytes.Equal(got, original) {
		t.Fatalf("snapshot changed during guest writes: received %d/%d bytes, error %v", len(got), size, err)
	}
	live := make([]byte, len("rewritten"))
	if _, err := g.be.ReadAt(live, off); err != nil || string(live) != "rewritten" {
		t.Fatalf("live disk contains %q: %v", live, err)
	}
}

func TestQuiesceDiskWaitsForWriter(t *testing.T) {
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "")
	img := filepath.Join(t.TempDir(), "base.img")
	if err := os.WriteFile(img, make([]byte, 512), 0o600); err != nil {
		t.Fatal(err)
	}
	_, backend, err := StartBlk("task", img)
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	if !SupportsLiveSnapshot(backend) {
		t.Fatal("Go backend did not advertise the I/O barrier")
	}
	writer := backend.(*goBackend).gate
	if err := flockDisk(writer, syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if release, err := QuiesceDisk(ctx, "task"); !errors.Is(err, context.DeadlineExceeded) {
		if release != nil {
			release()
		}
		t.Fatalf("snapshot with an in-flight batch returned %v", err)
	}
	if err := flockDisk(writer, syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	release, err := QuiesceDisk(ctx, "task")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := flockDisk(writer, syscall.LOCK_SH|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("writer acquired disk during snapshot: %v", err)
	}
}

func useTempState(t *testing.T) {
	t.Helper()
	root := t.TempDir()
	orig := state.Root()
	state.SetRoot(root)
	t.Cleanup(func() { state.SetRoot(orig) })
}

// TestStartBlk_GoBackend: the default (pure-Go) backend serves a socket
// immediately and needs no external daemon.
func TestStartBlk_GoBackend(t *testing.T) {
	useTempState(t)
	dir := t.TempDir()
	img := filepath.Join(dir, "base.img")
	if err := os.WriteFile(img, make([]byte, 1<<20), 0644); err != nil {
		t.Fatalf("write image: %v", err)
	}
	t.Setenv("PVM_VHOST_BACKEND", "")
	sock, closer, err := StartBlk("c-go", img)
	if err != nil {
		t.Fatalf("StartBlk: %v", err)
	}
	defer closer.Close()
	defer os.Remove(sock)
	if _, err := os.Stat(sock); err != nil {
		t.Fatalf("socket not published: %v", err)
	}
}

// TestStartBlk_GoBackendBadImage: a missing image fails before serving.
func TestStartBlk_GoBackendBadImage(t *testing.T) {
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "")
	// Guaranteed-nonexistent image path under the test's temp dir.
	_, _, err := StartBlk("c-go-bad", filepath.Join(t.TempDir(), "missing.img"))
	if err == nil {
		t.Fatal("expected error for missing image")
	}
}

// TestStartBlk_QemuRejectsCommaInPath: imagePath is interpolated into
// qemu-storage-daemon args; a comma would inject a new option.
func TestStartBlk_QemuRejectsCommaInPath(t *testing.T) {
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "qemu")
	_, _, err := StartBlk("c-comma", "/tmp/a,b.img")
	if err == nil {
		t.Fatal("expected error for comma in imagePath, got nil")
	}
	if !strings.Contains(err.Error(), "comma") {
		t.Errorf("error should mention comma, got: %v", err)
	}
}

// TestStartBlk_QemuDaemonMissing exercises the qemu fallback's failure path.
func TestStartBlk_QemuDaemonMissing(t *testing.T) {
	if _, err := exec.LookPath("qemu-storage-daemon"); err != nil {
		t.Skip("qemu-storage-daemon not on PATH")
	}
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "qemu")
	_, _, err := StartBlk("c-nodaemon", "/tmp/nope.img")
	if err == nil {
		t.Fatal("expected error when qemu-storage-daemon fails to start, got nil")
	}
}

// TestStartBlk_PrepareStateDir: even when the backend can't start, the
// container dir must be created (prepareSocket before opening the image).
func TestStartBlk_PrepareStateDir(t *testing.T) {
	root := t.TempDir()
	orig := state.Root()
	state.SetRoot(root)
	defer func() { state.SetRoot(orig) }()

	_, _, _ = StartBlk("c-prep", "/tmp/nope.img")
	dir := filepath.Join(root, "c-prep")
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Errorf("container dir %s was not prepared: %v", dir, err)
	}
}

// TestStartBlkReadOnly_GoBackend: the read-only variant serves a socket and
// opens the image through the read-only backend (O_RDONLY fd + write-rejecting
// wrapper). The socket lifecycle matches StartBlk.
func TestStartBlkReadOnly_GoBackend(t *testing.T) {
	useTempState(t)
	dir := t.TempDir()
	img := filepath.Join(dir, "base.img")
	if err := os.WriteFile(img, make([]byte, 1<<20), 0644); err != nil {
		t.Fatalf("write image: %v", err)
	}
	t.Setenv("PVM_VHOST_BACKEND", "")
	sock, closer, err := StartBlkReadOnly("c-ro", img)
	if err != nil {
		t.Fatalf("StartBlkReadOnly: %v", err)
	}
	defer closer.Close()
	defer os.Remove(sock)
	if _, err := os.Stat(sock); err != nil {
		t.Fatalf("socket not published: %v", err)
	}
}

// TestStartBlkReadOnly_BadImage: a missing image fails before serving.
func TestStartBlkReadOnly_BadImage(t *testing.T) {
	useTempState(t)
	t.Setenv("PVM_VHOST_BACKEND", "")
	_, _, err := StartBlkReadOnly("c-ro-bad", filepath.Join(t.TempDir(), "missing.img"))
	if err == nil {
		t.Fatal("expected error for missing image")
	}
}
