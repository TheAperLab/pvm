package vhost

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"uml-container/internal/state"
)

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
