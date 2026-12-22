package snapshot

// criu.go adds memory-state capture to snapshots (bucket-5 "内存快照").
//
// UML is a normal host process, so CRIU can checkpoint it wholesale: the
// dump lands next to the disk snapshot and restore revives the exact guest
// execution state (open FDs, memory, processes) — not just the filesystem.
//
// Degradation is explicit and auditable: without a CRIU binary (or on
// failure), CreateEventSnapshot records memory_state="degraded" and the
// snapshot still captures disk + FSM state. A restore from a degraded
// snapshot boots fresh from disk; callers must be able to tell the
// difference (EventSnapshot.MemoryState).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// MemoryState classifies what a snapshot captured.
type MemoryState string

const (
	MemoryFull       MemoryState = "full"     // CRIU dump succeeded
	MemoryDegraded   MemoryState = "degraded" // no CRIU / dump failed: disk-only
	MemoryNotAttempt MemoryState = "n/a"      // no running process to dump
)

// ErrCRIUUnavailable marks the graceful no-CRIU path.
var ErrCRIUUnavailable = fmt.Errorf("snapshot: criu binary not available")

// CRIUBin resolves the criu binary (PVM_CRIU_BIN override, then PATH).
// An override that cannot actually run counts as "unavailable": the
// explicit-overridability is also what lets tests isolate a server from
// a host-installed criu by pointing at a nonexistent path.
func CRIUBin() string {
	if v := os.Getenv("PVM_CRIU_BIN"); v != "" {
		if p, err := exec.LookPath(v); err == nil {
			return p
		}
		return ""
	}
	if p, err := exec.LookPath("criu"); err == nil {
		return p
	}
	return ""
}

// DumpMemoryArgs builds the criu dump argv (pure — unit-tested without
// a criu binary). prevImagesDir enables INCREMENTAL snapshots: with
// --track-mem the kernel marks dirtied pages and --prev-images-dir makes
// the dump write ONLY pages changed since that parent image set. The
// path must be RELATIVE to dir so a later restore can walk the chain.
func DumpMemoryArgs(pid int, dir, prevImagesDir string, leaveRunning bool) []string {
	args := []string{"dump", "--tree", fmt.Sprint(pid), "--images-dir", dir, "--shell-job"}
	if prevImagesDir != "" {
		args = append(args, "--track-mem", "--prev-images-dir", prevImagesDir)
	}
	if leaveRunning {
		args = append(args, "--leave-running")
	}
	return args
}

// DumpMemory checkpoints pid into dir (criu images). With leaveRunning the
// guest keeps executing (checkpoint-and-continue); otherwise it is stopped
// (checkpoint-and-stop, the pause path).
func DumpMemory(pid int, dir string, leaveRunning bool) error {
	return DumpMemoryExt(pid, dir, "", leaveRunning)
}

// DumpMemoryExt is DumpMemory with an optional incremental parent image
// set (see DumpMemoryArgs).
func DumpMemoryExt(pid int, dir, prevImagesDir string, leaveRunning bool) error {
	return runMemoryDump(pid, dir, prevImagesDir, leaveRunning, prevImagesDir != "", false)
}

// DumpMemoryStopped writes a complete checkpoint and leaves its process tree
// stopped so the controller can publish pause state before terminating it.
func DumpMemoryStopped(pid int, dir string) error {
	return runMemoryDump(pid, dir, "", false, false, true)
}

func runMemoryDump(pid int, dir, prevImagesDir string, leaveRunning, trackMemory, leaveStopped bool) error {
	return runMemoryDumpContext(context.Background(), pid, dir, prevImagesDir, leaveRunning, trackMemory, leaveStopped)
}

func runMemoryDumpContext(ctx context.Context, pid int, dir, prevImagesDir string, leaveRunning, trackMemory, leaveStopped bool) error {
	bin := CRIUBin()
	if bin == "" {
		return ErrCRIUUnavailable
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	args := DumpMemoryArgs(pid, dir, prevImagesDir, leaveRunning)
	if trackMemory && prevImagesDir == "" {
		args = append(args, "--track-mem")
	}
	if leaveStopped {
		args = append(args, "--leave-stopped", "--manage-cgroups")
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("snapshot: criu dump: %v: %s", err, lastN(string(out), 400))
	}
	return nil
}

// RestoreMemory revives a dumped process tree from dir and returns the
// HOST pid of the restored root process (criu --pidfile). A missing or
// unusable pidfile is an error: callers must never guess the pid (a
// wrong guess would make the next deep pause checkpoint an innocent
// victim or refuse forever).
func RestoreMemory(dir string) (int, error) {
	return RestoreMemoryWithWorker(dir, nil)
}

// RestoreMemoryWithWorker records a worker identity before allowing it to run CRIU.
func RestoreMemoryWithWorker(dir string, record func(int) error) (int, error) {
	bin := CRIUBin()
	if bin == "" {
		return 0, ErrCRIUUnavailable
	}
	pidFile := filepath.Join(dir, "restore.pid")
	if err := os.Remove(pidFile); err != nil && !os.IsNotExist(err) {
		return 0, err
	}
	args := []string{"restore", "--restore-detached", "--manage-cgroups", "--images-dir", dir, "--shell-job", "--pidfile", pidFile}
	cmd := exec.Command(bin, args...)
	var release *os.File
	if record != nil {
		reader, writer, err := os.Pipe()
		if err != nil {
			return 0, err
		}
		defer reader.Close()
		defer writer.Close()
		// EOF before release, including when the parent exits, aborts the launch.
		cmd = exec.Command("/bin/sh", append([]string{
			"-c", `IFS= read -r ready <&3 && [ "$ready" = ready ] || exit 1; exec 3<&-; exec "$@"`, "criu-gate", bin,
		}, args...)...)
		cmd.ExtraFiles = []*os.File{reader}
		release = writer
	}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("snapshot: start criu restore: %w", err)
	}
	if record != nil {
		if err := record(cmd.Process.Pid); err != nil {
			_ = cmd.Process.Kill()
			return 0, errors.Join(err, cmd.Wait())
		}
		if _, err := release.WriteString("ready\n"); err != nil {
			_ = cmd.Process.Kill()
			return 0, errors.Join(err, cmd.Wait())
		}
		_ = release.Close()
	}
	if err := cmd.Wait(); err != nil {
		return 0, fmt.Errorf("snapshot: criu restore: %w: %s", err, lastN(output.String(), 400))
	}
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		return 0, fmt.Errorf("snapshot: criu restore pidfile unreadable: %w", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("snapshot: criu restore pidfile has no usable pid (%q)", strings.TrimSpace(string(raw)))
	}
	return pid, nil
}

type checkpointRuntime struct {
	Architecture string `json:"architecture"`
	Kernel       string `json:"kernel"`
	CRIU         string `json:"criu"`
}

func currentCheckpointRuntime() (checkpointRuntime, error) {
	bin := CRIUBin()
	if bin == "" {
		return checkpointRuntime{}, ErrCRIUUnavailable
	}
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return checkpointRuntime{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	version, err := exec.CommandContext(ctx, bin, "--version").Output()
	if err != nil {
		return checkpointRuntime{}, fmt.Errorf("snapshot: determine CRIU version: %w", err)
	}
	return checkpointRuntime{Architecture: runtime.GOARCH, Kernel: strings.TrimSpace(string(kernel)), CRIU: strings.TrimSpace(string(version))}, nil
}

// RecordCheckpointRuntime pins the host-side restore ABI of a deep pause.
func RecordCheckpointRuntime(dir string) error {
	current, err := currentCheckpointRuntime()
	if err != nil {
		return err
	}
	data, err := json.Marshal(current)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "pvm-runtime.json"), data, 0o600)
}

// CheckCheckpointRuntime accepts older memory images without a runtime record.
func CheckCheckpointRuntime(dir string) error {
	data, err := os.ReadFile(filepath.Join(dir, "pvm-runtime.json"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved checkpointRuntime
	if err := json.Unmarshal(data, &saved); err != nil {
		return fmt.Errorf("snapshot: invalid checkpoint runtime record: %w", err)
	}
	current, err := currentCheckpointRuntime()
	if err != nil {
		return err
	}
	if saved != current {
		return fmt.Errorf("snapshot: checkpoint requires %s kernel %s and %s", saved.Architecture, saved.Kernel, saved.CRIU)
	}
	return nil
}

// MemoryImagesDir is where DumpMemory writes inside a snapshot dir.
func MemoryImagesDir(snapDir string) string { return filepath.Join(snapDir, "criu") }

// copyMeta clones a caller's metadata map before the snapshot layer adds
// its own keys (memory_state et al.) — CreateEventSnapshot must never
// mutate a map it does not own.
func copyMeta(m map[string]string) map[string]string {
	out := make(map[string]string, len(m)+2)
	for k, v := range m {
		out[k] = v
	}
	return out
}

func lastN(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}
