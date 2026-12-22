package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/cgroup"
	"uml-container/internal/cow"
	"uml-container/internal/fsjson"
	"uml-container/internal/image"
	"uml-container/internal/state"
	"uml-container/internal/vhost"

	"golang.org/x/sys/unix"
)

// EventSnapshot represents a point-in-time snapshot linked to a specific event
// and its cryptographic audit hash chain entry.
type EventSnapshot struct {
	ID           string            `json:"id"`
	TaskID       string            `json:"task_id"`
	EventID      string            `json:"event_id"`
	AuditHash    string            `json:"audit_hash,omitempty"`
	StateStatus  string            `json:"state_status,omitempty"`
	DiskOverlay  string            `json:"disk_overlay,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	ExpiresAt    *time.Time        `json:"expires_at,omitempty"`
	MemoryParent string            `json:"memory_parent,omitempty"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

type snapshotLock chan struct{}

func (lock snapshotLock) Lock()   { lock <- struct{}{} }
func (lock snapshotLock) Unlock() { <-lock }

var eventSnapshotMu = make(snapshotLock, 1)

// WithSnapshotFiles keeps a snapshot and its storage dependencies available
// while a consumer reads or materializes its data.
func WithSnapshotFiles(ctx context.Context, read func() error) error {
	unlock, err := lockSnapshotFiles(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	return read()
}

func lockSnapshotFiles(ctx context.Context) (func(), error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case eventSnapshotMu <- struct{}{}:
	}
	if err := ctx.Err(); err != nil {
		eventSnapshotMu.Unlock()
		return nil, err
	}
	unlock, err := lockCloneFiles(ctx)
	if err != nil {
		eventSnapshotMu.Unlock()
		return nil, err
	}
	return func() {
		unlock()
		eventSnapshotMu.Unlock()
	}, nil
}

// pidMatchesStart reports whether pid still names the process started at
// (approximately) want. It compares /proc/<pid>/stat's starttime against the
// recorded StartedAt: a reused PID belongs to a process born AFTER the task
// started, so a mismatch means the memory dump would capture a stranger.
func pidMatchesStart(pid int, want time.Time) bool {
	if want.IsZero() {
		return true // no recorded start time: cannot verify, keep legacy behavior
	}
	started := procStartTime(pid)
	if started.IsZero() {
		// /proc unreadable (non-Linux, already-dead pid): a dead pid cannot
		// be dumped anyway — let CRIU surface the real error.
		return true
	}
	// Clock skew between procfs starttime and our wall-clock StartedAt can
	// be a second or two; a reused PID is typically off by minutes/hours.
	return !started.After(want.Add(5 * time.Second))
}

// procStartTime returns the wall-clock start time of pid from /proc, or the
// zero time when it cannot be determined.
func procStartTime(pid int) time.Time {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return time.Time{}
	}
	// comm (field 2) may contain spaces inside parens; everything after the
	// LAST ')' is field 3 onward, and starttime is field 22 → index 19.
	i := bytes.LastIndexByte(raw, ')')
	if i < 0 || i+2 >= len(raw) {
		return time.Time{}
	}
	fields := strings.Fields(string(raw[i+2:]))
	if len(fields) < 20 {
		return time.Time{}
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return time.Time{}
	}
	boot := procBootTime()
	if boot.IsZero() {
		return time.Time{}
	}
	return boot.Add(time.Duration(ticks) * (time.Second / 100))
}

// procBootTime returns the system boot time from /proc/stat's btime line.
func procBootTime() time.Time {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return time.Time{}
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "btime ") {
			continue
		}
		sec, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "btime")), 10, 64)
		if err != nil {
			return time.Time{}
		}
		return time.Unix(sec, 0)
	}
	return time.Time{}
}

// pidfdOpen is swappable in tests to force the kill-by-pid fallback path.
var pidfdOpen = unix.PidfdOpen

// freezeHandle pins the guest process for the freeze/thaw window around a
// snapshot. Once pidMatchesStart has validated the recorded PID, a pidfd is
// opened for it: the fd keeps referencing that exact process even if the PID
// is later reused by an unrelated one, so neither the SIGSTOP nor the late
// deferred SIGCONT can ever hit a stranger. When pidfd_open is unavailable
// the handle falls back to signaling the bare PID (legacy behavior).
type freezeHandle struct {
	pid   int
	pidfd int // -1 when pidfd_open failed; signals then use the bare PID
}

// newFreezeHandle opens a pidfd for pid, or degrades to kill-by-pid.
func newFreezeHandle(pid int) *freezeHandle {
	fd, err := pidfdOpen(pid, 0)
	if err != nil {
		// Fallback: old kernels without pidfd_open (pre-5.3, ENOSYS) or a
		// seccomp sandbox blocking the syscall. Keep the legacy
		// kill-by-bare-PID path so snapshot behavior on such hosts is
		// unchanged (same TOCTOU exposure as before).
		return &freezeHandle{pid: pid, pidfd: -1}
	}
	return &freezeHandle{pid: pid, pidfd: fd}
}

// signal sends sig through the pidfd when available, else to the bare PID.
func (h *freezeHandle) signal(sig unix.Signal) error {
	if h.pidfd >= 0 {
		return unix.PidfdSendSignal(h.pidfd, sig, nil, 0)
	}
	return syscall.Kill(h.pid, sig)
}

// stop freezes the pinned process.
func (h *freezeHandle) stop() error { return h.signal(unix.SIGSTOP) }

// cont thaws the pinned process. Best-effort: if the guest already exited
// (and was reaped) since the freeze, the signal fails with ESRCH and is
// ignored — identical to the legacy unchecked syscall.Kill(SIGCONT).
func (h *freezeHandle) cont() {
	if h == nil {
		return
	}
	_ = h.signal(unix.SIGCONT)
}

// close releases the pinned pidfd.
func (h *freezeHandle) close() {
	if h == nil || h.pidfd < 0 {
		return
	}
	unix.Close(h.pidfd)
	h.pidfd = -1
}

func snapshotsDir(containerID string) (string, error) {
	dir, err := state.ContainerDir(containerID)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "snapshots"), nil
}

// SnapshotOptions selects what an event snapshot captures.
type SnapshotOptions struct {
	// FilesystemOnly skips the CRIU memory dump and captures only the
	// persisted state and the disk overlay. The guest is still frozen for
	// the overlay copy so the captured disk describes one instant; restoring
	// the snapshot boots a fresh guest over that disk.
	FilesystemOnly bool
	TTL            time.Duration
}

// CreateEventSnapshot creates an event-level snapshot for a task/container.
// It snapshots the container state and disk overlay/files into a designated
// snapshot directory and links it with the audit trail hash.
func CreateEventSnapshot(taskID, eventID, auditHash string, metadata map[string]string) (*EventSnapshot, error) {
	return CreateEventSnapshotWithOptions(taskID, eventID, auditHash, metadata, SnapshotOptions{})
}

// CreateEventSnapshotWithOptions is CreateEventSnapshot with an explicit
// capture mode (e.g. filesystem-only, no memory image).
func CreateEventSnapshotWithOptions(taskID, eventID, auditHash string, metadata map[string]string, opts SnapshotOptions) (_ *EventSnapshot, retErr error) {
	if !validContainerID.MatchString(taskID) {
		return nil, fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	if eventID == "" {
		eventID = "manual"
	}
	if opts.TTL < 0 || (opts.TTL > 0 && auditHash != "") {
		return nil, fmt.Errorf("snapshot: TTL must be nonnegative and is only supported for snapshots without an audit reference")
	}
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(dir); err != nil {
		return nil, fmt.Errorf("snapshot: container dir not found for %s: %w", taskID, err)
	}
	releaseRuntime, err := state.ClaimRuntime(taskID)
	runtimeBusy := errors.Is(err, syscall.EWOULDBLOCK)
	if err != nil && !runtimeBusy {
		return nil, err
	}
	if !runtimeBusy {
		defer releaseRuntime()
	}

	unlock, err := lockSnapshotFiles(context.Background())
	if err != nil {
		return nil, err
	}
	defer unlock()

	st, err := state.LoadState(taskID)
	if err != nil {
		return nil, fmt.Errorf("snapshot: load state for %s: %w", taskID, err)
	}
	if st.Status == state.StatusResuming {
		return nil, fmt.Errorf("%w: task is restoring", ErrSnapshotInUse)
	}
	if !runtimeBusy && !state.PIDIdentityOK(st) {
		if err := completeOverlayRestore(st); err != nil {
			return nil, fmt.Errorf("snapshot: finish pending overlay restore: %w", err)
		}
	}

	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(snapDir, 0755); err != nil {
		return nil, fmt.Errorf("snapshot: create snapshot dir: %w", err)
	}

	overlaySrc, activeVhost, err := taskOverlay(dir, st)
	if err != nil {
		return nil, err
	}
	vhostLive := activeVhost && state.PIDIdentityOK(st)
	if activeVhost && runtimeBusy && !vhostLive {
		return nil, fmt.Errorf("%w: task runtime is starting or cleaning up", ErrSnapshotInUse)
	}
	var thawVhost func() error
	var releaseIO func()
	if vhostLive {
		if !st.VhostDiskGate || st.Metadata[state.MetaPIDStart] == "" ||
			(st.Status != state.StatusRunning && st.Status != state.StatusSuspended) {
			return nil, fmt.Errorf("%w: live vhost backend cannot capture safely; stop the task first", ErrSnapshotInUse)
		}
		unlockLifecycle, err := state.LockLifecycle(taskID)
		if err != nil {
			return nil, fmt.Errorf("%w: lock task lifecycle: %v", ErrSnapshotInUse, err)
		}
		defer unlockLifecycle()
		defer func() {
			if releaseIO != nil {
				releaseIO()
			}
			if thawVhost != nil {
				if err := thawVhost(); err != nil {
					retErr = errors.Join(retErr, fmt.Errorf("snapshot: thaw vhost guest: %w", err))
				}
			}
		}()
		current, err := state.LoadState(taskID)
		if err != nil || current.PID != st.PID || current.Status != st.Status ||
			current.ActiveOverlay != st.ActiveOverlay || !state.PIDIdentityOK(st) {
			return nil, fmt.Errorf("%w: vhost runtime changed before snapshot", ErrSnapshotInUse)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if opts.FilesystemOnly || st.Status == state.StatusSuspended || CRIUBin() == "" {
			thawVhost, err = freezeVhostGuest(ctx, st)
			if err != nil {
				cancel()
				return nil, err
			}
		}
		releaseIO, err = vhost.QuiesceDisk(ctx, taskID)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("snapshot: quiesce vhost disk: %w", err)
		}
	}
	now := time.Now().UTC()
	snapID := fmt.Sprintf("snap-%s-%d", taskID, now.UnixNano())
	targetDir := filepath.Join(snapDir, snapID)
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return nil, fmt.Errorf("snapshot: create target snap dir: %w", err)
	}

	// 0. Memory state (CRIU): a Running guest with a live pid gets a
	// checkpoint-and-continue dump; without criu the snapshot proceeds with
	// memory_state=degraded — disk + FSM only, restore boots fresh.
	if metadata == nil {
		metadata = map[string]string{}
	} else {
		metadata = copyMeta(metadata)
	}
	// liveGuest is a Running task whose recorded PID still names the
	// original process — the only case worth freezing.
	liveGuest := st.PID > 0 && st.Status == state.StatusRunning
	if liveGuest && !vhostLive && !pidMatchesStart(st.PID, st.StartedAt) {
		// The recorded PID now names a DIFFERENT process (PID reuse after a
		// crash): dumping it would write a stranger's memory into this task's
		// snapshot, and freezing it would suspend an unrelated process. Skip
		// both instead of capturing the wrong process.
		liveGuest = false
		metadata["memory_state"] = string(MemoryNotAttempt)
		metadata["memory_error"] = fmt.Sprintf("pid %d does not match recorded start time (possible PID reuse)", st.PID)
	}
	dumpMemory := liveGuest && !opts.FilesystemOnly
	if opts.FilesystemOnly {
		// Explicit scope marker: consumers can tell a disk-only snapshot from
		// one whose memory dump merely degraded.
		metadata["snapshot_scope"] = "filesystem"
	}
	// Consistency barrier: freeze the guest for the captures so the CRIU
	// memory image and the disk overlay describe the same instant. A
	// filesystem-only snapshot skips memory but still freezes for the
	// overlay copy — a disk captured across a live write is not a
	// point-in-time image.
	frozen := false
	var freeze *freezeHandle
	if liveGuest && !vhostLive {
		// Pin the validated PID with a pidfd BEFORE signaling: see
		// freezeHandle. stop() failing (guest just died) leaves frozen=false
		// and no thaw is attempted, as before.
		freeze = newFreezeHandle(st.PID)
		if kerr := freeze.stop(); kerr == nil {
			frozen = true
		}
	}
	// Safety net for every early return below; normally cleared explicitly
	// once the overlay capture finishes.
	defer func() {
		if frozen {
			freeze.cont()
		}
		freeze.close()
	}()
	delete(metadata, "memory_incremental")
	delete(metadata, "memory_process")
	var memoryParent string
	if dumpMemory {
		// CRIU resets dirty tracking at the dump, before the snapshot is
		// published. Clear the durable head before attempting another dump.
		prevRel := ""
		trackMemory := os.Getenv("PVM_SNAPSHOT_INCREMENTAL") == "1"
		identity := memoryProcessIdentity(st)
		if trackMemory && identity != "" {
			prevRel = prevImagesRel(targetDir, snapDir, trackedMemoryDir(snapDir, identity))
		}
		headPath := filepath.Join(snapDir, memoryHeadFile)
		var err error
		if _, statErr := os.Stat(headPath); !errors.Is(statErr, os.ErrNotExist) {
			err = fsjson.Write(headPath, memoryHead{})
		}
		if err == nil && vhostLive {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			err = runMemoryDumpContext(ctx, st.PID, MemoryImagesDir(targetDir), prevRel, true, trackMemory, false)
			cancel()
		} else if err == nil {
			err = runMemoryDump(st.PID, MemoryImagesDir(targetDir), prevRel, true, trackMemory, false)
		}
		if err == nil {
			if prevRel != "" {
				memoryParent = filepath.Base(filepath.Dir(filepath.Join(MemoryImagesDir(targetDir), prevRel)))
				metadata["memory_incremental"] = "prev-relative:" + prevRel
			}
			metadata["memory_state"] = string(MemoryFull)
			if trackMemory && identity != "" {
				metadata["memory_process"] = identity
			}
		} else {
			metadata["memory_state"] = string(MemoryDegraded)
			metadata["memory_error"] = err.Error()
		}
	} else if _, attempted := metadata["memory_state"]; !attempted {
		metadata["memory_state"] = string(MemoryNotAttempt)
	}

	// 1. Snapshot state.json
	stateSrc := filepath.Join(dir, "state.json")
	if data, err := os.ReadFile(stateSrc); err == nil {
		if err := os.WriteFile(filepath.Join(targetDir, "state.json"), data, 0644); err != nil {
			os.RemoveAll(targetDir)
			return nil, fmt.Errorf("snapshot: save state copy: %w", err)
		}
	}

	// 2. Snapshot disk overlay (if qcow2 overlay exists)
	overlayDst := ""
	if activeVhost {
		if vhostLive && thawVhost == nil {
			// The I/O gate kept the disk fixed during CRIU's process dump.
			// Freeze the guest tree for disk capture after CRIU detaches.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			thawVhost, err = freezeVhostGuest(ctx, st)
			cancel()
			if err != nil {
				_ = os.RemoveAll(targetDir)
				return nil, err
			}
		}
		overlayDst = filepath.Join(targetDir, "overlay.qcow2")
		// Materialize all layers so replacing a task's backing image cannot
		// change an already-published snapshot or a template exported from it.
		if err := cow.ConvertToQcow2(context.Background(), overlaySrc, overlayDst, cow.ConvertDefaultOpt); err != nil {
			_ = os.RemoveAll(targetDir)
			return nil, fmt.Errorf("snapshot: capture active overlay: %w", err)
		}
		if vhostLive && !state.PIDIdentityOK(st) {
			_ = os.RemoveAll(targetDir)
			return nil, fmt.Errorf("%w: task exited during vhost disk capture", ErrSnapshotInUse)
		}
	} else if _, err := os.Stat(overlaySrc); err == nil {
		overlayDst = filepath.Join(targetDir, "overlay.qcow2")
		// Create a new overlay branching from the current overlay (instant copy)
		if err := cow.CreateOverlay(context.Background(), overlaySrc, overlayDst); err != nil {
			// Fallback: stream-copy the file — a disk overlay can be far
			// larger than memory, so never buffer it whole via ReadFile. When
			// the fallback ALSO fails, abort the snapshot: recording a
			// DiskOverlay that was never written and reporting success would
			// corrupt later rollbacks that branch from this snapshot.
			if cerr := copyFile(overlaySrc, overlayDst); cerr != nil {
				os.RemoveAll(targetDir)
				return nil, fmt.Errorf("snapshot: capture overlay: overlay branch: %v; fallback copy: %w", err, cerr)
			}
		}
	} else if errors.Is(err, os.ErrNotExist) {
		raw := filepath.Join(dir, "rootfs.img")
		if _, err := os.Stat(raw); err == nil {
			overlayDst = filepath.Join(targetDir, "rootfs.img")
			if err := image.CloneRootfs(context.Background(), raw, overlayDst); err != nil {
				_ = os.RemoveAll(targetDir)
				return nil, fmt.Errorf("snapshot: capture raw rootfs: %w", err)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			_ = os.RemoveAll(targetDir)
			return nil, err
		}
	} else {
		_ = os.RemoveAll(targetDir)
		return nil, err
	}
	// Both captures (memory + overlay) are complete: thaw the guest.
	// Clear frozen FIRST so the deferred safety net never double-sends.
	if frozen {
		frozen = false
		freeze.cont()
	}
	if releaseIO != nil {
		releaseIO()
		releaseIO = nil
	}
	if thawVhost != nil {
		err := thawVhost()
		thawVhost = nil
		if err != nil {
			_ = os.RemoveAll(targetDir)
			return nil, fmt.Errorf("snapshot: thaw vhost guest: %w", err)
		}
	}

	if metadata == nil {
		metadata = make(map[string]string)
	}

	snap := &EventSnapshot{
		ID:           snapID,
		TaskID:       taskID,
		EventID:      eventID,
		AuditHash:    auditHash,
		StateStatus:  string(st.Status),
		DiskOverlay:  overlayDst,
		CreatedAt:    now,
		Metadata:     metadata,
		MemoryParent: memoryParent,
	}
	if opts.TTL > 0 {
		expiresAt := now.Add(opts.TTL)
		snap.ExpiresAt = &expiresAt
	}

	if err := fsjson.Write(filepath.Join(targetDir, "snapshot.json"), snap); err != nil {
		os.RemoveAll(targetDir)
		return nil, fmt.Errorf("snapshot: write metadata: %w", err)
	}
	if identity := metadata["memory_process"]; identity != "" {
		// Failure to publish the head only makes the next dump a full dump.
		_ = fsjson.Write(filepath.Join(snapDir, memoryHeadFile), memoryHead{Snapshot: snapID, Process: identity})
	}

	return snap, nil
}

func freezeVhostGuest(ctx context.Context, st *state.ContainerState) (func() error, error) {
	cg := cgroup.NewManager()
	if err := cg.VerifyV2(st.ID); err != nil {
		return nil, fmt.Errorf("snapshot: verify vhost guest cgroup: %w", err)
	}
	member, err := cg.ContainsPID(st.ID, st.PID)
	if err != nil {
		return nil, fmt.Errorf("snapshot: verify vhost guest cgroup membership: %w", err)
	}
	if !member || !state.PIDIdentityOK(st) {
		return nil, fmt.Errorf("%w: vhost guest process does not match its cgroup", ErrSnapshotInUse)
	}
	old, err := os.ReadFile(filepath.Join(cg.CgroupRoot, st.ID, "cgroup.freeze"))
	if err != nil {
		return nil, err
	}
	thaw := func() error { return nil }
	if strings.TrimSpace(string(old)) == "0" {
		thaw = func() error { return cg.Thaw(st.ID) }
	}
	if err := cg.FreezeAndWait(ctx, st.ID); err != nil {
		return nil, fmt.Errorf("snapshot: freeze vhost guest: %w", errors.Join(err, thaw()))
	}
	if !state.PIDIdentityOK(st) {
		return nil, errors.Join(fmt.Errorf("%w: vhost guest exited during freeze", ErrSnapshotInUse), thaw())
	}
	return thaw, nil
}

// ListEventSnapshots lists all event snapshots recorded for a task.
func ListEventSnapshots(taskID string) ([]EventSnapshot, error) {
	if !validContainerID.MatchString(taskID) {
		return nil, fmt.Errorf("snapshot: invalid task id %q", taskID)
	}

	eventSnapshotMu.Lock()
	defer eventSnapshotMu.Unlock()

	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []EventSnapshot{}, nil
		}
		return nil, fmt.Errorf("snapshot: read snap dir: %w", err)
	}

	var snapshots []EventSnapshot
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		metaPath := filepath.Join(snapDir, ent.Name(), "snapshot.json")
		data, err := os.ReadFile(metaPath)
		if err != nil {
			continue
		}
		var s EventSnapshot
		if err := json.Unmarshal(data, &s); err == nil {
			snapshots = append(snapshots, s)
		}
	}

	sort.Slice(snapshots, func(i, j int) bool {
		return snapshots[i].CreatedAt.Before(snapshots[j].CreatedAt)
	})
	if snapshots == nil {
		snapshots = []EventSnapshot{}
	}
	return snapshots, nil
}

// GetEventSnapshot retrieves a specific event snapshot for a task.
func GetEventSnapshot(taskID, snapshotID string) (*EventSnapshot, error) {
	if !validContainerID.MatchString(taskID) {
		return nil, fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	if !validContainerID.MatchString(snapshotID) {
		return nil, fmt.Errorf("snapshot: invalid snapshot id %q", snapshotID)
	}

	eventSnapshotMu.Lock()
	defer eventSnapshotMu.Unlock()

	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return nil, err
	}
	metaPath := filepath.Join(snapDir, snapshotID, "snapshot.json")
	data, err := os.ReadFile(metaPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("snapshot %q not found for task %q", snapshotID, taskID)
		}
		return nil, fmt.Errorf("snapshot: read meta: %w", err)
	}
	var s EventSnapshot
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("snapshot: parse meta: %w", err)
	}
	return &s, nil
}

// DeleteEventSnapshot removes a specific event snapshot.
func DeleteEventSnapshot(taskID, snapshotID string) error {
	if !validContainerID.MatchString(taskID) {
		return fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	if !validContainerID.MatchString(snapshotID) {
		return fmt.Errorf("snapshot: invalid snapshot id %q", snapshotID)
	}

	unlock, err := lockSnapshotFiles(context.Background())
	if err != nil {
		return err
	}
	defer unlock()
	return deleteEventSnapshot(taskID, snapshotID)
}

func deleteEventSnapshot(taskID, snapshotID string) error {
	snapDir, err := snapshotsDir(taskID)
	if err != nil {
		return err
	}
	targetDir := filepath.Join(snapDir, snapshotID)
	if _, err := os.Stat(targetDir); err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("snapshot %q not found", snapshotID)
		}
		return err
	}
	// Refuse while a live backing chain (this container's active overlay,
	// a clone's, or a sibling snapshot's) still reaches this snapshot's
	// overlay — deleting it would corrupt the chain at the next read.
	if err := PrepareDeleteEventSnapshot(taskID, snapshotID); err != nil {
		return err
	}
	trash := filepath.Join(snapDir, ".trash")
	if err := os.MkdirAll(trash, 0o700); err != nil {
		return err
	}
	removed := filepath.Join(trash, snapshotID)
	if err := os.Rename(targetDir, removed); err != nil {
		return err
	}
	return os.RemoveAll(removed)
}

// SweepExpiredEventSnapshots collects only expired, unreferenced snapshots.
// Blocked snapshots remain eligible for a later tick, including after restart.
func SweepExpiredEventSnapshots(taskID string, now time.Time) error {
	if !validContainerID.MatchString(taskID) {
		return fmt.Errorf("snapshot: invalid task id %q", taskID)
	}
	unlock, err := lockSnapshotFiles(context.Background())
	if err != nil {
		return err
	}
	defer unlock()
	root, err := snapshotsDir(taskID)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	failures := os.RemoveAll(filepath.Join(root, ".trash"))
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if !entry.IsDir() || !validContainerID.MatchString(entry.Name()) {
			continue
		}
		snap, err := readEventSnapshot(filepath.Join(root, entry.Name()))
		if err != nil || snap.ExpiresAt == nil || snap.ExpiresAt.After(now) || snap.AuditHash != "" {
			continue
		}
		if err := deleteEventSnapshot(taskID, entry.Name()); err != nil && !errors.Is(err, ErrSnapshotInUse) {
			failures = errors.Join(failures, err)
		}
	}
	return failures
}

func readEventSnapshot(dir string) (EventSnapshot, error) {
	var snap EventSnapshot
	data, err := os.ReadFile(filepath.Join(dir, "snapshot.json"))
	if err == nil {
		err = json.Unmarshal(data, &snap)
	}
	return snap, err
}

const memoryHeadFile = ".memory-tracking.json"

type memoryHead struct {
	Snapshot string `json:"snapshot,omitempty"`
	Process  string `json:"process,omitempty"`
}

func trackedMemoryDir(root, identity string) string {
	raw, err := os.ReadFile(filepath.Join(root, memoryHeadFile))
	var head memoryHead
	if err != nil || json.Unmarshal(raw, &head) != nil ||
		head.Process != identity || !validContainerID.MatchString(head.Snapshot) {
		return ""
	}
	dir := filepath.Join(root, head.Snapshot)
	snap, err := readEventSnapshot(dir)
	if err != nil || snap.Metadata["memory_state"] != string(MemoryFull) || snap.Metadata["memory_process"] != identity {
		return ""
	}
	mem := MemoryImagesDir(dir)
	if info, err := os.Stat(mem); err != nil || !info.IsDir() {
		return ""
	}
	return mem
}

func memoryProcessIdentity(st *state.ContainerState) string {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil || !state.PIDIdentityOK(st) || st.Metadata[state.MetaPIDStart] == "" {
		return ""
	}
	return strings.TrimSpace(string(boot)) + ":" + strconv.Itoa(st.PID) + ":" + st.Metadata[state.MetaPIDStart]
}

// prevImagesRel computes the RELATIVE --prev-images-dir value for prev
// (a sibling snapshot's criu images dir) against the CURRENT dump's
// --images-dir. criu resolves the flag against MemoryImagesDir(targetDir)
// (the "criu" subdir), NOT the snapshot dir itself — so a sibling
// snapshot NEEDS the leading ".." components. (The old base rejected
// every sibling, so the incremental flag silently always took a FULL
// dump.) What must never happen is escaping the task's snapshots root:
// prev has to stay under snapDir. Empty prev or an escaping/unrelated
// path yields "" (full dump).
func prevImagesRel(targetDir, snapDir, prev string) string {
	if prev == "" {
		return ""
	}
	if rel, rerr := filepath.Rel(MemoryImagesDir(targetDir), prev); rerr == nil {
		if rootRel, rootErr := filepath.Rel(snapDir, prev); rootErr == nil &&
			rootRel != ".." && !strings.HasPrefix(rootRel, ".."+string(filepath.Separator)) {
			return rel
		}
	}
	return ""
}
