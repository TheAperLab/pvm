package lifecycle

// deeppause.go — zero-memory pause: CRIU checkpoint + process kill.
//
// The normal autopause reclaims only CPU (cgroup freeze): the UML process
// — and its whole guest — stays resident. A DEEP pause checkpoints the
// process tree to disk (criu dump --leave-stopped), marks
// the task Suspended with pause_mode=deep, and only then kills the
// process: host memory drops to zero while the task stays resumable.
// DeepResume revives the exact execution state (open FDs, memory,
// processes) with criu restore.
//
// Composition with the launcher: the controller's WaitExit normally
// records a terminal status when the process dies; the Suspended+deep
// state makes it skip that (see container.WaitExit's deep-pause guard), so
// the paused task survives until DeepResume or an explicit delete.
//
// Degradation is explicit: no criu binary (or a dump failure) fails the
// DeepPause call — the caller can fall back to the shallow freeze.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/console"
	"uml-container/internal/snapshot"
	"uml-container/internal/state"
)

// DeepPause checkpoints taskID's process and kills it. The memory images
// land under <containerDir>/deeppause/criu and are recorded in the state
// metadata (pause_mode=deep, pause_memory=<dir>).
func (m *Manager) DeepPause(taskID string) error {
	unlock, err := lockResume(taskID)
	if err != nil {
		return err
	}
	defer unlock()
	st, err := state.LoadState(taskID)
	if err != nil {
		return fmt.Errorf("lifecycle: deep pause %s: %w", taskID, err)
	}
	if st.Status != state.StatusRunning {
		return fmt.Errorf("lifecycle: deep pause requires Running, task is %s", st.Status)
	}
	if len(st.VolumeBindings) > 0 {
		if st.VolumesSurviveDetach == nil && m.Volumes != nil {
			survives := true
			for _, binding := range st.VolumeBindings {
				survives = survives && m.Volumes.PreservesHostPathOnDetach(binding.Driver)
			}
			if survives {
				if err := state.VerifyVolumeBindings(st.VolumeBindings); err != nil {
					return fmt.Errorf("lifecycle: deep pause %s: verify legacy volume attachments: %w", taskID, err)
				}
				st.VolumesSurviveDetach = &survives
				if err := state.SaveState(taskID, st); err != nil {
					return err
				}
			}
		}
		if st.VolumesSurviveDetach == nil || !*st.VolumesSurviveDetach {
			return fmt.Errorf("lifecycle: deep pause %s: external volume attachments cannot be retained after guest exit", taskID)
		}
	}
	if st.PID <= 0 {
		return fmt.Errorf("lifecycle: deep pause %s: no live PID recorded", taskID)
	}
	if snapshot.CRIUBin() == "" {
		return snapshot.ErrCRIUUnavailable
	}
	if !state.PIDIdentityOK(st) {
		return fmt.Errorf("lifecycle: deep pause %s: process identity changed", taskID)
	}
	member, err := m.cg.ContainsPID(taskID, st.PID)
	if err != nil || !member {
		return fmt.Errorf("lifecycle: deep pause %s requires the original process in its task cgroup", taskID)
	}
	if _, err := os.Stat(filepath.Join(m.cg.CgroupRoot, taskID, "cgroup.kill")); err != nil {
		return fmt.Errorf("lifecycle: deep pause %s requires cgroup.kill: %w", taskID, err)
	}
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return err
	}
	parent := filepath.Join(dir, "deeppause")
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(parent, ".checkpoint-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	if err := snapshot.RecordCheckpointRuntime(staging); err != nil {
		return err
	}
	diskSynced := false
	if session, err := console.Default().Get(taskID); err == nil {
		syncCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		result, err := session.Exec(syncCtx, "sync", 5*time.Second)
		cancel()
		diskSynced = err == nil && result.ExitCode == 0
	}
	restart := true
	defer func() {
		if restart && state.PIDIdentityOK(st) {
			_ = syscall.Kill(st.PID, syscall.SIGCONT)
		}
	}()
	if err := snapshot.DumpMemoryStopped(st.PID, staging); err != nil {
		return fmt.Errorf("lifecycle: deep pause dump %s: %w", taskID, err)
	}
	memDir := filepath.Join(parent, "criu")
	if err := os.RemoveAll(memDir); err != nil {
		return err
	}
	if err := os.Rename(staging, memDir); err != nil {
		return err
	}

	if st.Metadata == nil {
		st.Metadata = map[string]string{}
	}
	st.Metadata["pause_mode"] = "deep"
	st.Metadata["pause_memory"] = memDir
	delete(st.Metadata, "pause_disk_synced")
	if diskSynced {
		st.Metadata["pause_disk_synced"] = "true"
	}
	if err := st.Transition(state.StatusSuspended, state.ActorSystem, "deep pause: checkpoint published"); err != nil {
		return err
	}
	if err := state.SaveState(taskID, st); err != nil {
		return err
	}
	restart = false
	if err := m.cg.Kill(taskID); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lifecycle: deep pause %s: terminate checkpointed cgroup: %w", taskID, err)
	}
	wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.cg.WaitEmpty(wait, taskID); err != nil {
		return fmt.Errorf("lifecycle: deep pause %s: wait for checkpointed processes: %w", taskID, err)
	}
	m.Disarm(taskID)
	m.releaseQuota(taskID)
	return nil
}

// DeepResume revives a deep-paused task from its memory images.
func (m *Manager) DeepResume(taskID string) error {
	unlock, err := lockResume(taskID)
	if err != nil {
		return err
	}
	defer unlock()

	st, err := state.LoadState(taskID)
	if err != nil {
		return fmt.Errorf("lifecycle: deep resume %s: %w", taskID, err)
	}
	if st.Status == state.StatusRunning {
		return nil
	}
	if st.Metadata["pause_mode"] != "deep" ||
		(st.Status != state.StatusSuspended && st.Status != state.StatusResuming) {
		return fmt.Errorf("lifecycle: deep resume %s: %w (%s)", taskID, state.ErrInvalidTransition, st.Status)
	}
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return err
	}
	memDir := st.Metadata["pause_memory"]
	if info, err := os.Lstat(memDir); err != nil || !info.IsDir() {
		return fmt.Errorf("lifecycle: deep resume %s: memory images missing", taskID)
	}
	if memDir != filepath.Join(dir, "deeppause", "criu") {
		return fmt.Errorf("lifecycle: deep resume %s: invalid checkpoint path", taskID)
	}

	if st.Status == state.StatusResuming {
		if err := m.reconcileDeepResume(st, memDir, false); err != nil {
			return err
		}
		if st.Status == state.StatusRunning {
			return nil
		}
	}
	if st.PID > 0 && state.PIDIdentityOK(st) {
		return fmt.Errorf("lifecycle: deep resume %s: original process still exists", taskID)
	}
	wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.cg.WaitEmpty(wait, taskID); err != nil {
		return fmt.Errorf("lifecycle: deep resume %s: previous cgroup is not empty: %w", taskID, err)
	}
	if err := state.VerifyVolumeBindings(st.VolumeBindings); err != nil {
		return fmt.Errorf("lifecycle: deep resume %s: %w", taskID, err)
	}
	if err := snapshot.CheckCheckpointRuntime(memDir); err != nil {
		return err
	}
	if err := os.Remove(filepath.Join(memDir, "restore.pid")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := m.reserveQuota(taskID); err != nil {
		return err
	}
	if err := st.Transition(state.StatusResuming, state.ActorSystem, "deep resume"); err != nil {
		m.releaseQuota(taskID)
		return err
	}
	st.DeepResume = &state.DeepResumeIntent{BootID: state.BootID(), Gated: true}
	if err := state.SaveState(taskID, st); err != nil {
		m.releaseQuota(taskID)
		return err
	}
	pid, err := snapshot.RestoreMemoryWithWorker(memDir, func(worker int) error {
		start, err := state.ProcStartTime(worker)
		if err != nil {
			return err
		}
		st.DeepResume.WorkerPID, st.DeepResume.WorkerStart = worker, start
		return state.SaveState(taskID, st)
	})
	if err != nil {
		return errors.Join(err, m.reconcileDeepResume(st, memDir, true))
	}
	state.StampPID(st, pid)
	if st.Metadata[state.MetaPIDStart] == "" {
		return errors.Join(fmt.Errorf("lifecycle: restored process %d did not stay alive", pid), m.reconcileDeepResume(st, memDir, true))
	}
	st.DeepResume.Restored = true
	if err := state.SaveState(taskID, st); err != nil {
		return err
	}
	return m.finishDeepResume(st)
}

// ReconcileResume resolves an interrupted resume without starting a second guest.
func (m *Manager) ReconcileResume(taskID string) error {
	unlock, err := lockResume(taskID)
	if err != nil {
		return err
	}
	defer unlock()
	st, err := state.LoadState(taskID)
	if err != nil || st.Status != state.StatusResuming {
		return err
	}
	if st.Metadata["pause_mode"] == "deep" {
		dir, err := state.ContainerDir(taskID)
		if err != nil {
			return err
		}
		memDir := filepath.Join(dir, "deeppause", "criu")
		if st.Metadata["pause_memory"] != memDir {
			return fmt.Errorf("lifecycle: reconcile %s: invalid checkpoint path", taskID)
		}
		return m.reconcileDeepResume(st, memDir, false)
	}
	return m.reconcileShallowResume(st)
}

func (m *Manager) reconcileShallowResume(st *state.ContainerState) error {
	taskID := st.ID
	// A shallow resume only thaws an existing task. Refreeze it and let a
	// subsequent resume repeat quota admission and the normal state change.
	if !state.PIDIdentityOK(st) {
		if err := st.Transition(state.StatusFailed, state.ActorSystem, "resume interrupted: process gone"); err != nil {
			return err
		}
	} else {
		if err := m.cg.Freeze(taskID); err != nil && !isNotExist(err) {
			return err
		}
		if err := st.Transition(state.StatusSuspended, state.ActorSystem, "resume interrupted: refrozen"); err != nil {
			return err
		}
	}
	if err := state.SaveState(taskID, st); err != nil {
		return err
	}
	m.releaseQuota(taskID)
	return nil
}

func (m *Manager) reconcileDeepResume(st *state.ContainerState, memDir string, workerFinished bool) error {
	intent := st.DeepResume
	currentBoot := state.BootID()
	sameBoot := intent == nil || intent.BootID == "" || currentBoot == "" || intent.BootID == currentBoot
	if sameBoot && intent != nil && intent.Restored && st.Metadata[state.MetaPIDStart] != "" && state.PIDIdentityOK(st) {
		if err := m.reserveQuota(st.ID); err != nil {
			return err
		}
		return m.finishDeepResume(st)
	}
	if sameBoot {
		if intent != nil && !workerFinished {
			if intent.WorkerStart == "" && !intent.Gated {
				return fmt.Errorf("lifecycle: %s: restore worker identity was not recorded", st.ID)
			}
			if intent.WorkerStart != "" {
				start, err := state.ProcStartTime(intent.WorkerPID)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
				if start == intent.WorkerStart {
					return fmt.Errorf("lifecycle: %s: restore worker is still running", st.ID)
				}
			}
		}
		raw, err := os.ReadFile(filepath.Join(memDir, "restore.pid"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil {
			pid, err := strconv.Atoi(strings.TrimSpace(string(raw)))
			if err != nil || pid <= 0 {
				return fmt.Errorf("lifecycle: %s: invalid restore pidfile", st.ID)
			}
			if _, err := state.ProcStartTime(pid); !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("lifecycle: %s: cannot adopt unconfirmed restore process %d", st.ID, pid)
			}
		}
	}
	st.DeepResume = nil
	if err := st.Transition(state.StatusSuspended, state.ActorSystem, "restore interrupted: checkpoint retained"); err != nil {
		return err
	}
	if err := state.SaveState(st.ID, st); err != nil {
		return err
	}
	m.releaseQuota(st.ID)
	return nil
}

func (m *Manager) finishDeepResume(st *state.ContainerState) error {
	if err := m.cg.Thaw(st.ID); err != nil && !isNotExist(err) {
		return err
	}
	st.DeepResume = nil
	delete(st.Metadata, "pause_mode")
	delete(st.Metadata, "pause_memory")
	delete(st.Metadata, "pause_disk_synced")
	if err := st.Transition(state.StatusRunning, state.ActorSystem, "deep resume complete"); err != nil {
		return err
	}
	if err := state.SaveState(st.ID, st); err != nil {
		return err
	}
	if d, err := time.ParseDuration(st.IdleTimeout); err == nil && d > 0 {
		m.Arm(st.ID, d)
	}
	return nil
}

// The lock also covers a second controller or a startup scan during restore.
func lockResume(taskID string) (func(), error) {
	unlock, err := state.LockLifecycle(taskID)
	if err != nil {
		return nil, fmt.Errorf("lifecycle: resume %s busy: %w", taskID, err)
	}
	return unlock, nil
}

// IsDeepPaused reports whether the task's persisted state is a deep pause
// (used by the resume endpoints to pick DeepResume vs thaw).
func IsDeepPaused(taskID string) bool {
	st, err := state.LoadState(taskID)
	if err != nil || st == nil {
		return false
	}
	return (st.Status == state.StatusSuspended || st.Status == state.StatusResuming) && st.Metadata["pause_mode"] == "deep"
}

// SetDeepPause arms per-task deep mode for the AUTOPAUSE path: when the
// idle timer fires, the task is checkpointed and killed instead of merely
// frozen. Memory is reclaimed at the cost of a criu-restore resume.
func (m *Manager) SetDeepPause(taskID string, deep bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deepTasks == nil {
		m.deepTasks = map[string]bool{}
	}
	if deep {
		m.deepTasks[taskID] = true
	} else {
		delete(m.deepTasks, taskID)
	}
}

func (m *Manager) deepPauseWanted(taskID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deepTasks[taskID]
}
