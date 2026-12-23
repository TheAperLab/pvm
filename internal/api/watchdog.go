package api

// watchdog.go is the deadline executor (bucket-3 "ttl/refresh 只持久化无
// 执行"): a 1s sweep enforces
//
//   - E2B refresh deadlines: state.Deadline (kept alive by
//     POST /sandboxes/:id/refreshes) — expiry kills the sandbox and moves
//     the FSM to Destroy, mirroring E2B's timeout semantics;
//   - lifecycle.ttl: spec-persisted overall lifetime, expiry destroys;
//   - budget.max_network_mb: egress bytes accounted by the gateway
//     (BytesUsed, upload direction) breach reports a medium incident and
//     deny-alls the task's egress (containment, not just a log line).
//
// Budget walltime is already enforced by container.watchDeadline; token and
// micro-USD budgets stay advisory (no host-side sensor can measure them).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/labstack/echo/v4"
	"golang.org/x/sys/unix"

	"uml-container/internal/audit"
	"uml-container/internal/cgroup"
	"uml-container/internal/console"
	"uml-container/internal/container"
	"uml-container/internal/fsjson"
	"uml-container/internal/lifecycle"
	"uml-container/internal/metrics"
	"uml-container/internal/network/egress"
	"uml-container/internal/snapshot"
	"uml-container/internal/state"
)

var metricWatchdogKills = metrics.Counter("pvm_watchdog_kills_total", "Deadline/TTL expiries enforced", "reason")
var metricMemoryReclaim = metrics.Counter("pvm_memory_reclaim_attempts_total", "Idle cgroup memory reclaim attempts", "result")
var taskActivity sync.Map
var pendingRestarts sync.Map
var restartSlots = make(chan struct{}, 2)
var maintenanceSlots = make(chan struct{}, 4)
var deadlineSlots = make(chan struct{}, 8)
var freezerSlots = make(chan struct{}, 4)
var freezerCursor atomic.Uint64
var pendingBudgetIncidents sync.Map
var budgetIncidentSlots = make(chan struct{}, 4)

type taskProcessStamp struct {
	PID       int       `json:"pid"`
	PIDStart  string    `json:"pid_start"`
	BootID    string    `json:"boot_id"`
	StartedAt time.Time `json:"started_at"`
}

func stampTaskProcess(st *state.ContainerState) taskProcessStamp {
	return taskProcessStamp{st.PID, st.Metadata[state.MetaPIDStart], st.Metadata[state.MetaPIDBoot], st.StartedAt.UTC()}
}

type budgetIncident struct {
	Runtime   taskProcessStamp `json:"runtime"`
	Used      int64            `json:"used"`
	Limit     int64            `json:"limit"`
	Delivered bool             `json:"delivered"`
}

func budgetIncidentPath(dir string, stamp taskProcessStamp) string {
	ticks, _ := strconv.ParseUint(stamp.PIDStart, 10, 64)
	return filepath.Join(dir, fmt.Sprintf(".net-budget-%d-%d-%d.json", stamp.StartedAt.UnixNano(), stamp.PID, ticks))
}

// startWatchdog launches the sweeper (idempotent, process-wide). The
// sweeper observes watchdogStop so a torn-down test server can park it
// before the next case swaps the state root — state.Root() is atomic, so
// correctness no longer depends on this, but stopping the sweeper keeps
// test processes from leaking a ticking goroutine across cases.
func startWatchdog(autoMgr *lifecycle.Manager) {
	watchdogOnce.Do(func() {
		watchdogStop = make(chan struct{})
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-watchdogStop:
					return
				case <-ticker.C:
					deliverLifecycleEvents()
				}
			}
		}()
		go func() {
			t := time.NewTicker(time.Second)
			defer t.Stop()
			for {
				select {
				case <-watchdogStop:
					return
				case <-t.C:
					sweepDeadlines(autoMgr)
				}
			}
		}()
		go func() {
			gc := time.NewTicker(time.Minute)
			defer gc.Stop()
			for {
				select {
				case <-watchdogStop:
					return
				case now := <-gc.C:
					sweepSnapshotTTL(now)
				}
			}
		}()
	})
}

func sweepSnapshotTTL(now time.Time) {
	states, err := state.ListAll()
	if err != nil {
		return
	}
	for _, st := range states {
		release := taskLock(st.ID)
		err := snapshot.SweepExpiredEventSnapshots(st.ID, now)
		release()
		if err != nil {
			log.Printf("watchdog: snapshot cleanup for %s: %v", st.ID, err)
		}
	}
}

// stopWatchdog parks the process-wide sweeper (idempotent; the process is
// expected to exit after this — a later startWatchdog no-ops via Once).
// Called from the server's shutdown path so test servers do not leak a
// goroutine that races RootDir reassignment in later test cases.
func stopWatchdog() {
	watchdogOnceStop.Do(func() {
		if watchdogStop != nil {
			close(watchdogStop)
		}
	})
}

var (
	watchdogOnce     sync.Once
	watchdogOnceStop sync.Once
	watchdogStop     chan struct{}
)

// sweepDeadlines applies every expiry rule once.
func sweepDeadlines(autoMgr *lifecycle.Manager) {
	states, err := state.ListAll()
	if err != nil || len(states) == 0 {
		return
	}
	now := time.Now().UTC()
	start := int(freezerCursor.Load() % uint64(len(states)))
	freezers := freezerSweep{slots: freezerSlots, next: start}
	for offset := range states {
		i := (start + offset) % len(states)
		st := states[i]
		if st == nil {
			continue
		}
		s := loadTaskSpec(st.ID)
		var budgetMB int64
		if s != nil {
			budgetMB = int64(s.Budget.MaxNetworkMB)
		}
		checkNetworkBudget(st, budgetMB)
		if st.E2BSandbox && clusterFreezePending(st.ID) {
			work := func() { reconcileClusterFreeze(autoMgr, st.ID) }
			if !st.E2BAutoPause && sandboxDeadlineExpired(st, now) {
				queueTaskWork(deadlineSlots, st.ID, work)
			} else {
				freezers.queue(i, st.ID, work)
			}
			continue
		}
		if st.Status == state.StatusResuming {
			queueMaintenance(st.ID, func() { _ = autoMgr.ReconcileResume(st.ID) })
			continue
		}
		if st.E2BSandbox && st.RestartPolicy == "on-failure" && (st.Deadline.IsZero() || now.Before(st.Deadline)) {
			if st.Status == state.StatusExited || st.Status == state.StatusProvisioning || (st.Status == state.StatusRunning && st.PID > 0 && !state.PIDIdentityOK(st)) {
				queueSandboxRestart(autoMgr, st.ID)
			}
		}
		switch st.Status {
		case state.StatusRunning, state.StatusSuspended, state.StatusReady, state.StatusPending, state.StatusProvisioning:
		default:
			queueFreezeRecovery(&freezers, i, st)
			continue
		}
		expired := sandboxDeadlineExpired(st, now)
		if expired && !st.E2BAutoPause {
			queueDeadlineWork(st.ID, func(hook bool) { applySandboxDeadline(autoMgr, st.ID, now, false, hook) })
			continue
		}
		if s != nil && taskTTLExpired(st, s.Lifecycle.TTL, now) {
			queueDeadlineWork(st.ID, func(hook bool) { applyTaskTTL(st.ID, now, hook) })
			continue
		}
		if expired && st.Status == state.StatusRunning && state.PIDIdentityOK(st) {
			pending, _ := state.IncidentFreezePending(st)
			freezers.queueFreeze(i, st.ID, pending, func() {
				applySandboxDeadline(autoMgr, st.ID, now, true, false)
			})
			continue
		}
		queueFreezeRecovery(&freezers, i, st)
		if s != nil && s.Lifecycle.ReclaimMemoryMB > 0 {
			queueMaintenance(st.ID, func() {
				tryIdleReclaim(st.ID, now, s.Lifecycle.ReclaimMemoryMB, s.Lifecycle.ReclaimAfter)
			})
		}
	}
	freezerCursor.Store(uint64(freezers.next))
}

func queueFreezeRecovery(sweep *freezerSweep, index int, st *state.ContainerState) {
	incidentPending, err := state.IncidentFreezePending(st)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("watchdog: inspect incident freezer for %s: %v", st.ID, err)
	}
	if incidentPending || snapshot.RawFreezePending(st.ID) {
		work := func() {
			if err := reconcileTaskFreezes(st.ID); err != nil && !errors.Is(err, unix.EWOULDBLOCK) {
				log.Printf("watchdog: reconcile task freezer for %s: %v", st.ID, err)
			}
		}
		sweep.queueFreeze(index, st.ID, incidentPending, work)
	}
}

func reconcileTaskFreezes(id string) error {
	unlock, err := state.LockLifecycle(id)
	if err != nil {
		return err
	}
	defer unlock()
	st, err := state.LoadState(id)
	if err != nil {
		return err
	}
	// A hard expiry owns the next action. Auto-pause expiry can still
	// adopt an incident freeze, and raw recovery checks the deadline itself.
	if st.Status == state.StatusRunning && state.PIDIdentityOK(st) {
		now := time.Now()
		s := loadTaskSpec(id)
		if (!st.E2BAutoPause && sandboxDeadlineExpired(st, now)) || (s != nil && taskTTLExpired(st, s.Lifecycle.TTL, now)) {
			return nil
		}
	}
	if err := finishIncidentFreeze(id); err != nil {
		return err
	}
	// A successful incident freeze may have changed the persisted status.
	st, err = state.LoadState(id)
	if err != nil {
		return err
	}
	return snapshot.ReconcileRawFreezeLocked(st)
}

func sandboxDeadlineExpired(st *state.ContainerState, now time.Time) bool {
	return !st.Deadline.IsZero() && !now.Before(st.Deadline)
}

func taskTTLExpired(st *state.ContainerState, value string, now time.Time) bool {
	ttl, err := time.ParseDuration(value)
	return st.Status == state.StatusRunning && err == nil && ttl > 0 &&
		!st.StartedAt.IsZero() && !now.Before(st.StartedAt.Add(ttl))
}

// freezerSweep reserves the first task refused for capacity as the next
// sweep's starting point. Later tasks in this sweep can't take a slot that
// happens to open after that refusal.
type freezerSweep struct {
	slots chan struct{}
	next  int
	full  bool
}

func (s *freezerSweep) queue(index int, id string, work func()) {
	s.admit(index, func() bool { return queueTaskWork(s.slots, id, work) })
}

func (s *freezerSweep) queueFreeze(index int, id string, incidentPending bool, work func()) {
	// Incident containment only needs the lifecycle lock. An HTTP snapshot
	// may still hold the task lock while materializing its captured disk.
	if incidentPending {
		s.admit(index, func() bool { return queueWorker(s.slots, func() {}, work) })
		return
	}
	s.queue(index, id, work)
}

func (s *freezerSweep) admit(index int, queue func() bool) {
	if s.full {
		return
	}
	if len(s.slots) == cap(s.slots) {
		s.next = index
		s.full = true
		return
	}
	if queue() {
		s.next = index + 1
	}
}

func checkNetworkBudget(st *state.ContainerState, budgetMB int64) {
	dir, err := state.ContainerDir(st.ID)
	if err != nil {
		return
	}
	stamp := stampTaskProcess(st)
	// A previous process's pending report cannot overwrite the new process's file.
	file := budgetIncidentPath(dir, stamp)
	var pending budgetIncident
	data, readErr := os.ReadFile(file)
	if readErr == nil && json.Unmarshal(data, &pending) == nil && pending.Runtime == stamp {
		if !pending.Delivered {
			queueBudgetIncident(st.ID, file, pending)
		}
		return
	}
	if st.Status != state.StatusRunning || budgetMB <= 0 {
		return
	}
	g := egressFor(st.ID)
	if g == nil {
		return
	}
	limit := budgetMB * 1024 * 1024
	used := g.BytesUsed(st.ID)
	if used <= limit {
		return
	}
	// Containment does not depend on the task lock or a report worker.
	g.SetPolicy(st.ID, &egress.Policy{})
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		log.Printf("watchdog: read budget incident for %s: %v", st.ID, readErr)
		return
	}
	pending = budgetIncident{Runtime: stamp, Used: used, Limit: limit}
	if err := fsjson.Write(file, pending); err != nil && !errors.Is(err, fsjson.ErrDurability) {
		log.Printf("watchdog: save budget incident for %s: %v", st.ID, err)
		return
	}
	queueBudgetIncident(st.ID, file, pending)
}

func queueBudgetIncident(id, file string, pending budgetIncident) {
	root := state.Root()
	if _, exists := pendingBudgetIncidents.LoadOrStore(file, true); exists {
		return
	}
	select {
	case budgetIncidentSlots <- struct{}{}:
		go func() {
			defer pendingBudgetIncidents.Delete(file)
			defer func() { <-budgetIncidentSlots }()
			release := takeTaskLock(id, true)
			if release == nil {
				return
			}
			defer release()
			if state.Root() != root {
				return
			}
			st, err := state.LoadState(id)
			if err != nil || stampTaskProcess(st) != pending.Runtime || st.Status == state.StatusResuming {
				return
			}
			if st.Status == state.StatusRunning && !st.Deadline.IsZero() && time.Now().After(st.Deadline) {
				return
			}
			data, err := os.ReadFile(file)
			if err != nil || json.Unmarshal(data, &pending) != nil || pending.Runtime != stampTaskProcess(st) || pending.Delivered {
				return
			}
			_, _ = reportIncident("medium", id, "budget:network-exceeded",
				fmt.Sprintf("egress upload %d bytes > limit %d bytes", pending.Used, pending.Limit))
			pending.Delivered = true
			if err := fsjson.Write(file, pending); err != nil {
				log.Printf("watchdog: acknowledge budget incident for %s: %v", id, err)
			}
		}()
	default:
		pendingBudgetIncidents.Delete(file)
	}
}

func queueDeadlineWork(id string, work func(runHook bool)) {
	release := takeTaskLock(id, true)
	if release == nil {
		return
	}
	root := state.Root()
	select {
	case deadlineSlots <- struct{}{}:
		go func() {
			defer release()
			defer func() { <-deadlineSlots }()
			if state.Root() == root {
				work(true)
			}
		}()
	default:
		// Optional guest cleanup cannot consume time beyond a hard deadline
		// when every hook worker is already busy.
		defer release()
		work(false)
	}
}

func queueMaintenance(id string, work func()) {
	queueTaskWork(maintenanceSlots, id, work)
}

// queueTaskWork leaves work for the next sweep when all slots are busy.
func queueTaskWork(slots chan struct{}, id string, work func()) bool {
	release := takeTaskLock(id, true)
	if release == nil {
		return false
	}
	return queueWorker(slots, release, work)
}

func queueWorker(slots chan struct{}, release, work func()) bool {
	root := state.Root()
	select {
	case slots <- struct{}{}:
		go func() {
			defer release()
			defer func() { <-slots }()
			if state.Root() == root {
				work()
			}
		}()
		return true
	default:
		release()
		return false
	}
}

func applyTaskTTL(id string, now time.Time, runHook bool) {
	unlock, err := state.LockLifecycle(id)
	if err != nil {
		return
	}
	defer unlock()
	st, err := state.LoadState(id)
	if err != nil || st.Status != state.StatusRunning {
		return
	}
	s := loadTaskSpec(id)
	if s == nil {
		return
	}
	if taskTTLExpired(st, s.Lifecycle.TTL, now) {
		incidentPending, err := state.IncidentFreezePending(st)
		killTask(st, "ttl-expired", runHook && err == nil && !incidentPending && !snapshot.RawFreezePending(id))
	}
}

func tryIdleReclaim(id string, now time.Time, mb int64, after string) {
	if !recordIdleReclaim(id, now, after) {
		return
	}
	if err := cgroup.NewManager().ReclaimMemory(id, mb<<20); err != nil {
		metricMemoryReclaim.Inc("failed")
		return
	}
	metricMemoryReclaim.Inc("requested")
}

func recordIdleReclaim(id string, now time.Time, after string) bool {
	unlock, err := state.LockLifecycle(id)
	if err != nil {
		return false
	}
	defer unlock()
	st, err := state.LoadState(id)
	if err != nil || (st.Status != state.StatusRunning && st.Status != state.StatusSuspended) || !state.PIDIdentityOK(st) {
		return false
	}
	interval, err := time.ParseDuration(after)
	if err != nil {
		interval = time.Minute
	}
	last := st.StartedAt
	if value, ok := taskActivity.Load(id); ok {
		last = value.(time.Time)
	}
	if now.Sub(last) < interval || now.Sub(st.LastReclaim) < interval {
		return false
	}
	st.LastReclaim = now
	return state.SaveState(id, st) == nil
}

func queueSandboxRestart(autoMgr *lifecycle.Manager, id string) {
	if _, exists := pendingRestarts.LoadOrStore(id, true); exists {
		return
	}
	select {
	case restartSlots <- struct{}{}:
	default:
		pendingRestarts.Delete(id)
		return
	}
	go func() {
		defer func() { <-restartSlots; pendingRestarts.Delete(id) }()
		if err := restartSandbox(autoMgr, id); err != nil {
			log.Printf("lifecycle: restart %s: %v", id, err)
		}
	}()
}

func restartSandbox(autoMgr *lifecycle.Manager, id string) error {
	release := taskLock(id)
	defer release()
	dir, err := state.ContainerDir(id)
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".restart.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil // Another server owns this restart.
		}
		return err
	}

	now := time.Now().UTC()
	st, err := state.LoadState(id)
	if err != nil || !st.E2BSandbox || st.RestartPolicy != "on-failure" || st.RestartAttempts >= st.RestartLimit ||
		(!st.Deadline.IsZero() && !now.Before(st.Deadline)) || state.PIDIdentityOK(st) || container.RuntimeActive(id) {
		return err
	}
	if st.Status != state.StatusExited && st.Status != state.StatusRunning && st.Status != state.StatusProvisioning {
		return nil
	}
	if st.RestartAt.IsZero() {
		st.RestartAt = now.Add(time.Second << min(st.RestartAttempts, 5))
		return state.SaveState(id, st)
	}
	if now.Before(st.RestartAt) {
		return nil
	}
	st.RestartAttempts++
	st.RestartAt = time.Time{}
	if err := state.SaveState(id, st); err != nil {
		return err
	}
	mgr := container.NewManager(nil)
	mgr.Autopause = autoMgr
	b, err := mgr.Boot(context.Background(), e2bBootConfig(id, filepath.Join(dir, "rootfs.img"), st))
	if err != nil {
		st.Status = state.StatusExited
		st.RestartError = err.Error()
		_ = state.SaveState(id, st)
		return err
	}
	if err := container.RunPostStartHook(context.Background(), id, st.PostStart); err != nil {
		if b.Process != nil && b.Process.Cmd != nil && b.Process.Cmd.Process != nil {
			_ = b.Process.Cmd.Process.Kill()
		}
		_ = mgr.WaitExit(id, b)
		if stopped, loadErr := state.LoadState(id); loadErr == nil {
			stopped.RestartError = err.Error()
			_ = state.SaveState(id, stopped)
		}
		return err
	}
	go func() { _ = mgr.WaitExit(id, b) }()
	return nil
}

func runPreStop(ctx context.Context, st *state.ContainerState) {
	if st == nil || st.Status != state.StatusRunning || !state.PIDIdentityOK(st) {
		return
	}
	hook := st.PreStop
	if s := loadTaskSpec(st.ID); s != nil {
		hook = s.Lifecycle.PreStop
	}
	if err := container.RunLifecycleHook(ctx, st.ID, hook); err != nil {
		log.Printf("lifecycle: pre_stop for %s: %v", st.ID, err)
	}
}

func applySandboxDeadline(autoMgr *lifecycle.Manager, id string, now time.Time, autoPause, runHook bool) {
	unlock, err := state.LockLifecycle(id)
	if err != nil {
		return
	}
	defer unlock()
	st, err := state.LoadState(id)
	if err != nil || st.Status.Terminal() || !sandboxDeadlineExpired(st, now) {
		return
	}
	if st.Status == state.StatusResuming || st.E2BAutoPause != autoPause {
		return
	}
	incidentPending, err := state.IncidentFreezePending(st)
	keepFrozen := incidentPending || err != nil || snapshot.RawFreezePending(id)
	if autoPause && incidentPending {
		if err := finishIncidentFreeze(id); err != nil {
			log.Printf("watchdog: reconcile incident freezer for %s: %v", id, err)
		}
		st, err = state.LoadState(id)
		if err != nil || st.Status != state.StatusRunning {
			return
		}
	}
	if err := expireSandbox(autoMgr, st, runHook && !keepFrozen, keepFrozen); err != nil {
		log.Printf("watchdog: expire sandbox %s: %v", id, err)
	}
}

func expireSandbox(autoMgr *lifecycle.Manager, st *state.ContainerState, runHook, keepFrozenOnFailure bool) error {
	if !st.E2BAutoPause {
		killTask(st, "refresh-deadline", runHook)
		return nil
	}
	if st.Status != state.StatusRunning || !state.PIDIdentityOK(st) {
		return nil
	}
	id := st.ID
	cg := cgroup.NewManager()
	if err := cg.VerifyV2(id); err != nil {
		return fmt.Errorf("sandbox timeout freezer (check PVM_CGROUP_ROOT): %w", err)
	}
	member, err := cg.ContainsPID(id, st.PID)
	if err != nil {
		return fmt.Errorf("check sandbox freezer membership: %w", err)
	}
	if !member {
		return errors.New("sandbox process is outside its freezer cgroup")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = cg.FreezeAndWait(ctx, id)
	if err == nil && !state.PIDIdentityOK(st) {
		err = errors.New("sandbox process changed while waiting for the freezer")
	}
	if err == nil {
		err = st.Transition(state.StatusSuspended, state.ActorController, "sandbox timeout: paused")
	}
	if err == nil {
		err = state.SaveState(id, st)
	}
	if err == nil {
		autoMgr.Disarm(id)
	} else if !keepFrozenOnFailure {
		// An incident request can be recorded while a freezer wait is in flight.
		pending, checkErr := state.IncidentFreezePending(st)
		err = errors.Join(err, checkErr)
		if checkErr == nil && !pending {
			err = errors.Join(err, cg.Thaw(id))
		}
	}
	return err
}

// killTask performs the terminal transition + process kill + audit row.
func killTask(st *state.ContainerState, reason string, runHook bool) {
	taskID, pid := st.ID, st.PID
	if !state.PIDIdentityOK(st) {
		pid = 0
	}
	pidfd := -1
	if pid > 0 && st.Metadata[state.MetaPIDStart] != "" {
		fd, err := unix.PidfdOpen(pid, 0)
		switch {
		case err == nil:
			pidfd = fd
			defer unix.Close(pidfd)
			if !state.PIDIdentityOK(st) {
				pid = 0
			}
		case errors.Is(err, unix.ESRCH):
			pid = 0
		case !errors.Is(err, unix.ENOSYS):
			log.Printf("watchdog: identify %s for termination: %v", taskID, err)
			return
		}
	}
	if runHook {
		ctx, cancel := context.WithTimeout(context.Background(), container.LifecycleHookTimeout)
		done := make(chan struct{})
		go func() {
			defer close(done)
			runPreStop(ctx, st)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			log.Printf("watchdog: pre_stop timed out for %s", taskID)
		}
		cancel()
	}
	if pid > 0 && pidfd >= 0 {
		if err := unix.PidfdSendSignal(pidfd, unix.SIGKILL, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
			log.Printf("watchdog: terminate %s: %v", taskID, err)
			return
		}
	} else if pid > 0 && state.PIDIdentityOK(st) {
		cg := cgroup.NewManager()
		member, err := cg.ContainsPID(taskID, pid)
		if err != nil || !member {
			log.Printf("watchdog: cannot confirm process membership for %s", taskID)
			return
		}
		if err := cg.Kill(taskID); err != nil {
			log.Printf("watchdog: terminate cgroup %s: %v", taskID, err)
			return
		}
	}

	metricWatchdogKills.Inc(reason)
	taskActivity.Delete(taskID)
	console.Default().Detach(taskID)
	if st, err := state.LoadState(taskID); err == nil && st != nil {
		_ = st.Transition(state.StatusDestroy, state.ActorController, reason)
		_ = state.SaveState(taskID, st)
	}
	if l, err := audit.Open(taskID); err == nil {
		_ = l.Append(audit.Record{
			Phase:    audit.PhaseRelease,
			Subject:  taskID,
			Action:   "watchdog:kill",
			Params:   map[string]interface{}{"reason": reason, "pid": pid},
			Decision: audit.DecisionBlock,
			Reason:   "deadline enforced",
		})
		// The task is gone: stop re-verifying its ledger every sweep and drop
		// its per-task metric series so neither grows with task churn.
		l.Close()
	}
	taskActivity.Delete(taskID)
	metricTokensMinted.Delete(taskID)
	metricTokensRevoked.Delete(taskID)
	log.Printf("watchdog: task %s killed (%s)", taskID, reason)
}

// taskMetricsView backs GET /api/tasks/:id/metrics. Field names follow the
// OpenAPI contract (net_tx_bytes / net_rx_bytes / egress_denied_total).
func taskMetricsView(taskID string) map[string]interface{} {
	out := map[string]interface{}{
		"task":                taskID,
		"net_tx_bytes":        int64(0),
		"net_rx_bytes":        int64(0),
		"egress_denied_total": int64(0),
		"budget_net_limit":    nil,
		"deadline":            nil,
		"ttl":                 nil,
	}
	if g := egressFor(taskID); g != nil {
		out["net_tx_bytes"] = g.BytesUsed(taskID)
		out["net_rx_bytes"] = g.BytesRx(taskID)
		out["egress_denied_total"] = g.BytesDenied(taskID)
	}
	if st, err := state.LoadState(taskID); err == nil && st != nil && !st.Deadline.IsZero() {
		out["deadline"] = st.Deadline.Format(time.RFC3339)
	}
	if s := loadTaskSpec(taskID); s != nil {
		if s.Budget.MaxNetworkMB > 0 {
			out["budget_net_limit"] = s.Budget.MaxNetworkMB * 1024 * 1024
		}
		if s.Lifecycle.TTL != "" {
			out["ttl"] = s.Lifecycle.TTL
		}
	}
	return out
}

// registerWatchdogAPI wires the per-task metrics view.
func registerWatchdogAPI(api *echo.Group) {
	api.GET("/tasks/:id/metrics", func(c echo.Context) error {
		id := c.Param("id")
		if !idRegex.MatchString(id) {
			return c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid task id"})
		}
		if resolved, err := resolveTaskID(id); err == nil {
			id = resolved
		}
		return c.JSON(http.StatusOK, taskMetricsView(id))
	})
}
