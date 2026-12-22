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
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/labstack/echo/v4"
	"golang.org/x/sys/unix"

	"uml-container/internal/audit"
	"uml-container/internal/cgroup"
	"uml-container/internal/console"
	"uml-container/internal/container"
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
var pendingDeadlines sync.Map
var deadlineSlots = make(chan struct{}, 8)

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
	if err != nil {
		return
	}
	now := time.Now().UTC()
	for _, st := range states {
		if st == nil {
			continue
		}
		if _, busy := pendingDeadlines.Load(filepath.Join(state.Root(), st.ID)); busy {
			continue
		}
		if st.Status == state.StatusResuming {
			queueDeadlineWork(st.ID, func() {
				release := taskLock(st.ID)
				defer release()
				_ = autoMgr.ReconcileResume(st.ID)
			})
			continue
		}
		if st.E2BSandbox && st.RestartPolicy == "on-failure" && (st.Deadline.IsZero() || now.Before(st.Deadline)) {
			if st.Status == state.StatusExited || st.Status == state.StatusProvisioning || (st.Status == state.StatusRunning && st.PID > 0 && !state.PIDIdentityOK(st)) {
				queueSandboxRestart(autoMgr, st.ID, now)
			}
		}
		alive := st.Status == state.StatusRunning || st.Status == state.StatusSuspended ||
			st.Status == state.StatusReady || st.Status == state.StatusResuming ||
			st.Status == state.StatusPending || st.Status == state.StatusProvisioning
		if !alive {
			continue
		}

		// 1) E2B refresh deadline.
		if !st.Deadline.IsZero() && now.After(st.Deadline) {
			queueDeadlineWork(st.ID, func() { applySandboxDeadline(autoMgr, st.ID, now) })
			continue
		}

		// One spec read per task per sweep: both TTL and budget checks below
		// consume it (loaded only after the deadline check so tasks about to
		// die skip the disk read entirely).
		s := loadTaskSpec(st.ID)
		// 2) lifecycle.ttl.
		if s != nil && s.Lifecycle.TTL != "" && st.Status == state.StatusRunning {
			if ttl, perr := time.ParseDuration(s.Lifecycle.TTL); perr == nil && ttl > 0 {
				start := st.StartedAt
				if !start.IsZero() && now.After(start.Add(ttl)) {
					queueDeadlineWork(st.ID, func() { applyTaskTTL(st.ID, now) })
					continue
				}
			}
		}
		if s != nil && s.Lifecycle.ReclaimMemoryMB > 0 {
			queueDeadlineWork(st.ID, func() {
				tryIdleReclaim(st.ID, now, s.Lifecycle.ReclaimMemoryMB, s.Lifecycle.ReclaimAfter)
			})
		}

		// 3) budget.max_network_mb (upload direction, gateway-accounted).
		if s != nil && s.Budget.MaxNetworkMB > 0 && st.Status == state.StatusRunning {
			if g := egressFor(st.ID); g != nil {
				limit := int64(s.Budget.MaxNetworkMB) * 1024 * 1024
				if used := g.BytesUsed(st.ID); used > limit && !budgetFlagExists(st.ID) {
					writeBudgetFlag(st.ID, used, limit)
					_, _ = reportIncident("medium", st.ID, "budget:network-exceeded",
						fmt.Sprintf("egress upload %d bytes > limit %d bytes", used, limit))
					// Containment: deny-all further egress for this task.
					g.SetPolicy(st.ID, &egress.Policy{})
				}
			}
		}
	}
}

func queueDeadlineWork(id string, work func()) {
	root := state.Root()
	key := filepath.Join(root, id)
	if _, exists := pendingDeadlines.LoadOrStore(key, true); exists {
		return
	}
	select {
	case deadlineSlots <- struct{}{}:
	default:
		pendingDeadlines.Delete(key)
		return
	}
	go func() {
		defer func() { pendingDeadlines.Delete(key); <-deadlineSlots }()
		if state.Root() == root {
			work()
		}
	}()
}

func applyTaskTTL(id string, now time.Time) {
	release := taskLock(id)
	defer release()
	st, err := state.LoadState(id)
	if err != nil || st.Status != state.StatusRunning {
		return
	}
	s := loadTaskSpec(id)
	if s == nil {
		return
	}
	if ttl, err := time.ParseDuration(s.Lifecycle.TTL); err == nil && ttl > 0 && now.Sub(st.StartedAt) > ttl {
		pid := 0
		if state.PIDIdentityOK(st) {
			pid = st.PID
		}
		killTask(id, pid, "ttl-expired")
	}
}

func tryIdleReclaim(id string, now time.Time, mb int64, after string) {
	release := taskLock(id)
	defer release()
	st, err := state.LoadState(id)
	if err != nil || (st.Status != state.StatusRunning && st.Status != state.StatusSuspended) || !state.PIDIdentityOK(st) {
		return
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
		return
	}
	st.LastReclaim = now
	if state.SaveState(id, st) != nil {
		return
	}
	if err := cgroup.NewManager().ReclaimMemory(id, mb<<20); err != nil {
		metricMemoryReclaim.Inc("failed")
		return
	}
	metricMemoryReclaim.Inc("requested")
}

func queueSandboxRestart(autoMgr *lifecycle.Manager, id string, now time.Time) {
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
		if err := restartSandbox(autoMgr, id, now); err != nil {
			log.Printf("lifecycle: restart %s: %v", id, err)
		}
	}()
}

func restartSandbox(autoMgr *lifecycle.Manager, id string, now time.Time) error {
	release := taskLock(id)
	defer release()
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
	dir, err := state.ContainerDir(id)
	if err != nil {
		return err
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

func applySandboxDeadline(autoMgr *lifecycle.Manager, id string, now time.Time) {
	release := taskLock(id)
	defer release()
	st, err := state.LoadState(id)
	if err != nil || st.Status.Terminal() || st.Deadline.IsZero() || !now.After(st.Deadline) {
		return
	}
	if st.Status == state.StatusResuming {
		return
	}
	if !st.E2BAutoPause {
		pid := 0
		if state.PIDIdentityOK(st) {
			pid = st.PID
		}
		killTask(st.ID, pid, "refresh-deadline")
		return
	}
	if st.Status != state.StatusRunning || !state.PIDIdentityOK(st) {
		return
	}
	cg := cgroup.NewManager()
	if err := cg.Freeze(id); err != nil {
		return
	}
	if err := st.Transition(state.StatusSuspended, state.ActorController, "sandbox timeout: paused"); err == nil {
		if err := state.SaveState(id, st); err == nil {
			autoMgr.Disarm(id)
			return
		}
	}
	_ = cg.Thaw(id)
}

// killTask performs the terminal transition + process kill + audit row.
func killTask(taskID string, pid int, reason string) {
	st, err := state.LoadState(taskID)
	if err != nil {
		return
	}
	pidfd := -1
	if pid > 0 && st.PID == pid && state.PIDIdentityOK(st) {
		pidfd, err = unix.PidfdOpen(pid, 0)
		if err == nil {
			defer unix.Close(pidfd)
			if !state.PIDIdentityOK(st) {
				pid = 0
			}
		} else if errors.Is(err, unix.ESRCH) {
			pid = 0
		} else if !errors.Is(err, unix.ENOSYS) {
			log.Printf("watchdog: identify %s for termination: %v", taskID, err)
			return
		}
	} else {
		pid = 0
	}
	runPreStop(context.Background(), st)
	if pid > 0 && pidfd >= 0 {
		if err := unix.PidfdSendSignal(pidfd, unix.SIGKILL, nil, 0); err != nil && !errors.Is(err, unix.ESRCH) {
			log.Printf("watchdog: terminate %s: %v", taskID, err)
			return
		}
	} else if pid > 0 && state.PIDIdentityOK(st) {
		if err := killProcessTree(pid); err != nil {
			log.Printf("watchdog: terminate %s: %v", taskID, err)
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

func budgetFlagExists(taskID string) bool {
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(dir, ".net-budget-hit"))
	return err == nil
}

func writeBudgetFlag(taskID string, used, limit int64) {
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(dir, ".net-budget-hit"),
		[]byte(strconv.FormatInt(used, 10)+"/"+strconv.FormatInt(limit, 10)), 0o600)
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
