package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"uml-container/internal/cgroup"
	"uml-container/internal/container"
	"uml-container/internal/fsjson"
	"uml-container/internal/image"
	"uml-container/internal/lifecycle"
	"uml-container/internal/state"
	"uml-container/internal/template"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
)

const clusterHeartbeat = 30 * time.Second

var (
	clusterName        = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}$`)
	clusterDigest      = regexp.MustCompile(`^[a-f0-9]{64}$`)
	errClusterConflict = errors.New("cluster operation conflicts with current state")
)

type clusterNode struct {
	Worker  string    `json:"worker,omitempty"`
	Address string    `json:"address,omitempty"`
	Arch    string    `json:"arch"`
	Slots   int       `json:"slots"`
	Seen    time.Time `json:"seen"`
	Drain   bool      `json:"drain"`
	Fenced  bool      `json:"fenced"`
}

type clusterJob struct {
	ID               string `json:"id"`
	Template         string `json:"template"`
	Artifact         string `json:"artifact"`
	Checkpoint       string `json:"checkpoint,omitempty"`
	Arch             string `json:"arch"`
	CPU              int    `json:"cpu"`
	MemoryMB         int64  `json:"memoryMB"`
	Phase            string `json:"phase"`
	Node             string `json:"node,omitempty"`
	Sandbox          string `json:"sandbox,omitempty"`
	Avoid            string `json:"avoid,omitempty"`
	Action           string `json:"action,omitempty"`
	ActionID         string `json:"action_id,omitempty"`
	Error            string `json:"error,omitempty"`
	LaunchNotStarted bool   `json:"launch_not_started,omitempty"`
}

type clusterState struct {
	Nodes map[string]clusterNode `json:"nodes"`
	Jobs  map[string]clusterJob  `json:"jobs"`
}

type diskCluster struct {
	root string
}

func openDiskCluster(root string) (*diskCluster, error) {
	if !filepath.IsAbs(root) {
		return nil, errors.New("PVM_CLUSTER_ROOT must be an absolute path")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o007 != 0 {
		return nil, errors.New("PVM_CLUSTER_ROOT must only be accessible to cluster operators")
	}
	if err := os.MkdirAll(filepath.Join(root, "disks"), 0o700); err != nil {
		return nil, err
	}
	return &diskCluster{root: root}, nil
}

func (d *diskCluster) transaction(write bool, fn func(*clusterState) error) error {
	lock, err := os.OpenFile(filepath.Join(d.root, "cluster.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	mode := syscall.LOCK_SH
	if write {
		mode = syscall.LOCK_EX
	}
	for deadline := time.Now().Add(250 * time.Millisecond); ; {
		err := syscall.Flock(int(lock.Fd()), mode|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || time.Now().After(deadline) {
			return fmt.Errorf("cluster state lock: %w", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	index := filepath.Join(d.root, "cluster.json")
	db := clusterState{Nodes: map[string]clusterNode{}, Jobs: map[string]clusterJob{}}
	raw, err := os.ReadFile(index)
	if err == nil {
		if err := json.Unmarshal(raw, &db); err != nil || db.Nodes == nil || db.Jobs == nil {
			return errors.New("invalid cluster database")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := fn(&db); err != nil || !write {
		return err
	}
	return fsjson.Write(index, db)
}

func (d *diskCluster) blob(digest string) string {
	return filepath.Join(d.root, "disks", digest+".img")
}

func diskDigest(ctx context.Context, disk string) (string, error) {
	f, err := os.Open(disk)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 256<<10)
	for ctx.Err() == nil {
		n, err := f.Read(buf)
		_, _ = h.Write(buf[:n])
		if err == io.EOF {
			return hex.EncodeToString(h.Sum(nil)), nil
		}
		if err != nil {
			return "", err
		}
	}
	return "", ctx.Err()
}

func (d *diskCluster) publish(ctx context.Context, source string) (string, error) {
	return d.publishDisk(ctx, source, "")
}

func (d *diskCluster) publishDisk(ctx context.Context, source, parkReceipt string) (string, error) {
	parent := filepath.Join(d.root, "disks")
	temp, err := os.MkdirTemp(parent, ".publish-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(temp)
	disk := filepath.Join(temp, "rootfs.img")
	if err := image.CloneRootfs(ctx, source, disk); err != nil {
		return "", err
	}
	if err := os.Chmod(disk, 0o400); err != nil {
		return "", err
	}
	if parkReceipt != "" {
		// Commit the stopped task's artifact under its operation ID first.
		// A fenced worker's successor can find it even before the job writeback.
		if err := os.Rename(disk, parkReceipt); err != nil {
			return "", err
		}
		if err := syncClusterDir(parent); err != nil {
			return "", err
		}
		return d.adoptParkReceipt(ctx, parkReceipt)
	}
	digest, err := diskDigest(ctx, disk)
	if err != nil {
		return "", err
	}
	if err := os.Rename(disk, d.blob(digest)); err != nil {
		return "", err
	}
	return digest, syncClusterDir(parent)
}

func syncClusterDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (d *diskCluster) parkReceipt(actionID string) string {
	if !clusterName.MatchString(actionID) {
		return ""
	}
	return filepath.Join(d.root, "disks", ".park-"+actionID+".img")
}

func (d *diskCluster) adoptParkReceipt(ctx context.Context, receipt string) (string, error) {
	digest, err := diskDigest(ctx, receipt)
	if err != nil {
		return "", err
	}
	// The shared store may disallow hard links. The immutable receipt is also
	// a valid source for the regular reflink-or-copy publication path.
	if err := os.Link(receipt, d.blob(digest)); err != nil && !errors.Is(err, os.ErrExist) {
		return d.publish(ctx, receipt)
	}
	return digest, syncClusterDir(filepath.Dir(receipt))
}

func chooseClusterNode(db *clusterState, job clusterJob, now time.Time) string {
	load := make(map[string]int)
	for _, j := range db.Jobs {
		if j.Node != "" && j.Phase != "parked" && !j.LaunchNotStarted {
			load[j.Node]++
		}
	}
	var best, previous string
	for id, node := range db.Nodes {
		if node.Drain || node.Fenced || node.Arch != job.Arch ||
			now.Sub(node.Seen) > clusterHeartbeat || load[id] >= node.Slots {
			continue
		}
		if id == job.Avoid {
			previous = id
			continue
		}
		if best == "" || load[id] < load[best] || load[id] == load[best] && id < best {
			best = id
		}
	}
	if best == "" {
		return previous
	}
	return best
}

func registerDiskCluster(api *echo.Group, auto *lifecycle.Manager, templates *template.Store) error {
	root := strings.TrimSpace(os.Getenv("PVM_CLUSTER_ROOT"))
	if root == "" {
		return nil
	}
	d, err := openDiskCluster(root)
	if err != nil {
		return err
	}
	group := api.Group("/cluster", requireMaster)
	group.GET("", func(c echo.Context) error {
		var index clusterState
		if err := d.transaction(false, func(db *clusterState) error {
			index = *db
			return nil
		}); err != nil {
			return clusterReply(c, err)
		}
		return c.JSON(http.StatusOK, index)
	})
	group.POST("/jobs", func(c echo.Context) error {
		var req struct {
			Template string `json:"template"`
			Arch     string `json:"arch"`
			CPU      int    `json:"cpu"`
			MemoryMB int64  `json:"memoryMB"`
		}
		if err := c.Bind(&req); err != nil || req.CPU < 1 || req.CPU > 64 || req.MemoryMB < 64 || req.MemoryMB > 65536 ||
			(req.Arch != "" && req.Arch != runtime.GOARCH) {
			return echo.NewHTTPError(http.StatusBadRequest, "invalid sandbox resources or template architecture")
		}
		base, id, _, err := resolveE2BTemplate(templates, req.Template, "")
		if err != nil {
			return echo.NewHTTPError(http.StatusNotFound, "template unavailable")
		}
		ctx, cancel := context.WithTimeout(c.Request().Context(), 5*time.Minute)
		defer cancel()
		artifact, err := d.publish(ctx, base)
		if err != nil {
			return fmt.Errorf("publish template disk: %w", err)
		}
		job := clusterJob{ID: uuid.NewString(), Phase: "queued", Template: id, Artifact: artifact,
			Arch: runtime.GOARCH, CPU: req.CPU, MemoryMB: req.MemoryMB}
		if err := d.transaction(true, func(db *clusterState) error {
			db.Jobs[job.ID] = job
			return nil
		}); err != nil {
			return err
		}
		return c.JSON(http.StatusAccepted, job)
	})
	group.PUT("/nodes/:id", func(c echo.Context) error {
		var req struct {
			Drain  bool `json:"drain"`
			Fenced bool `json:"fenced"`
		}
		if err := c.Bind(&req); err != nil {
			return echo.ErrBadRequest
		}
		id := c.Param("id")
		err := d.transaction(true, func(db *clusterState) error {
			node, ok := db.Nodes[id]
			if !ok {
				return os.ErrNotExist
			}
			if node.Fenced || req.Fenced && time.Since(node.Seen) <= clusterHeartbeat {
				return errClusterConflict
			}
			node.Drain, node.Fenced = req.Drain || req.Fenced, req.Fenced
			db.Nodes[id] = node
			return nil
		})
		return clusterReply(c, err)
	})
	group.POST("/jobs/:id/:action", func(c echo.Context) error {
		id, action := c.Param("id"), c.Param("action")
		var recovery clusterJob
		var recoveredPark string
		if action == "recover" {
			err := d.transaction(false, func(db *clusterState) error {
				j, ok := db.Jobs[id]
				if !ok {
					return os.ErrNotExist
				}
				if j.Node == "" || !db.Nodes[j.Node].Fenced {
					return errClusterConflict
				}
				recovery = j
				return nil
			})
			if err != nil {
				return clusterReply(c, err)
			}
			if receipt := d.parkReceipt(recovery.ActionID); recovery.Action == "park" && receipt != "" {
				recoveredPark, err = d.adoptParkReceipt(c.Request().Context(), receipt)
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					return clusterReply(c, err)
				}
			}
		}
		err := d.transaction(true, func(db *clusterState) error {
			j, ok := db.Jobs[id]
			if !ok {
				return os.ErrNotExist
			}
			switch action {
			case "backup", "park":
				if j.Phase != "running" || j.Action != "" || db.Nodes[j.Node].Fenced {
					return errClusterConflict
				}
				j.Action = action
				if action == "park" {
					j.ActionID = uuid.NewString()
				}
			case "resume", "recover":
				// A lost heartbeat alone never authorizes another runtime.
				if action == "resume" && j.Phase != "parked" ||
					action == "recover" && (j != recovery || !db.Nodes[j.Node].Fenced || j.Checkpoint == "" && recoveredPark == "") {
					return errClusterConflict
				}
				if recoveredPark != "" {
					j.Checkpoint = recoveredPark
				}
				j.Phase, j.Avoid, j.Node, j.Sandbox, j.Action, j.Error = "queued", j.Node, "", "", "", ""
				j.ActionID = ""
				j.LaunchNotStarted = false
			case "forget":
				if j.Phase != "parked" && j.Phase != "queued" && !j.LaunchNotStarted && !db.Nodes[j.Node].Fenced {
					return errClusterConflict
				}
				delete(db.Jobs, id)
				return nil
			default:
				return os.ErrNotExist
			}
			db.Jobs[id] = j
			return nil
		})
		if err == nil && recoveredPark != "" {
			_ = os.Remove(d.parkReceipt(recovery.ActionID))
		}
		return clusterReply(c, err)
	})

	worker := os.Getenv("PVM_CLUSTER_WORKER_ID")
	if worker == "" {
		return nil
	}
	slots, err := strconv.Atoi(os.Getenv("PVM_CLUSTER_SLOTS"))
	if !clusterName.MatchString(worker) || err != nil || slots < 1 || slots > 64 {
		return errors.New("invalid PVM_CLUSTER_WORKER_ID or PVM_CLUSTER_SLOTS")
	}
	lock, err := os.OpenFile(filepath.Join(d.root, "worker-"+worker+".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		return fmt.Errorf("cluster worker %s is already active: %w", worker, err)
	}
	instance, err := d.registerWorkerInstance(worker, slots)
	if err != nil {
		_ = lock.Close()
		return err
	}
	go d.runWorker(instance, lock, auto)
	return nil
}

func clusterReply(c echo.Context, err error) error {
	switch {
	case err == nil:
		return c.NoContent(http.StatusAccepted)
	case errors.Is(err, os.ErrNotExist):
		return echo.ErrNotFound
	case errors.Is(err, errClusterConflict):
		return echo.NewHTTPError(http.StatusConflict, err.Error())
	case errors.Is(err, syscall.EWOULDBLOCK):
		return echo.NewHTTPError(http.StatusServiceUnavailable, "cluster state busy, retry")
	default:
		return err
	}
}

// registerWorkerInstance gives a restarted worker its own registration while
// keeping jobs and fencing decisions bound to the original worker process.
func (d *diskCluster) registerWorkerInstance(worker string, slots int) (string, error) {
	instance := worker
	err := d.transaction(true, func(db *clusterState) error {
		if _, exists := db.Nodes[worker]; exists {
			instance = worker + "-" + uuid.NewString()
		}
		db.Nodes[instance] = clusterNode{
			Worker: worker, Address: os.Getenv("PVM_CLUSTER_WORKER_ADDRESS"),
			Arch: runtime.GOARCH, Slots: slots, Seen: time.Now().UTC(),
		}
		return nil
	})
	return instance, err
}

func (d *diskCluster) runWorker(worker string, lock *os.File, auto *lifecycle.Manager) {
	defer lock.Close()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	done := make(chan struct{}, 1)
	active := false
	for {
		select {
		case <-done:
			active = false
		default:
		}
		now := time.Now().UTC()
		var pending clusterJob
		err := d.transaction(true, func(db *clusterState) error {
			n := db.Nodes[worker]
			if n.Fenced {
				return errClusterConflict
			}
			n.Seen = now
			db.Nodes[worker] = n
			if active {
				return nil
			}
			for _, j := range db.Jobs {
				if j.Node == worker && (j.Phase == "starting" || j.Phase == "running" && j.Action != "") {
					if j.Action == "park" && j.ActionID == "" {
						j.ActionID = uuid.NewString()
						db.Jobs[j.ID] = j
					}
					pending = j
					return nil
				}
			}
			var queued []string
			for _, j := range db.Jobs {
				if j.Phase == "queued" {
					queued = append(queued, j.ID)
				}
			}
			slices.Sort(queued)
			for _, id := range queued {
				j := db.Jobs[id]
				if chooseClusterNode(db, j, now) == worker {
					j.Node, j.Phase, j.Sandbox = worker, "starting", "sbx"+strings.ReplaceAll(uuid.NewString(), "-", "")
					pending, db.Jobs[id] = j, j
					break
				}
			}
			return nil
		})
		if errors.Is(err, errClusterConflict) {
			return
		}
		if err == nil && pending.ID != "" {
			active = true
			go func() {
				defer func() { done <- struct{}{} }()
				d.execute(pending, auto)
			}()
		}
		<-ticker.C
	}
}

func (d *diskCluster) execute(job clusterJob, auto *lifecycle.Manager) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	next := job
	var err error
	if job.Phase == "starting" {
		next.LaunchNotStarted, err = d.launch(ctx, job, auto)
		if err == nil {
			next.Phase = "running"
		} else {
			next.Phase = "failed"
		}
	} else {
		next.Checkpoint, err = d.capture(ctx, job, auto)
		if err != nil {
			next.Checkpoint = job.Checkpoint
		}
		if err == nil && job.Action == "park" {
			next.Phase = "parked"
		}
		if err == nil || job.Action != "park" {
			next.Action, next.ActionID = "", ""
		} else if _, statErr := os.Stat(d.parkReceipt(job.ActionID)); errors.Is(statErr, os.ErrNotExist) {
			next.Action, next.ActionID = "", ""
		}
	}
	next.Error = ""
	if err != nil {
		log.Printf("cluster job %s: %v", job.ID, err)
		next.Error = err.Error()
	}
	for {
		err = d.transaction(true, func(db *clusterState) error {
			if db.Jobs[job.ID] != job || db.Nodes[job.Node].Fenced {
				return errClusterConflict
			}
			db.Jobs[job.ID] = next
			return nil
		})
		if err == nil && next.Phase == "parked" && job.ActionID != "" {
			_ = os.Remove(d.parkReceipt(job.ActionID))
		}
		if err == nil || errors.Is(err, errClusterConflict) || errors.Is(err, fsjson.ErrDurability) {
			return
		}
		log.Printf("cluster job %s: persist result: %v", job.ID, err)
		time.Sleep(2 * time.Second)
	}
}

// launch reports whether it established that no runtime was launched before returning an error.
func (d *diskCluster) launch(ctx context.Context, job clusterJob, auto *lifecycle.Manager) (bool, error) {
	dir, err := state.ContainerDir(job.Sandbox)
	if err != nil {
		return false, err
	}
	if st, err := state.LoadState(job.Sandbox); err == nil && st.Status == state.StatusRunning && state.PIDIdentityOK(st) && st.E2BSandbox {
		return false, nil
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		return false, errors.New("previous sandbox launch requires inspection before retry")
	}
	digest := job.Artifact
	if job.Checkpoint != "" {
		digest = job.Checkpoint
	}
	if !clusterDigest.MatchString(digest) {
		return true, errors.New("invalid cluster disk digest")
	}
	blob, err := d.cacheDisk(ctx, digest)
	if err != nil {
		return true, err
	}
	_, err = bootE2BSandbox(ctx, auto, blob, &state.ContainerState{
		ID: job.Sandbox, Template: job.Template, CPUCount: job.CPU, MemoryMB: job.MemoryMB,
	}, 0, true)
	return errors.Is(err, errSandboxNotLaunched), err
}

func (d *diskCluster) cacheDisk(ctx context.Context, digest string) (string, error) {
	cache := filepath.Join(state.Root(), ".cluster-disks")
	if err := os.MkdirAll(cache, 0o700); err != nil {
		return "", err
	}
	disk := filepath.Join(cache, digest+".img")
	if got, err := diskDigest(ctx, disk); err == nil && got == digest {
		return disk, nil
	}
	work, err := os.MkdirTemp(cache, ".download-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(work)
	incoming := filepath.Join(work, "rootfs.img")
	if err := image.CloneRootfs(ctx, d.blob(digest), incoming); err != nil {
		return "", err
	}
	if got, err := diskDigest(ctx, incoming); err != nil || got != digest {
		return "", errors.New("cluster disk checksum does not match")
	}
	if err := os.Chmod(incoming, 0o400); err != nil {
		return "", err
	}
	return disk, os.Rename(incoming, disk)
}

const clusterFreezeIntent = ".cluster-freeze.json"

func lockClusterFreeze(dir string) (func(), error) {
	file, err := os.OpenFile(filepath.Join(dir, ".cluster-freeze.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, err
	}
	return func() { _ = file.Close() }, nil
}

func clusterFreezePending(id string) bool {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(dir, clusterFreezeIntent))
	return !errors.Is(err, os.ErrNotExist)
}

// reconcileClusterFreeze is retried by the watchdog even after the worker
// process that owned the cluster job is gone. It only acts on the local guest.
func reconcileClusterFreeze(auto *lifecycle.Manager, id string) {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return
	}
	unlock, err := lockClusterFreeze(dir)
	if err != nil {
		return
	}
	defer unlock()
	if err := finishClusterFreeze(auto, id, filepath.Join(dir, clusterFreezeIntent)); err != nil {
		log.Printf("cluster: reconcile online checkpoint for %s: %v", id, err)
	}
}

func finishClusterFreeze(auto *lifecycle.Manager, id, intent string) error {
	raw, err := os.ReadFile(intent)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var stamp taskProcessStamp
	if err := json.Unmarshal(raw, &stamp); err != nil {
		return err
	}
	st, err := state.LoadState(id)
	if err != nil {
		return err
	}
	if stampTaskProcess(st) == stamp && st.Status == state.StatusRunning && state.PIDIdentityOK(st) {
		cg := cgroup.NewManager()
		member, err := cg.ContainsPID(id, st.PID)
		if err != nil {
			return err
		}
		if !member {
			return errors.New("checkpoint source no longer belongs to its task cgroup")
		}
		now := time.Now().UTC()
		if !st.Deadline.IsZero() && !now.Before(st.Deadline) {
			// The guest is frozen. Enforce expiry before any thaw.
			if err := expireSandbox(auto, st, false, true); err != nil {
				return err
			}
			current, err := state.LoadState(id)
			if err != nil {
				return err
			}
			if current.Status == state.StatusRunning {
				return errors.New("expired checkpoint source is still running")
			}
		} else if err := cg.Thaw(id); err != nil {
			return err
		}
	}
	if err := os.Remove(intent); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncClusterDir(filepath.Dir(intent))
}

func (d *diskCluster) capture(ctx context.Context, job clusterJob, auto *lifecycle.Manager) (string, error) {
	release := taskLock(job.Sandbox)
	defer release()
	st, err := state.LoadState(job.Sandbox)
	if err != nil || !st.E2BSandbox || len(st.VolumeBindings) != 0 {
		return "", errors.New("only E2B sandboxes without external volumes can be checkpointed")
	}
	dir, _ := state.ContainerDir(job.Sandbox)
	if mounts, err := readLiveMounts(filepath.Join(dir, "live-volumes.json")); err != nil || len(mounts) > 0 {
		return "", errors.New("detach live volumes and verify mount state before checkpoint")
	}
	cg := cgroup.NewManager()
	events := filepath.Join(cg.CgroupRoot, job.Sandbox, "cgroup.events")
	switch st.Status {
	case state.StatusRunning:
		if job.Action == "park" {
			return "", errors.New("shut down the guest before parking")
		}
		if !state.PIDIdentityOK(st) {
			return "", errors.New("sandbox process identity is stale")
		}
		if member, err := cg.ContainsPID(st.ID, st.PID); err != nil || !member {
			return "", errors.New("sandbox process is outside its task cgroup")
		}
		localCtx := ctx
		if !st.Deadline.IsZero() {
			var cancel context.CancelFunc
			localCtx, cancel = context.WithDeadline(ctx, st.Deadline)
			defer cancel()
		}
		if localCtx.Err() != nil {
			applySandboxDeadline(auto, st.ID, time.Now().UTC(), false)
			return "", localCtx.Err()
		}
		if err := container.RunLifecycleHook(localCtx, job.Sandbox,
			`test -r /proc/self/mountinfo && awk 'index($5, "/mnt/pvm-volumes/") == 1 { found = 1 } END { exit found }' /proc/self/mountinfo`); err != nil {
			if !st.Deadline.IsZero() && !time.Now().Before(st.Deadline) {
				applySandboxDeadline(auto, st.ID, time.Now().UTC(), false)
			}
			return "", errors.New("guest live mount state could not be verified")
		}
		// Create the private local snapshot while frozen, then do the potentially
		// slow shared-storage transfer with the guest running.
		tmp, err := os.MkdirTemp(dir, ".cluster-checkpoint-")
		if err != nil {
			return "", err
		}
		defer os.RemoveAll(tmp)
		checkpoint := filepath.Join(tmp, "rootfs.img")
		intent := filepath.Join(dir, clusterFreezeIntent)
		unlockFreeze, err := lockClusterFreeze(dir)
		if err != nil {
			return "", err
		}
		defer func() {
			if unlockFreeze != nil {
				unlockFreeze()
			}
		}()
		if err := finishClusterFreeze(auto, st.ID, intent); err != nil {
			return "", err
		}
		if err := localCtx.Err(); err != nil {
			return "", err
		}
		if err := fsjson.Write(intent, stampTaskProcess(st)); err != nil {
			return "", err
		}
		freezeCtx, cancel := context.WithTimeout(localCtx, 5*time.Second)
		err = cg.FreezeAndWait(freezeCtx, job.Sandbox)
		cancel()
		if err == nil {
			err = image.CloneRootfs(localCtx, filepath.Join(dir, "rootfs.img"), checkpoint)
		}
		if err := errors.Join(err, finishClusterFreeze(auto, st.ID, intent), localCtx.Err()); err != nil {
			return "", err
		}
		unlockFreeze()
		unlockFreeze = nil
		local, err := os.Open(checkpoint)
		if err != nil {
			return "", err
		}
		defer local.Close()
		release()
		// The open descriptor keeps the completed local copy available even
		// if deadline processing removes the task during the shared publish.
		return d.publish(ctx, fmt.Sprintf("/proc/self/fd/%d", local.Fd()))
	case state.StatusExited, state.StatusStopped:
		raw, err := os.ReadFile(events)
		if err != nil || !slices.Contains(strings.Split(string(raw), "\n"), "populated 0") {
			return "", errors.New("original sandbox cgroup is not confirmed empty")
		}
	default:
		return "", errors.New("sandbox has an incompatible lifecycle state")
	}
	source := filepath.Join(dir, "rootfs.img")
	if receipt := d.parkReceipt(job.ActionID); job.Action == "park" && receipt != "" {
		digest, err := d.adoptParkReceipt(ctx, receipt)
		if !errors.Is(err, os.ErrNotExist) {
			return digest, err
		}
		return d.publishDisk(ctx, source, receipt)
	}
	return d.publish(ctx, source)
}
