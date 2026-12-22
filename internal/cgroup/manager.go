package cgroup

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

var validContainerID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// ErrClearIOLimits means a reused cgroup may still apply a previous throttle.
var ErrClearIOLimits = errors.New("clear previous I/O limits")

// Manager handles cgroup v2 resource limits for a container.
type Manager struct {
	CgroupRoot string
}

// defaultCgroupRoot is the production cgroup v2 mount used when no override
// is provided. It can be overridden via the PVM_CGROUP_ROOT or CGROUP_ROOT
// environment variables (the latter is kept for compatibility with the
// integration shell tests), which is required for non-root test runs.
const defaultCgroupRoot = "/sys/fs/cgroup/uml"

func NewManager() *Manager {
	return &Manager{
		CgroupRoot: resolveCgroupRoot(),
	}
}

// resolveCgroupRoot picks the cgroup root from the environment when available
// so tests and the CLI can target a throwaway directory without root.
func resolveCgroupRoot() string {
	if v := os.Getenv("PVM_CGROUP_ROOT"); v != "" {
		return v
	}
	if v := os.Getenv("CGROUP_ROOT"); v != "" {
		return v
	}
	return defaultCgroupRoot
}

func (m *Manager) Setup(containerID string, pid int, memory int64, cpu int) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	cgPath := filepath.Join(m.CgroupRoot, containerID)
	if err := os.MkdirAll(cgPath, 0755); err != nil {
		return fmt.Errorf("failed to create cgroup directory: %v", err)
	}

	// cgroup v2 要求从根到叶子每一层都在 cgroup.subtree_control 里启用相应
	// controller，否则 memory.max / cpu.max 不可写（EACCES，root 也不行）。
	// 在 CI / 未 delegation 的主机上 /sys/fs/cgroup/uml 是我们手动 mkdir 的，
	// 没人给它启用 controller。这里尽力启用：失败不 fatal，交给上层 fallback。
	if err := m.enableControllers(memory > 0, cpu > 0); err != nil {
		return fmt.Errorf("cgroup controllers not delegated under %s: %v (consider running under a delegated scope)", m.CgroupRoot, err)
	}

	// Task IDs can reuse a leaf cgroup. Reset all previous device rules
	// before applying the new launch settings, including rules on an old disk.
	if err := clearIOLimits(cgPath); err != nil {
		return fmt.Errorf("%w: %w", ErrClearIOLimits, err)
	}

	// Move pid to cgroup
	procsFile := filepath.Join(cgPath, "cgroup.procs")
	if err := os.WriteFile(procsFile, []byte(strconv.Itoa(pid)), 0644); err != nil {
		return fmt.Errorf("failed to write cgroup.procs: %v", err)
	}

	// Set memory limit if provided
	if memory > 0 {
		memFile := filepath.Join(cgPath, "memory.max")
		if err := os.WriteFile(memFile, []byte(strconv.FormatInt(memory, 10)), 0644); err != nil {
			return fmt.Errorf("failed to write memory.max: %v", err)
		}
	}

	// Set CPU limit if provided (cgroup v2 cpu.max format: "MAX PERIOD")
	if cpu > 0 {
		if cpu > 1024 {
			return fmt.Errorf("cpu limit exceeds maximum allowed value")
		}
		cpuFile := filepath.Join(cgPath, "cpu.max")
		// e.g. 1 cpu = "100000 100000"
		quota := cpu * 100000
		val := fmt.Sprintf("%d 100000", quota)
		if err := os.WriteFile(cpuFile, []byte(val), 0644); err != nil {
			return fmt.Errorf("failed to write cpu.max: %v", err)
		}
	}

	return nil
}

// enableControllers walks from the cgroup v2 root (/sys/fs/cgroup) down to
// CgroupRoot and enables the requested controllers on each ancestor's
// cgroup.subtree_control. This is necessary because memory.max/cpu.max on a
// leaf cgroup are only writable when every level above has the controller
// enabled. We do NOT require systemd; root can write the root cgroup's
// subtree_control as long as the root cgroup itself has no processes (which is
// the case on systemd-managed hosts where everything lives in a slice).
//
// Missing files / permission errors are returned so the caller can fall back
// to running without limits rather than failing hard.
func (m *Manager) enableControllers(wantMemory, wantCPU bool) error {
	return m.enableControllerSet(wantMemory, wantCPU, false)
}

func (m *Manager) enableControllerSet(wantMemory, wantCPU, wantIO bool) error {
	if !wantMemory && !wantCPU && !wantIO {
		return nil
	}

	// Build the list of ancestor directories from the v2 root down to CgroupRoot.
	root := "/sys/fs/cgroup"
	cgRootAbs, err := filepath.Abs(m.CgroupRoot)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(root, cgRootAbs)
	if err != nil {
		// CgroupRoot is outside /sys/fs/cgroup (e.g. test override). In that case
		// there is nothing to delegate; the test harness sets it up.
		return nil
	}
	// 测试常用 /tmp 下的临时目录，不在真实 cgroup 层级内，不碰真实 /sys/fs/cgroup。
	if strings.HasPrefix(rel, "..") {
		return nil
	}

	var names []string
	if rel != "." {
		names = strings.Split(rel, string(filepath.Separator))
	}

	// Decide which controllers to enable based on what the requested limits
	// actually need and what the v2 root actually offers.
	avail, err := os.ReadFile(filepath.Join(root, "cgroup.controllers"))
	if err != nil {
		return fmt.Errorf("read root cgroup.controllers: %v", err)
	}
	availStr := string(avail)

	var toEnable []string
	if wantMemory && strings.Contains(availStr, "memory") {
		toEnable = append(toEnable, "+memory")
	}
	if wantCPU && strings.Contains(availStr, "cpu") {
		toEnable = append(toEnable, "+cpu")
	}
	if wantIO {
		if !strings.Contains(" "+strings.TrimSpace(availStr)+" ", " io ") {
			return fmt.Errorf("io controller is unavailable")
		}
		toEnable = append(toEnable, "+io")
	}
	if len(toEnable) == 0 {
		// Nothing we can enable; let the subsequent memory.max/cpu.max write
		// produce the canonical error.
		return nil
	}
	val := strings.Join(toEnable, " ")

	// Enable on the root first, then each intermediate level. The leaf
	// (CgroupRoot itself) does not need its own subtree_control because the
	// container cgroup is the one we write limits into — but enabling on the
	// leaf is harmless and keeps the chain consistent for deeper nesting.
	cur := root
	levels := append([]string{}, names...)
	levels = append(levels, "") // include CgroupRoot itself
	for _, name := range levels {
		sc := filepath.Join(cur, "cgroup.subtree_control")
		if err := os.WriteFile(sc, []byte(val), 0644); err != nil {
			// If this level is not writable (e.g. owned by systemd), report it;
			// the caller decides whether to fall back.
			return fmt.Errorf("enable %q on %s: %v", val, sc, err)
		}
		if name != "" {
			cur = filepath.Join(cur, name)
		}
	}
	return nil
}

type IOLimits struct {
	ReadBPS   uint64 `toml:"read_bps" json:"read_bps,omitempty"`
	WriteBPS  uint64 `toml:"write_bps" json:"write_bps,omitempty"`
	ReadIOPS  uint64 `toml:"read_iops" json:"read_iops,omitempty"`
	WriteIOPS uint64 `toml:"write_iops" json:"write_iops,omitempty"`
}

func (l IOLimits) Active() bool { return l != (IOLimits{}) }

func clearIOLimits(cgPath string) error {
	path := filepath.Join(cgPath, "io.max")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil // I/O controller was not enabled for this leaf.
	}
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(data), "\n") {
		dev, _, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		if err := writeControl(path, dev+" rbps=max wbps=max riops=max wiops=max"); err != nil {
			return err
		}
	}
	return nil
}

// SetIO limits the block device backing a file for the UML task's own cgroup.
func (m *Manager) SetIO(containerID, rootfs string, limits IOLimits) error {
	if !limits.Active() {
		return nil
	}
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	var st syscall.Stat_t
	if err := syscall.Stat(rootfs, &st); err != nil {
		return fmt.Errorf("stat I/O device: %w", err)
	}
	major, minor := unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev))
	if major == 0 {
		return fmt.Errorf("I/O limits require a local block-backed rootfs")
	}
	if err := m.enableControllerSet(false, false, true); err != nil {
		return err
	}
	format := func(v uint64) string {
		if v == 0 {
			return "max"
		}
		return strconv.FormatUint(v, 10)
	}
	value := fmt.Sprintf("%d:%d rbps=%s wbps=%s riops=%s wiops=%s", major, minor,
		format(limits.ReadBPS), format(limits.WriteBPS), format(limits.ReadIOPS), format(limits.WriteIOPS))
	return writeControl(filepath.Join(m.CgroupRoot, containerID, "io.max"), value)
}

// ReclaimMemory asks cgroup v2 to reclaim file-backed pages without lowering memory.max.
func (m *Manager) ReclaimMemory(containerID string, bytes int64) error {
	if !validContainerID.MatchString(containerID) || bytes <= 0 {
		return fmt.Errorf("invalid cgroup memory reclaim request")
	}
	// swappiness=0 avoids proactively swapping the task's anonymous memory.
	return writeControl(filepath.Join(m.CgroupRoot, containerID, "memory.reclaim"), strconv.FormatInt(bytes, 10)+" swappiness=0")
}

func writeControl(path, value string) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(value)
	return err
}

// MemoryUnlimited is the sentinel MemoryMax returns for a cgroup whose
// memory.max is the literal "max" (no limit).
const MemoryUnlimited int64 = -1

// MemoryMax reads the cgroup's memory.max in bytes. It returns
// MemoryUnlimited for "max". A missing file (cgroup gone) surfaces the
// os error so callers can distinguish "no limit" from "no cgroup". Invalid
// container IDs and malformed or negative file values also return errors.
func (m *Manager) MemoryMax(containerID string) (int64, error) {
	if !validContainerID.MatchString(containerID) {
		return 0, fmt.Errorf("invalid container ID")
	}
	raw, err := os.ReadFile(filepath.Join(m.CgroupRoot, containerID, "memory.max"))
	if err != nil {
		return 0, err
	}
	return parseMemoryLimit(strings.TrimSpace(string(raw)))
}

// MemoryCurrent reads the cgroup's memory.current (bytes) — live usage
// including reclaimable page cache. Invalid container IDs, file read failures,
// and values that cannot be parsed as signed 64-bit integers return errors.
func (m *Manager) MemoryCurrent(containerID string) (int64, error) {
	if !validContainerID.MatchString(containerID) {
		return 0, fmt.Errorf("invalid container ID")
	}
	raw, err := os.ReadFile(filepath.Join(m.CgroupRoot, containerID, "memory.current"))
	if err != nil {
		return 0, err
	}
	v, cerr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if cerr != nil {
		return 0, fmt.Errorf("parse memory.current: %w", cerr)
	}
	return v, nil
}

// SetMemoryMax writes the cgroup's memory.max. A negative bytes value writes
// the literal "max" (unlimited); otherwise the byte count is written. Invalid
// container IDs and file write failures are returned to the caller.
func (m *Manager) SetMemoryMax(containerID string, bytes int64) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	val := strconv.FormatInt(bytes, 10)
	if bytes < 0 {
		val = "max"
	}
	return os.WriteFile(filepath.Join(m.CgroupRoot, containerID, "memory.max"), []byte(val), 0644)
}

// parseMemoryLimit parses a cgroup v2 memory.max value: the literal "max"
// maps to MemoryUnlimited, otherwise a non-negative byte count.
func parseMemoryLimit(s string) (int64, error) {
	if s == "max" {
		return MemoryUnlimited, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("parse memory.max %q", s)
	}
	return v, nil
}

// Freeze suspends all processes in the cgroup
func (m *Manager) Freeze(containerID string) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	cgPath := filepath.Join(m.CgroupRoot, containerID)
	freezeFile := filepath.Join(cgPath, "cgroup.freeze")
	return os.WriteFile(freezeFile, []byte("1"), 0644)
}

// VerifyV2 confirms the task's control files are backed by a real cgroup.
func (m *Manager) VerifyV2(containerID string) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	dir := filepath.Join(m.CgroupRoot, containerID)
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return fmt.Errorf("locate task cgroup: %w", err)
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return fmt.Errorf("task requires a cgroup v2 filesystem at %s", dir)
	}
	return nil
}

// FreezeAndWait waits until cgroup.events reports that every process is frozen.
// Callers own the matching thaw, including when waiting fails after freezing.
func (m *Manager) FreezeAndWait(ctx context.Context, containerID string) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	dir := filepath.Join(m.CgroupRoot, containerID)
	if err := writeControl(filepath.Join(dir, "cgroup.freeze"), "1"); err != nil {
		return err
	}
	return m.WaitFrozen(ctx, containerID)
}

// FreezeRequested reports the local freezer setting, which excludes inherited
// freezes. A temporary freezer user must preserve a preexisting request.
func (m *Manager) FreezeRequested(containerID string) (bool, error) {
	if !validContainerID.MatchString(containerID) {
		return false, fmt.Errorf("invalid container ID")
	}
	data, err := os.ReadFile(filepath.Join(m.CgroupRoot, containerID, "cgroup.freeze"))
	return strings.TrimSpace(string(data)) == "1", err
}

// Frozen reports whether the kernel has frozen the entire task subtree.
func (m *Manager) Frozen(containerID string) (bool, error) {
	if !validContainerID.MatchString(containerID) {
		return false, fmt.Errorf("invalid container ID")
	}
	data, err := os.ReadFile(filepath.Join(m.CgroupRoot, containerID, "cgroup.events"))
	for _, line := range strings.Split(string(data), "\n") {
		if line == "frozen 1" {
			return true, err
		}
	}
	return false, err
}

// WaitFrozen confirms an existing freeze request without changing its owner.
func (m *Manager) WaitFrozen(ctx context.Context, containerID string) error {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		frozen, err := m.Frozen(containerID)
		if err != nil || frozen {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// Thaw resumes all processes in the cgroup
func (m *Manager) Thaw(containerID string) error {
	if !validContainerID.MatchString(containerID) {
		return fmt.Errorf("invalid container ID")
	}
	cgPath := filepath.Join(m.CgroupRoot, containerID)
	freezeFile := filepath.Join(cgPath, "cgroup.freeze")
	return writeControl(freezeFile, "0")
}

// ContainsPID checks membership in the task's host-managed cgroup.
func (m *Manager) ContainsPID(id string, pid int) (bool, error) {
	if !validContainerID.MatchString(id) || pid <= 0 {
		return false, fmt.Errorf("invalid cgroup or process identity")
	}
	data, err := os.ReadFile(filepath.Join(m.CgroupRoot, id, "cgroup.procs"))
	if err != nil {
		return false, err
	}
	for _, member := range strings.Fields(string(data)) {
		if member == strconv.Itoa(pid) {
			return true, nil
		}
	}
	return false, nil
}

// Kill terminates the task cgroup and its descendants without signalling a numeric PID.
func (m *Manager) Kill(id string) error {
	if !validContainerID.MatchString(id) {
		return fmt.Errorf("invalid container ID")
	}
	file, err := os.OpenFile(filepath.Join(m.CgroupRoot, id, "cgroup.kill"), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = file.WriteString("1")
	closeErr := file.Close()
	if err != nil {
		return err
	}
	return closeErr
}

// WaitEmpty waits for cgroup v2 to confirm that the entire task subtree is empty.
func (m *Manager) WaitEmpty(ctx context.Context, id string) error {
	if !validContainerID.MatchString(id) {
		return fmt.Errorf("invalid container ID")
	}
	dir := filepath.Join(m.CgroupRoot, id)
	events := filepath.Join(dir, "cgroup.events")
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		data, err := os.ReadFile(events)
		if os.IsNotExist(err) {
			if _, statErr := os.Stat(dir); os.IsNotExist(statErr) {
				return nil
			}
		}
		if err != nil {
			return err
		}
		for _, line := range strings.Split(string(data), "\n") {
			if line == "populated 0" {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
