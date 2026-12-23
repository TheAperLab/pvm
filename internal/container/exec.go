package container

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"uml-container/internal/cgroup"
	"uml-container/internal/console"
	"uml-container/internal/log"
	"uml-container/internal/state"
)

const (
	DefaultExecTimeout = 30 * time.Second
	execRequestLimit   = 16 << 10
	execHandshake      = 5 * time.Second
)

type execRequest struct {
	Args    [][]byte
	Timeout time.Duration
}

type execReply struct {
	Output   []byte
	ExitCode *int
	Error    string
}

// execSocket opens the owner-only console directory without following a
// symlink. The fd path also fits sockaddr_un for long container IDs.
func execSocket(id string) (*os.File, string, error) {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return nil, "", err
	}
	logDir, err := os.OpenFile(filepath.Join(dir, "logs"), syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, "", err
	}
	info, err := logDir.Stat()
	if err == nil && info.Mode().Perm()&0o077 != 0 {
		err = errors.New("console directory must be owner-only")
	}
	if err != nil {
		logDir.Close()
		return nil, "", err
	}
	return logDir, fmt.Sprintf("/proc/self/fd/%d/exec.sock", logDir.Fd()), nil
}

// startExecSocket runs while the launcher owns the container's runtime lock.
// A missing local endpoint should not prevent the guest from booting.
func startExecSocket(id string, session *console.Session) func() {
	dir, path, err := execSocket(id)
	if err == nil {
		var stop func()
		stop, err = serveExecSocket(dir, path, session)
		if err == nil {
			return stop
		}
		_ = dir.Close()
	}
	log.Default().Warnf("local exec unavailable for %s: %v", id, err)
	return func() {}
}

func serveExecSocket(dir *os.File, path string, session *console.Session) (func(), error) {
	var info syscall.Stat_t
	if err := syscall.Fstat(int(dir.Fd()), &info); err != nil {
		return nil, err
	}
	if int(info.Uid) != os.Geteuid() {
		return nil, errors.New("console directory must belong to the launcher")
	}
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSocket != 0 {
		// The runtime lock excludes another launcher for this container.
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for {
			conn, err := listener.AcceptUnix()
			if err != nil {
				return
			}
			go serveExec(ctx, conn, session)
		}
	}()
	return func() {
		cancel()
		_ = listener.Close()
		_ = dir.Close()
	}, nil
}

func serveExec(parent context.Context, conn *net.UnixConn, session *console.Session) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(execHandshake))
	encoder := json.NewEncoder(conn)
	var req execRequest
	if err := json.NewDecoder(io.LimitReader(conn, execRequestLimit)).Decode(&req); err != nil || req.Timeout <= 0 {
		_ = encoder.Encode(execReply{Error: "invalid exec request"})
		return
	}
	id := session.ID()
	admitted, err := execRunningState(id)
	if err != nil {
		_ = encoder.Encode(execReply{Error: err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(parent, req.Timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline.Add(time.Second))
	// Each connection carries one request. EOF means the client went away.
	go func() {
		_, _ = io.Copy(io.Discard, conn)
		cancel()
	}()
	res, err := session.ExecArgsWithInputLock(ctx, req.Args, req.Timeout, func(p []byte) error {
		return encoder.Encode(execReply{Output: p})
	}, func() (func(), error) {
		return lockExecInput(id, admitted)
	})
	if err != nil {
		_ = encoder.Encode(execReply{Error: err.Error()})
		return
	}
	_ = encoder.Encode(execReply{ExitCode: &res.ExitCode})
}

func execRunningState(id string) (*state.ContainerState, error) {
	st, err := state.LoadState(id)
	if errors.Is(err, os.ErrNotExist) || err == nil && st.Status != state.StatusRunning {
		return nil, fmt.Errorf("container %q is not running", id)
	}
	if err != nil {
		return nil, err
	}
	cg := cgroup.NewManager()
	frozen, frozenErr := cg.Frozen(id)
	freezing, freezingErr := cg.FreezeRequested(id)
	if frozen || freezing {
		return nil, fmt.Errorf("container %q is frozen", id)
	}
	for _, err := range []error{frozenErr, freezingErr} {
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("check freezer for container %q: %w", id, err)
		}
	}
	return st, nil
}

func lockExecInput(id string, admitted *state.ContainerState) (func(), error) {
	// Fail fast because lifecycle hooks can already own this lock while they
	// wait for the console. Hold it through the write to serialize with pause.
	unlock, err := state.LockLifecycle(id)
	if err != nil {
		return nil, fmt.Errorf("acquire lifecycle lock for container %q: %w", id, err)
	}
	current, err := execRunningState(id)
	if err == nil && (current.PID != admitted.PID ||
		current.Metadata[state.MetaPIDStart] != admitted.Metadata[state.MetaPIDStart] ||
		len(current.Transitions) != len(admitted.Transitions)) {
		err = fmt.Errorf("container %q changed while exec was queued", id)
	}
	if err != nil {
		unlock()
		return nil, err
	}
	return unlock, nil
}

// Exec runs argv through a live guest's console and copies the combined
// output to stdout. The exit status is reported by the guest.
func Exec(ctx context.Context, id string, argv []string, timeout time.Duration, stdout io.Writer) (int, error) {
	if len(argv) == 0 || argv[0] == "" || timeout <= 0 {
		return 0, errors.New("a program and positive timeout are required")
	}
	req := execRequest{Args: make([][]byte, len(argv)), Timeout: timeout}
	for i, arg := range argv {
		req.Args[i] = []byte(arg)
	}
	data, err := json.Marshal(req)
	if err != nil {
		return 0, err
	}
	if len(data) > execRequestLimit {
		return 0, errors.New("program arguments exceed the exec request limit")
	}

	dir, path, err := execSocket(id)
	if err != nil {
		return 0, fmt.Errorf("container %q has no accessible exec console: %w", id, err)
	}
	dialer := net.Dialer{Timeout: execHandshake}
	conn, err := dialer.DialContext(ctx, "unix", path)
	dir.Close()
	if err != nil {
		return 0, fmt.Errorf("container %q has no accessible exec console: %w", id, err)
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(timeout).Add(execHandshake))
	if _, err := io.Copy(conn, bytes.NewReader(data)); err != nil {
		return 0, err
	}
	decoder := json.NewDecoder(conn)
	for {
		var reply execReply
		if err := decoder.Decode(&reply); err != nil {
			return 0, fmt.Errorf("read guest exec result: %w", err)
		}
		if reply.Error != "" {
			return 0, errors.New(reply.Error)
		}
		if reply.ExitCode != nil {
			if *reply.ExitCode < 0 || *reply.ExitCode > 255 {
				return 0, errors.New("invalid guest exit status")
			}
			return *reply.ExitCode, nil
		}
		if _, err := stdout.Write(reply.Output); err != nil {
			return 0, err
		}
	}
}
