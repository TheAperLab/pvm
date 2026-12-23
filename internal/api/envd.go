package api

// envd.go is pvm's envd-compatible data plane (bucket-5 "E2B drop-in 最大缺
// 口"): the two E2B-conventional listeners official SDKs expect on the
// sandbox host.
//
//	:49982  websocket "envd version" service (SDK create() readiness waits
//	        for a successful ws connect; we handshake and stream one
//	        version frame, then keep the socket open and answer pings);
//	:49983  Connect-JSON RPC:
//	          POST /process.Process/Start      (enveloped, streaming events)
//	          POST /process.Process/SendStdin  (enveloped)
//	          POST /process.Process/{Kill,List,...}
//	          POST /filesystem.Filesystem/{ListDir,Stat,Remove,Move,MakeDir,WatchDir}
//	          GET/POST /files?path=&username=  (raw download/upload)
//
// Command execution routes through the console session marker protocol
// (real guest) or the explicit simulation backend (PVM_EXEC_SIM=1). File
// access is fenced to the task's host workspace dir. Enable with
// PVM_ENVD_ENABLED=1; ports via PVM_ENVD_PORT / PVM_ENVD_WS_PORT.

import (
	"bufio"
	"context"
	"crypto/sha1"
	"crypto/subtle"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"uml-container/internal/console"
	"uml-container/internal/lifecycle"
	"uml-container/internal/metrics"
	"uml-container/internal/state"
)

const (
	envdDefaultPort   = 49983
	envdDefaultWSPort = 49982
	envdReadTimeout   = 2 * time.Minute
	envdWriteTimeout  = 10 * time.Second

	connectCompressedFlag = 0x01
	connectEndStreamFlag  = 0x02
)

var metricEnvdRequests = metrics.Counter("pvm_envd_requests_total", "envd-compat RPC requests", "method")

// StartEnvdListeners brings up the two listeners. Called by NewE2BServer
// when PVM_ENVD_ENABLED=1; errors are fatal (a half-up envd breaks SDK
// readiness worse than no envd).
//
// Exposure control (the envd plane can exec commands and read/write task
// workspaces, so it must never be anonymous):
//   - listeners bind 127.0.0.1 by default; set PVM_ENVD_ADDR to expose them
//     on another interface (e.g. 0.0.0.0 for remote SDKs);
//   - when API_SECRET is set (the same secret protecting /api), every envd
//     request must carry "Authorization: Bearer <API_SECRET>". Keep the
//     secret set whenever PVM_ENVD_ADDR leaves loopback.
func StartEnvdListeners() error {
	return startEnvdListeners(nil)
}

func serverTLSConfig() (*tls.Config, error) {
	certFile, keyFile := os.Getenv("PVM_TLS_CERT_FILE"), os.Getenv("PVM_TLS_KEY_FILE")
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errors.New("PVM_TLS_CERT_FILE and PVM_TLS_KEY_FILE must be set together")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load server TLS certificate: %w", err)
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}, nil
}

func startEnvdListeners(autoMgr *lifecycle.Manager) error {
	tlsConfig, err := serverTLSConfig()
	if err != nil {
		return err
	}
	rpcPort := envdPortFromEnv("PVM_ENVD_PORT", envdDefaultPort)
	wsPort := envdPortFromEnv("PVM_ENVD_WS_PORT", envdDefaultWSPort)
	host := os.Getenv("PVM_ENVD_ADDR")
	if host == "" {
		host = "127.0.0.1"
	}

	rpcLn, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(rpcPort)))
	if err != nil {
		return fmt.Errorf("envd: rpc listen %s:%d: %w", host, rpcPort, err)
	}
	wsLn, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(wsPort)))
	if err != nil {
		rpcLn.Close()
		return fmt.Errorf("envd: ws listen %s:%d: %w", host, wsPort, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/process.Process/", envdAuth(envdActivity(autoMgr, envdProcess)))
	mux.HandleFunc("/filesystem.Filesystem/", envdAuth(envdActivity(autoMgr, envdFilesystem)))
	mux.HandleFunc("/files", envdAuth(envdActivity(autoMgr, envdRawFiles)))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"status":"ok","service":"envd"}`)
	})
	serve := func(ln net.Listener, handler http.Handler) {
		srv := &http.Server{
			Handler: handler, ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout: envdReadTimeout, WriteTimeout: 2 * time.Minute, IdleTimeout: time.Minute,
		}
		if tlsConfig != nil {
			srv.TLSConfig = tlsConfig.Clone()
			_ = srv.ServeTLS(ln, "", "")
			return
		}
		_ = srv.Serve(ln)
	}
	go serve(rpcLn, mux)
	go serve(wsLn, envdAuth(http.HandlerFunc(envdVersionWS)))
	return nil
}

func envdActivity(autoMgr *lifecycle.Manager, next http.HandlerFunc) http.HandlerFunc {
	if autoMgr == nil {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		id, err := envdTaskID(r)
		if err != nil || !idRegex.MatchString(id) {
			envdError(w, http.StatusBadRequest, "a valid sandbox ID is required")
			return
		}
		release := taskLock(id)
		st, err := state.LoadState(id)
		if err != nil {
			release()
			envdError(w, http.StatusNotFound, "sandbox not found")
			return
		}
		resuming := st.AutoResume && (st.Status == state.StatusSuspended || st.Status == state.StatusResuming)
		if resuming {
			deadline := time.Now().Add(defaultSandboxTimeout)
			if st.E2BAutoPause && !st.Deadline.IsZero() && st.Deadline.Before(deadline) {
				unlock, err := state.LockLifecycle(id)
				if err != nil {
					release()
					envdError(w, http.StatusConflict, "sandbox lifecycle is busy")
					return
				}
				current, err := state.LoadState(id)
				if err == nil && current.E2BAutoPause && current.AutoResume &&
					(current.Status == state.StatusSuspended || current.Status == state.StatusResuming) &&
					!current.Deadline.IsZero() && current.Deadline.Before(deadline) {
					current.Deadline = deadline
					err = state.SaveState(id, current)
				}
				unlock()
				if err != nil {
					release()
					envdError(w, http.StatusInternalServerError, "sandbox deadline could not be saved")
					return
				}
			}
			if lifecycle.IsDeepPaused(id) {
				err = autoMgr.DeepResume(id)
			} else {
				err = autoMgr.Resume(id)
			}
			if err == nil {
				st, err = state.LoadState(id)
			}
		}
		if err != nil || (st.Status != state.StatusRunning && st.Status != state.StatusReady) {
			release()
			envdError(w, http.StatusConflict, "sandbox is not running")
			return
		}
		bumpIdleTimer(st, autoMgr)
		release()
		r.Header.Set("X-Task-Id", id)
		next(w, r)
	}
}

// envdAuth enforces the shared API_SECRET bearer token when configured.
// Without a secret the plane stays open (legacy local-only mode) — but the
// listeners default to loopback, so remote exposure requires both opt-ins.
func envdAuth(next http.HandlerFunc) http.HandlerFunc {
	secret := os.Getenv("API_SECRET")
	if secret == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		const prefix = "Bearer "
		if strings.HasPrefix(auth, prefix) && subtle.ConstantTimeCompare([]byte(strings.TrimPrefix(auth, prefix)), []byte(secret)) == 1 {
			next(w, r)
			return
		}
		if token := r.Header.Get("X-Access-Token"); token != "" {
			if id, err := envdTaskID(r); err == nil && idRegex.MatchString(id) {
				if st, err := state.LoadState(id); err == nil && !taskUnusableForExec(st) {
					dir, _ := state.ContainerDir(id)
					stored, err := os.ReadFile(filepath.Join(dir, "envd-token"))
					if err == nil && subtle.ConstantTimeCompare([]byte(token), stored) == 1 {
						r.Header.Set("X-Task-Id", id)
						next(w, r)
						return
					}
				}
			}
		}
		metricEnvdRequests.Inc("unauthorized")
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
	}
}

func envdPortFromEnv(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		var p int
		if _, err := fmt.Sscanf(v, "%d", &p); err == nil && p > 0 && p < 65536 {
			return p
		}
	}
	return def
}

// envdCompatVersion is the envd version PVM advertises. The E2B SDK's
// getInfo() reads it and compares against the version it needs, so the
// REST info view and the :49982 websocket must report the same value.
func envdCompatVersion() string { return "0.1.0" }

// --- version websocket (:49982) ---

// envdVersionWS upgrades the connection, sends the envd version as a JSON text
// frame, and answers pings until the peer closes or a frame read fails. It
// responds with 400 for a missing WebSocket key and 500 if hijacking is unsupported.
func envdVersionWS(w http.ResponseWriter, r *http.Request) {
	// Minimal RFC6455 server: accept the upgrade, send one version text
	// frame, then echo pings until the peer goes away.
	key := r.Header.Get("Sec-WebSocket-Key")
	if key == "" {
		http.Error(w, "not a websocket", http.StatusBadRequest)
		return
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(envdWriteTimeout))

	accept := base64.StdEncoding.EncodeToString(sha1Sum([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")))
	fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", accept)
	ver, _ := json.Marshal(map[string]string{"service": "envd", "version": envdCompatVersion()})
	writeWSFrame(rw, 0x1, ver)
	rw.Flush()

	// Ping/pong/close loop: read frames, answer pings, exit on close/EOF.
	buf := bufio.NewReader(rw)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(envdReadTimeout))
		opcode, payload, err := readWSFrame(buf)
		if err != nil {
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(envdWriteTimeout))
		switch opcode {
		case 0x8: // close
			writeWSFrame(rw, 0x8, nil)
			rw.Flush()
			return
		case 0x9: // ping
			writeWSFrame(rw, 0xA, payload)
			rw.Flush()
		}
	}
}

// writeWSFrame writes one server frame (unmasked, as required for
// server->client).
func writeWSFrame(w io.Writer, opcode byte, payload []byte) {
	var head [10]byte
	head[0] = 0x80 | opcode // FIN + opcode
	n := len(payload)
	switch {
	case n < 126:
		head[1] = byte(n)
		w.Write(head[:2])
	case n < 65536:
		head[1] = 126
		binary.BigEndian.PutUint16(head[2:4], uint16(n))
		w.Write(head[:4])
	default:
		head[1] = 127
		binary.BigEndian.PutUint64(head[2:10], uint64(n))
		w.Write(head[:10])
	}
	w.Write(payload)
}

// readWSFrame reads one client frame (masked). Client-declared lengths are
// capped: a hostile peer must not be able to turn a 64-bit length into a
// huge allocation (or a negative int) before any message-level check runs.
const envdMaxWSFrame = 8 << 20

func readWSFrame(r *bufio.Reader) (opcode byte, payload []byte, err error) {
	var h [2]byte
	if _, err = io.ReadFull(r, h[:]); err != nil {
		return
	}
	opcode = h[0] & 0x0F
	masked := h[1]&0x80 != 0
	length := int(h[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return
		}
		length = int(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err = io.ReadFull(r, ext[:]); err != nil {
			return
		}
		u := binary.BigEndian.Uint64(ext[:])
		if u > envdMaxWSFrame {
			return 0, nil, fmt.Errorf("envd: ws frame too large (%d bytes, max %d)", u, envdMaxWSFrame)
		}
		length = int(u)
	}
	var mask [4]byte
	if masked {
		if _, err = io.ReadFull(r, mask[:]); err != nil {
			return
		}
	}
	payload = make([]byte, length)
	if _, err = io.ReadFull(r, payload); err != nil {
		return
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i%4]
		}
	}
	return
}

// --- Connect envelope helpers (shared with the SDK codec) ---

func envdEncodeEnvelope(payload []byte, flags byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = flags
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func envdReadEnvelope(r io.Reader) (flags byte, payload []byte, err error) {
	var head [5]byte
	if _, err = io.ReadFull(r, head[:]); err != nil {
		return
	}
	n := binary.BigEndian.Uint32(head[1:5])
	if n > 32<<20 {
		return 0, nil, fmt.Errorf("envd: frame too large")
	}
	payload = make([]byte, n)
	if _, err = io.ReadFull(r, payload); err != nil {
		return
	}
	return head[0], payload, nil
}

// --- task routing + workspace ---

func envdTaskID(r *http.Request) (string, error) {
	if t := r.Header.Get("X-Task-Id"); t != "" {
		return t, nil
	}
	if t := r.URL.Query().Get("task"); t != "" {
		return t, nil
	}
	if t := r.Header.Get("E2B-Sandbox-ID"); t != "" {
		return t, nil
	}
	host := r.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	label, _, _ := strings.Cut(host, ".")
	if port, id, ok := strings.Cut(label, "-"); ok && idRegex.MatchString(id) {
		if p, err := strconv.Atoi(port); err == nil && p > 0 && p <= 65535 {
			return id, nil
		}
	}
	// Default: the single live task.
	states, err := state.ListAll()
	if err != nil {
		return "", err
	}
	var eligible string
	for _, st := range states {
		if st != nil && (st.Status == state.StatusRunning || st.Status == state.StatusReady || (st.Status == state.StatusSuspended && st.AutoResume)) {
			if eligible != "" {
				return "", fmt.Errorf("envd: multiple live tasks (send X-Task-Id)")
			}
			eligible = st.ID
		}
	}
	if eligible != "" {
		return eligible, nil
	}
	return "", fmt.Errorf("envd: no live task (send X-Task-Id)")
}

// taskWorkspace is the host dir backing filesystem APIs for a task.
func taskWorkspace(taskID string) (string, error) {
	dir, err := state.ContainerDir(taskID)
	if err != nil {
		return "", err
	}
	ws := filepath.Join(dir, "workspace")
	if err := os.MkdirAll(ws, 0o700); err != nil {
		return "", err
	}
	return ws, nil
}

// fenceJoin joins rel under root, rejecting traversal and symlink escapes.
// When the target does not exist yet (the create/move cases), EvalSymlinks
// cannot resolve the leaf — so the DEEPEST EXISTING ancestor is resolved and
// fenced instead: a workspace symlink pointing outside ("link/new-file")
// is caught at the link, not after MkdirAll/Create followed it out.
//
// The RESOLVED path is returned, never the lexical join: the workspace is
// guest writable, and a guest that swaps a checked intermediate directory
// for a symlink between this check and the caller's open/create/rename
// would otherwise redirect the operation outside the fence (TOCTOU).
// Components below the deepest existing ancestor do not exist yet, so
// nothing can be swapped in for them; operations that materialize them
// (MkdirAll, Create, Rename destination) walk through the verified
// ancestor.
func fenceJoin(root, rel string) (string, error) {
	rel = strings.TrimPrefix(rel, "/")
	p := filepath.Join(root, filepath.Clean("/"+rel))
	if p != root && !strings.HasPrefix(p, root+string(filepath.Separator)) {
		return "", fmt.Errorf("path escapes workspace")
	}
	rootResolved, rerr := filepath.EvalSymlinks(root)
	if rerr != nil {
		return "", fmt.Errorf("resolve workspace: %w", rerr)
	}
	// Walk up from p to the deepest existing path; fence whatever resolves.
	probe := p
	for {
		resolved, err := filepath.EvalSymlinks(probe)
		if err == nil {
			if resolved != rootResolved && !strings.HasPrefix(resolved, rootResolved+string(filepath.Separator)) {
				return "", fmt.Errorf("symlink escapes workspace")
			}
			break
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("resolve %s: %w", probe, err)
		}
		parent := filepath.Dir(probe)
		if parent == probe {
			return "", fmt.Errorf("path escapes workspace") // hit filesystem root without meeting an existing dir
		}
		probe = parent
	}
	resolved, err := filepath.EvalSymlinks(probe)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", probe, err)
	}
	if p == probe {
		return resolved, nil
	}
	// Re-join the not-yet-existing tail below the verified ancestor.
	tail := strings.TrimPrefix(strings.TrimPrefix(p, probe), string(filepath.Separator))
	if tail == "" {
		return resolved, nil
	}
	return filepath.Join(resolved, filepath.FromSlash(tail)), nil
}

// --- process.Process ---

func envdProcess(w http.ResponseWriter, r *http.Request) {
	method := strings.TrimPrefix(r.URL.Path, "/process.Process/")
	metricEnvdRequests.Inc("process." + method)

	task, err := envdTaskID(r)
	if err != nil {
		envdError(w, http.StatusBadRequest, err.Error())
		return
	}

	switch method {
	case "Start":
		envdProcessStart(w, r, task)
	case "SendStdin":
		envdProcessStdin(w, r, task)
	case "SendInput":
		envdSendInput(w, r, task)
	case "StreamInput":
		envdStreamInput(w, r, task)
	case "Kill":
		// The console exec model has no persistent pid table; a kill is
		// satisfied by detaching the session's pending waiters.
		console.Default().Detach(task)
		w.WriteHeader(http.StatusOK)
	case "List":
		writeJSONBody(w, map[string]interface{}{"processes": []interface{}{}})
	default:
		envdError(w, http.StatusNotImplemented, "process.Process/"+method+" not supported by pvm envd")
	}
}

// envdProcessStart runs one command and streams envd-shaped events.
func envdProcessStart(w http.ResponseWriter, r *http.Request, task string) {
	var req struct {
		Process struct {
			Cmd  string            `json:"cmd"`
			Args []string          `json:"args"`
			Envs map[string]string `json:"envs"`
			Cwd  string            `json:"cwd"`
		} `json:"process"`
		Stdin bool             `json:"stdin"`
		PTY   *json.RawMessage `json:"pty"`
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		envdError(w, http.StatusBadRequest, err.Error())
		return
	}
	payload := body
	// Enveloped (application/connect+json) or plain JSON both accepted.
	if len(body) >= 5 && r.Header.Get("Content-Type") == "application/connect+json" {
		if _, p, eerr := envdReadEnvelope(strings.NewReader(string(body))); eerr == nil {
			payload = p
		}
	}
	if jerr := json.Unmarshal(payload, &req); jerr != nil || req.Process.Cmd == "" {
		envdError(w, http.StatusBadRequest, "malformed process.Start request")
		return
	}
	command := req.Process.Cmd
	if len(req.Process.Args) > 0 {
		// "/bin/bash" ["-l","-c","cmd"] shape: the last arg carries the
		// payload; otherwise join args plainly.
		if len(req.Process.Args) >= 2 && req.Process.Args[len(req.Process.Args)-2] == "-c" {
			command = req.Process.Args[len(req.Process.Args)-1]
		} else {
			command = req.Process.Cmd + " " + strings.Join(req.Process.Args, " ")
		}
	}

	prepareEnvdStream(w)
	var writeErr error
	send := func(v any, flags byte) error {
		if writeErr == nil {
			writeErr = sendEnvdFrame(w, v, flags)
		}
		return writeErr
	}
	if err := send(map[string]any{"event": map[string]any{"start": map[string]int{"pid": 1}}}, 0); err != nil {
		return
	}
	channel := "stdout"
	if req.PTY != nil {
		channel = "pty"
	}

	sess, serr := console.Default().Get(task)
	switch {
	case serr == nil:
		res, eerr := sess.ExecStream(r.Context(), command, envdExecTimeout(), func(data []byte) error {
			return send(envdOutputEvent(channel, data), 0)
		})
		if eerr != nil {
			send(map[string]interface{}{"event": map[string]interface{}{"end": map[string]interface{}{"error": eerr.Error()}}}, 0)
			send(map[string]string{}, connectEndStreamFlag)
			return
		}
		send(endEvent(res.ExitCode), 0)
	case os.Getenv("PVM_EXEC_SIM") == "1":
		out := fmt.Sprintf("simulated (%s): %s", task, command)
		send(envdOutputEvent(channel, []byte(out)), 0)
		send(endEvent(0), 0)
	default:
		send(map[string]interface{}{"event": map[string]interface{}{"end": map[string]interface{}{"error": "no console session for task (boot a sandbox or set PVM_EXEC_SIM=1)"}}}, 0)
	}
	send(map[string]string{}, connectEndStreamFlag)
}

func prepareEnvdStream(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/connect+json")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
}

func sendEnvdFrame(w http.ResponseWriter, payload any, flags byte) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return flushEnvd(w, envdEncodeEnvelope(raw, flags))
}

func flushEnvd(w http.ResponseWriter, data []byte) error {
	response := http.NewResponseController(w)
	err := response.SetWriteDeadline(time.Now().Add(envdWriteTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if len(data) > 0 {
		if _, err := w.Write(data); err != nil {
			return err
		}
	}
	if err := response.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	// Keep healthy long-lived streams open between writes.
	_ = response.SetWriteDeadline(time.Time{})
	return nil
}

type envdInput struct {
	Stdin []byte `json:"stdin"`
	PTY   []byte `json:"pty"`
}

type envdProcessSelector struct {
	PID int    `json:"pid"`
	Tag string `json:"tag"`
}

func (input envdInput) writeTo(ctx context.Context, sess *console.Session) error {
	data := input.Stdin
	if input.PTY != nil {
		data = input.PTY
	}
	return sess.WriteStdin(ctx, data, envdWriteTimeout)
}

func envdSendInput(w http.ResponseWriter, r *http.Request, task string) {
	var req struct {
		Process envdProcessSelector `json:"process"`
		Input   envdInput           `json:"input"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		envdError(w, http.StatusBadRequest, "invalid process input")
		return
	}
	sess, err := console.Default().Get(task)
	if err != nil || req.Process.PID != 1 || req.Process.Tag != "" || sess.Stdin() == nil {
		envdError(w, http.StatusNotFound, "console process not found")
		return
	}
	if err := req.Input.writeTo(r.Context(), sess); err != nil {
		envdError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSONBody(w, map[string]any{})
}

func envdStreamInput(w http.ResponseWriter, r *http.Request, task string) {
	sess, err := console.Default().Get(task)
	if err != nil || sess.Stdin() == nil {
		envdError(w, http.StatusNotFound, "console process not found")
		return
	}
	response := http.NewResponseController(w)
	_ = response.EnableFullDuplex()
	prepareEnvdStream(w)
	if err := flushEnvd(w, nil); err != nil {
		return
	}
	end := func(code, message string) {
		_ = sendEnvdFrame(w, map[string]any{"error": map[string]string{"code": code, "message": message}}, connectEndStreamFlag)
	}
	started := false
	for {
		_ = response.SetReadDeadline(time.Now().Add(envdReadTimeout))
		flags, payload, err := envdReadEnvelope(r.Body)
		if errors.Is(err, io.EOF) || (err == nil && flags == connectEndStreamFlag) {
			if !started {
				end("invalid_argument", "missing input stream start")
				return
			}
			if sendEnvdFrame(w, map[string]any{}, 0) == nil {
				_ = sendEnvdFrame(w, map[string]any{}, connectEndStreamFlag)
			}
			return
		}
		var event struct {
			Start *struct {
				Process envdProcessSelector `json:"process"`
			} `json:"start"`
			Data *struct {
				Input envdInput `json:"input"`
			} `json:"data"`
			Keepalive *struct{} `json:"keepalive"`
		}
		if err != nil || flags != 0 || json.Unmarshal(payload, &event) != nil {
			end("invalid_argument", "invalid input stream frame")
			return
		}
		switch {
		case !started && event.Start != nil && event.Start.Process.PID == 1 && event.Start.Process.Tag == "" && event.Data == nil:
			started = true
		case started && event.Start == nil && event.Data != nil:
			if err := event.Data.Input.writeTo(r.Context(), sess); err != nil {
				end("unavailable", err.Error())
				return
			}
		case started && event.Start == nil && event.Keepalive != nil:
		default:
			end("invalid_argument", "unexpected input stream event")
			return
		}
	}
}

func envdProcessStdin(w http.ResponseWriter, r *http.Request, task string) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	payload := body
	if len(body) >= 5 {
		if _, p, err := envdReadEnvelope(strings.NewReader(string(body))); err == nil {
			payload = p
		}
	}
	var req struct {
		Data string `json:"data"`
	}
	_ = json.Unmarshal(payload, &req)
	sess, err := console.Default().Get(task)
	if err != nil {
		envdError(w, http.StatusNotFound, err.Error())
		return
	}
	raw, err := base64.StdEncoding.DecodeString(req.Data)
	if err != nil {
		raw = []byte(req.Data) // tolerate literal input
	}
	if werr := sess.WriteStdin(r.Context(), raw, envdWriteTimeout); werr != nil {
		envdError(w, http.StatusInternalServerError, werr.Error())
		return
	}
	w.WriteHeader(http.StatusOK)
}

func envdExecTimeout() time.Duration {
	if v := os.Getenv("PVM_EXEC_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return 30 * time.Second
}

func envdOutputEvent(channel string, data []byte) map[string]any {
	return map[string]any{"event": map[string]any{"data": map[string][]byte{channel: data}}}
}

func endEvent(code int) map[string]interface{} {
	return map[string]interface{}{"event": map[string]interface{}{"end": map[string]interface{}{"exitCode": code}}}
}

// --- filesystem.Filesystem ---

func envdFilesystem(w http.ResponseWriter, r *http.Request) {
	method := strings.TrimPrefix(r.URL.Path, "/filesystem.Filesystem/")
	metricEnvdRequests.Inc("filesystem." + method)

	task, err := envdTaskID(r)
	if err != nil {
		envdError(w, http.StatusBadRequest, err.Error())
		return
	}
	ws, err := taskWorkspace(task)
	if err != nil {
		envdError(w, http.StatusInternalServerError, err.Error())
		return
	}

	var req map[string]string
	if r.Body != nil {
		raw, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		_ = json.Unmarshal(raw, &req)
	}
	if req == nil {
		req = map[string]string{}
	}

	switch method {
	case "ListDir":
		p, ferr := fenceJoin(ws, req["path"])
		if ferr != nil {
			envdError(w, http.StatusBadRequest, ferr.Error())
			return
		}
		entries, lerr := listDirEntries(p)
		if lerr != nil {
			envdError(w, http.StatusNotFound, lerr.Error())
			return
		}
		writeJSONBody(w, map[string]interface{}{"entries": entries})
	case "Stat":
		p, ferr := fenceJoin(ws, req["path"])
		if ferr != nil {
			envdError(w, http.StatusBadRequest, ferr.Error())
			return
		}
		entry, serr := statEntry(p)
		if serr != nil {
			envdError(w, http.StatusNotFound, serr.Error())
			return
		}
		writeJSONBody(w, map[string]interface{}{"entry": entry})
	case "MakeDir":
		p, ferr := fenceJoin(ws, req["path"])
		if ferr != nil {
			envdError(w, http.StatusBadRequest, ferr.Error())
			return
		}
		if err := os.MkdirAll(p, 0o755); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		entry, _ := statEntry(p)
		writeJSONBody(w, map[string]interface{}{"entry": entry})
	case "Remove":
		p, ferr := fenceJoin(ws, req["path"])
		if ferr != nil {
			envdError(w, http.StatusBadRequest, ferr.Error())
			return
		}
		if err := os.RemoveAll(p); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.WriteHeader(http.StatusOK)
	case "Move":
		from, ferr := fenceJoin(ws, req["source"])
		to, terr := fenceJoin(ws, req["destination"])
		if ferr != nil || terr != nil {
			envdError(w, http.StatusBadRequest, "bad source/destination")
			return
		}
		if err := os.Rename(from, to); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		entry, _ := statEntry(to)
		writeJSONBody(w, map[string]interface{}{"entry": entry})
	case "WatchDir":
		envdWatchDir(w, r, ws, req["path"])
	default:
		envdError(w, http.StatusNotImplemented, "filesystem.Filesystem/"+method+" not supported")
	}
}

type envdFileEntry struct {
	Name    string `json:"name"`
	Type    string `json:"type"` // FILE | DIRECTORY
	Size    int64  `json:"size,omitempty"`
	ModTime string `json:"modTime,omitempty"`
}

func listDirEntries(dir string) ([]envdFileEntry, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := make([]envdFileEntry, 0, len(des))
	for _, de := range des {
		e := envdFileEntry{Name: de.Name(), Type: "FILE"}
		if de.IsDir() {
			e.Type = "DIRECTORY"
		} else if fi, err := de.Info(); err == nil {
			e.Size = fi.Size()
			e.ModTime = fi.ModTime().UTC().Format(time.RFC3339Nano)
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func statEntry(p string) (*envdFileEntry, error) {
	fi, err := os.Stat(p)
	if err != nil {
		return nil, err
	}
	e := &envdFileEntry{Name: filepath.Base(p), Type: "FILE", Size: fi.Size(), ModTime: fi.ModTime().UTC().Format(time.RFC3339)}
	if fi.IsDir() {
		e.Type = "DIRECTORY"
		e.Size = 0
	}
	return e, nil
}

// envdWatchDir streams directory change events (poll-based diff).
func envdWatchDir(w http.ResponseWriter, r *http.Request, ws, rel string) {
	p, ferr := fenceJoin(ws, rel)
	if ferr != nil {
		envdError(w, http.StatusBadRequest, ferr.Error())
		return
	}
	snapshot := func() (map[string]envdFileEntry, error) {
		entries, err := listDirEntries(p)
		if err != nil {
			return nil, err
		}
		out := make(map[string]envdFileEntry, len(entries))
		for _, e := range entries {
			out[e.Name] = e
		}
		return out, nil
	}
	prev, err := snapshot()
	if err != nil {
		envdError(w, http.StatusNotFound, "watch directory unavailable")
		return
	}
	prepareEnvdStream(w)
	if err := flushEnvd(w, nil); err != nil {
		return
	}
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			cur, err := snapshot()
			if err != nil {
				_ = sendEnvdFrame(w, map[string]any{"error": map[string]string{"code": "unavailable", "message": "watch directory became unavailable"}}, connectEndStreamFlag)
				return
			}
			for name, e := range cur {
				if old, ok := prev[name]; !ok || old != e {
					if sendEnvdFrame(w, map[string]any{"event": map[string]any{"name": name, "type": "CHANGED", "entry": e}}, 0) != nil {
						return
					}
				}
			}
			for name := range prev {
				if _, ok := cur[name]; !ok {
					if sendEnvdFrame(w, map[string]any{"event": map[string]any{"name": name, "type": "REMOVED"}}, 0) != nil {
						return
					}
				}
			}
			prev = cur
		}
	}
}

// --- raw /files ---

func envdRawFiles(w http.ResponseWriter, r *http.Request) {
	metricEnvdRequests.Inc("files")
	task, err := envdTaskID(r)
	if err != nil {
		envdError(w, http.StatusBadRequest, err.Error())
		return
	}
	ws, err := taskWorkspace(task)
	if err != nil {
		envdError(w, http.StatusInternalServerError, err.Error())
		return
	}
	path := r.URL.Query().Get("path")
	if path == "" {
		envdError(w, http.StatusBadRequest, "path required")
		return
	}
	p, ferr := fenceJoin(ws, path)
	if ferr != nil {
		envdError(w, http.StatusBadRequest, ferr.Error())
		return
	}
	response := http.NewResponseController(w)
	writer := envdFileWriter{ResponseWriter: w, response: response}
	switch r.Method {
	case http.MethodGet:
		http.ServeFile(writer, r, p)
	case http.MethodPost:
		const maxUpload = 256 << 20
		if r.ContentLength > maxUpload {
			envdError(w, http.StatusRequestEntityTooLarge, "file exceeds upload limit")
			return
		}
		// The response can wait for a healthy upload. Arm its write deadline
		// when headers or response bytes are sent.
		_ = response.SetWriteDeadline(time.Time{})
		w = writer
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		dst, err := os.CreateTemp(filepath.Dir(p), ".envd-upload-")
		if err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer os.Remove(dst.Name())
		if info, err := os.Stat(p); err == nil && info.Mode().IsRegular() {
			if err := dst.Chmod(info.Mode().Perm()); err != nil {
				_ = dst.Close()
				envdError(w, http.StatusInternalServerError, err.Error())
				return
			}
		}
		body := http.MaxBytesReader(writer.ResponseWriter, r.Body, maxUpload)
		if _, err := io.Copy(dst, envdFileReader{Reader: body, response: response}); err != nil {
			_ = dst.Close()
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				envdError(w, http.StatusRequestEntityTooLarge, "file exceeds upload limit")
			} else {
				envdError(w, http.StatusInternalServerError, err.Error())
			}
			return
		}
		if err := errors.Join(dst.Sync(), dst.Close()); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if err := os.Rename(dst.Name(), p); err != nil {
			envdError(w, http.StatusInternalServerError, err.Error())
			return
		}
		w.WriteHeader(http.StatusOK)
	default:
		envdError(w, http.StatusMethodNotAllowed, "GET/POST only")
	}
}

type envdFileReader struct {
	io.Reader
	response *http.ResponseController
}

func (r envdFileReader) Read(p []byte) (int, error) {
	if err := r.response.SetReadDeadline(time.Now().Add(envdReadTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	return r.Reader.Read(p)
}

type envdFileWriter struct {
	http.ResponseWriter
	response *http.ResponseController
}

func (w envdFileWriter) WriteHeader(status int) {
	_ = w.response.SetWriteDeadline(time.Now().Add(envdWriteTimeout))
	w.ResponseWriter.WriteHeader(status)
}

func (w envdFileWriter) Write(p []byte) (int, error) {
	if err := w.response.SetWriteDeadline(time.Now().Add(envdWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	return w.ResponseWriter.Write(p)
}

// --- helpers ---

func envdError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": "envd_error", "message": msg})
}

func writeJSONBody(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func sha1Sum(b []byte) []byte {
	s := sha1.Sum(b)
	return s[:]
}
