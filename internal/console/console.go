// Package console provides guest-console sessions for UML containers: a
// per-container ring buffer of console output plus a stdin writer, and a
// line-marker exec protocol that runs commands in the guest's interactive
// console shell and captures stdout/stderr plus exit code.
//
// This is pvm's "guest agent": instead of baking a daemon into every rootfs,
// the host drives the console the operator would otherwise use by hand. It
// requires the guest to boot to an interactive shell on the console (the
// default for the minimal rootfses pvm ships). Sessions degrade gracefully:
// containers booted without a console session (interactive mode, or an old
// server process) report ErrNoSession and callers fall back.
package console

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"
)

// ErrNoSession is returned when the container has no attached console
// session (interactive boot, already exited, or pre-upgrade process).
var ErrNoSession = errors.New("console: no session attached")

// ErrNoStdin is returned when the session exists but the guest console has
// no writable stdin channel.
var ErrNoStdin = errors.New("console: session has no stdin writer")

// ErrOutputLost reports that command output was evicted before it could be read.
var ErrOutputLost = errors.New("console: command output lost (ring buffer overrun)")

// ErrStdinDesynchronized requires a fresh console input attachment.
var ErrStdinDesynchronized = errors.New("console: an exec script was partially written; reattach console stdin")

// Result carries one console exec outcome.
type Result struct {
	Stdout   string
	ExitCode int
	// Duration is wall time from marker write to END marker observation.
	Duration time.Duration
	// Simulated marks results produced by the sim backend (no guest).
	Simulated bool
}

// Session is one container's console. Output written by the guest is
// appended (by the launcher's copy goroutines through a TeeWriter) to the
// ring buffer; marker waits scan the tail; stdin writes reach the guest's
// console input.
type Session struct {
	id string

	mu   sync.Mutex
	cond *sync.Cond
	// ring is a TRUE circular buffer of maxLen bytes: head is the offset of
	// the oldest retained byte, size how many bytes are retained. The old
	// slice-shift design memmoved the whole 256KiB window on every
	// overflowing write (measured ~5.5µs/op steady state, ~100x a two-segment
	// ring copy), all under mu.
	ring   []byte
	head   int
	size   int
	maxLen int
	// total counts every byte ever appended; the ring holds the last
	// maxLen of them. Offsets handed to waitTailSince are absolute
	// (monotonic), so ring wrap-around cannot alias positions.
	total int64

	stdinMu  sync.Mutex
	stdin    *sessionStdin
	stdinSem chan struct{}

	// execSem serializes Exec calls on one session: concurrent Execs would
	// interleave two marker scripts in the same stdin stream and attribute
	// output/exit codes to the wrong caller (the BEGIN/END markers of one
	// run could bracket the other's output).
	execSem chan struct{}

	closed bool
}

const (
	defaultRingSize = 256 * 1024
	// BusyBox ash's default line editor reserves two bytes for the newline
	// and terminator. Count the entire script line, including the markers.
	execArgsLineLimit = 1024 - 2
	// The lifecycle lock covers only a bounded submission to the pipe.
	guardedWriteTimeout = time.Second
)

// newSession creates a session retaining ringSize bytes of console output.
// A nonpositive ringSize uses defaultRingSize; stdin must be attached separately.
func newSession(id string, ringSize int) *Session {
	if ringSize <= 0 {
		ringSize = defaultRingSize
	}
	s := &Session{
		id: id, ring: make([]byte, ringSize), maxLen: ringSize,
		execSem:  make(chan struct{}, 1),
		stdinSem: make(chan struct{}, 1),
	}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// ID returns the container id the session belongs to.
func (s *Session) ID() string { return s.id }

// Write appends guest output, retaining only the most recent maxLen bytes.
// It returns io.ErrClosedPipe if the session is closed. When p exceeds the
// window, only its tail is retained and the returned count is maxLen;
// otherwise the count is len(p).
func (s *Session) Write(p []byte) (int, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, io.ErrClosedPipe
	}
	n := len(p)
	s.total += int64(n)
	if n >= s.maxLen {
		// Keep the last maxLen bytes of p alone.
		p = p[n-s.maxLen:]
		n2 := copy(s.ring, p)
		s.head, s.size = 0, n2
	} else {
		// Advance head past the bytes this write evicts.
		drop := s.size + n - s.maxLen
		if drop > 0 {
			s.head = (s.head + drop) % s.maxLen
			s.size -= drop
		}
		tail := (s.head + s.size) % s.maxLen
		first := copy(s.ring[tail:], p)
		if first < len(p) {
			copy(s.ring, p[first:])
		}
		s.size += len(p)
	}
	s.cond.Broadcast()
	s.mu.Unlock()
	return len(p), nil
}

// readAtLocked copies len(out) bytes starting at absolute offset off into out
// and returns the number copied. The requested range must be entirely within
// the retained output, and callers must hold mu.
func (s *Session) readAtLocked(off int64, out []byte) int {
	oldest := s.total - int64(s.size)
	start := int(off-oldest) + s.head
	n := copy(out, s.ring[start%s.maxLen:])
	if n < len(out) {
		n += copy(out[n:], s.ring[:])
	}
	return n
}

// oldestLocked is the absolute offset of the oldest retained byte.
func (s *Session) oldestLocked() int64 { return s.total - int64(s.size) }

// SetStdin attaches the guest console stdin writer (the exec.Cmd pipe).
func (s *Session) SetStdin(w io.WriteCloser) {
	s.stdinMu.Lock()
	s.stdin = nil
	if w != nil {
		s.stdin = &sessionStdin{session: s, writer: w}
	}
	s.stdinMu.Unlock()
}

// Stdin returns a serialized writer to the current stdin pipe (nil when absent).
func (s *Session) Stdin() io.WriteCloser {
	w := s.stdinWriter()
	if w == nil {
		return nil
	}
	return w
}

// WriteStdin bounds both the wait for the console and the pipe write.
func (s *Session) WriteStdin(ctx context.Context, p []byte, timeout time.Duration) error {
	w := s.stdinWriter()
	if w == nil {
		return ErrNoStdin
	}
	if _, ok := w.writer.(interface{ SetWriteDeadline(time.Time) error }); !ok {
		return errors.ErrUnsupported
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	_, err := w.write(ctx, p, deadline, false, nil)
	return err
}

func (s *Session) stdinWriter() *sessionStdin {
	s.stdinMu.Lock()
	defer s.stdinMu.Unlock()
	return s.stdin
}

type sessionStdin struct {
	session        *Session
	writer         io.WriteCloser
	desynchronized bool // guarded by the session's stdinSem
}

func (w *sessionStdin) Write(p []byte) (int, error) {
	return w.write(context.Background(), p, time.Time{}, false, nil)
}

func (w *sessionStdin) Close() error { return w.writer.Close() }

func (w *sessionStdin) write(ctx context.Context, p []byte, deadline time.Time, markerScript bool, lockInput func() (func(), error)) (int, error) {
	select {
	case w.session.stdinSem <- struct{}{}:
		defer func() { <-w.session.stdinSem }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if w.desynchronized {
		return 0, ErrStdinDesynchronized
	}
	if lockInput != nil {
		unlock, err := lockInput()
		if err != nil {
			return 0, err
		}
		defer unlock()
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if limit := time.Now().Add(guardedWriteTimeout); limit.Before(deadline) {
			deadline = limit
		}
	}
	if !deadline.IsZero() {
		if pipe, ok := w.writer.(interface{ SetWriteDeadline(time.Time) error }); ok {
			if err := pipe.SetWriteDeadline(deadline); err != nil {
				return 0, fmt.Errorf("set write deadline: %w", err)
			}
			defer pipe.SetWriteDeadline(time.Time{})
			if !markerScript || lockInput != nil {
				interrupted := make(chan struct{})
				stop := context.AfterFunc(ctx, func() {
					_ = pipe.SetWriteDeadline(time.Now())
					close(interrupted)
				})
				defer func() {
					// Wait for cancellation to finish before resetting the
					// deadline and handing the pipe to the next writer.
					if !stop() {
						<-interrupted
					}
				}()
			}
		} else if lockInput != nil {
			return 0, errors.ErrUnsupported
		}
	}
	n, err := w.writer.Write(p)
	if !deadline.IsZero() && n < len(p) {
		if err == nil {
			err = io.ErrShortWrite
		}
		if ctxErr := ctx.Err(); ctxErr != nil && (!markerScript || lockInput != nil) {
			err = errors.Join(err, ctxErr)
		}
		if markerScript && n > 0 {
			w.desynchronized = true
			err = errors.Join(err, ErrStdinDesynchronized)
		}
	}
	return n, err
}

// Close marks the session dead and wakes all waiters.
func (s *Session) Close() {
	s.mu.Lock()
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()
}

// Tail returns a copy of up to max bytes of the most recent console output.
// A nonpositive max defaults to 4096 bytes.
func (s *Session) Tail(max int) []byte {
	if max <= 0 {
		max = 4096
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.size <= max {
		out := make([]byte, s.size)
		s.readAtLocked(s.oldestLocked(), out)
		return out
	}
	out := make([]byte, max)
	s.readAtLocked(s.total-int64(max), out)
	return out
}

// Total returns the absolute append counter (monotonic; see Since).
func (s *Session) Total() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.total
}

// Since blocks until bytes beyond the absolute offset off appear (bounded
// by timeout) and returns them with the new absolute offset. The exported
// form of waitTailSince for streaming consumers (SSE console tail).
func (s *Session) Since(ctx context.Context, off int64, timeout time.Duration) ([]byte, int64, error) {
	chunk, end, err := s.waitTailSince(ctx, int(off), timeout)
	if err != nil {
		return nil, off, err
	}
	return chunk, end, nil
}

// waitTailSince waits for bytes beyond the absolute append offset off and
// returns the retained bytes and their absolute end offset. An offset older
// than the retained window is clamped forward, so evicted bytes are omitted.
// A closed session returns io.ErrClosedPipe; cancellation returns ctx.Err(),
// and expiry without new output returns a timeout error.
func (s *Session) waitTailSince(ctx context.Context, off int, timeout time.Duration) ([]byte, int64, error) {
	deadline := time.Now().Add(timeout)
	done := ctx.Done()
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return nil, 0, io.ErrClosedPipe
		}
		if oldest := s.oldestLocked(); int64(off) < oldest {
			off = int(oldest)
		}
		if s.total > int64(off) {
			out := make([]byte, s.total-int64(off))
			s.readAtLocked(int64(off), out)
			end := s.total
			s.mu.Unlock()
			return out, end, nil
		}
		s.mu.Unlock()

		// sync.Cond has no context integration; poll at a small interval
		// instead of blocking indefinitely on Broadcast.
		select {
		case <-time.After(50 * time.Millisecond):
			if time.Now().After(deadline) {
				return nil, 0, fmt.Errorf("console: tail wait timeout after %s", timeout)
			}
		case <-done:
			return nil, 0, ctx.Err()
		}
	}
}

// Manager tracks live console sessions keyed by container id. The package
// default is process-global so the API layer can reach sessions created by
// the container manager without plumbing.
type Manager struct {
	mu       sync.Mutex
	sessions map[string]*Session
}

var defaultManager = &Manager{sessions: map[string]*Session{}}

// Default returns the process-global console manager.
func Default() *Manager { return defaultManager }

// Attach creates (or returns) the session for id.
func (m *Manager) Attach(id string) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[id]; ok {
		return s
	}
	s := newSession(id, defaultRingSize)
	m.sessions[id] = s
	return s
}

// Get returns the session for id or ErrNoSession wrapped in nil.
func (m *Manager) Get(id string) (*Session, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok := m.sessions[id]; ok && !s.closed {
		return s, nil
	}
	return nil, ErrNoSession
}

// Detach closes and forgets the session for id (idempotent).
func (m *Manager) Detach(id string) {
	m.mu.Lock()
	s := m.sessions[id]
	delete(m.sessions, id)
	m.mu.Unlock()
	if s != nil {
		s.Close()
	}
}

// List returns the ids of all live sessions.
func (m *Manager) List() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := make([]string, 0, len(m.sessions))
	for id := range m.sessions {
		ids = append(ids, id)
	}
	return ids
}

// findMarkerEnd locates the END marker "__PVM_E_<token>__:<exit>" in
// collected bytes WITHOUT regex: the token is random so MustCompile ran per
// Exec (~20-50µs on the per-tool-call path). Returns (start, end, exit)
// with exit = -1 when no complete marker is present; end points just past
// the digits (mirroring the old regex `__PVM_E_<tok>__:([0-9]+)` capture
// semantics). The digits must be followed by a complete line terminator
// (LF or CRLF) before the marker is accepted: console output arrives in
// chunks, so a buffer that ends right after the first digit of a
// multi-digit status (e.g. "1" of "127") must keep waiting instead of
// reporting the wrong exit code. The interactive shell echoes the typed
// command (literal $?), which must NOT match — the digit requirement
// guarantees that.
func findMarkerEnd(collected []byte, token string) (int, int, int) {
	prefix := []byte("__PVM_E_" + token + "__:")
	for from := 0; ; {
		i := bytes.Index(collected[from:], prefix)
		if i < 0 {
			return -1, -1, -1
		}
		start := from + i
		digits := start + len(prefix)
		j := digits
		for j < len(collected) && collected[j] >= '0' && collected[j] <= '9' {
			j++
		}
		if j == digits {
			from = start + 1
			continue
		}
		// Require a complete line terminator after the digits. Anything
		// still missing means the marker line is only partially received;
		// report "not found" so the caller keeps collecting.
		if j >= len(collected) {
			return -1, -1, -1
		}
		switch collected[j] {
		case '\n':
			// LF: complete.
		case '\r':
			// CRLF: a trailing CR alone may still be completed by the
			// next chunk, so wait for the LF.
			if j+1 >= len(collected) {
				return -1, -1, -1
			}
			if collected[j+1] != '\n' {
				from = start + 1
				continue
			}
		default:
			// Digits glued to other bytes are not a well-formed marker
			// line; skip this candidate.
			from = start + 1
			continue
		}
		exit := 0
		for _, c := range collected[digits:j] {
			exit = exit*10 + int(c-'0')
		}
		return start, j, exit
	}
}

// Exec runs cmd in the guest's console shell and captures its output.
//
// Protocol: two marker echoes bracket the command. BEGIN is written before
// the command; END carries the command's exit status ($? expanded by the
// guest shell — the echoed literal `$?` in the input stream does not match
// the numeric pattern). Everything between the markers is the output.
// Output and exit status are guest-attested: a guest can forge the markers.
// A nonzero guest exit code is returned in Result, not as an error.
//
// Calls on one session are serialized. Nonpositive timeout defaults to 30
// seconds and bounds both the marker wait and writes to the guest stdin pipe.
// Time spent waiting for another Exec is bounded by the context. Cancellation or timeout does
// not stop the guest command. Missing stdin returns ErrNoStdin; token and
// stdin write failures propagate. Cancellation while waiting for another Exec
// or checked before a tail wait returns ctx.Err(); tail-wait errors, including
// closure or cancellation, are converted to an exec timeout error.
func (s *Session) Exec(ctx context.Context, cmd string, timeout time.Duration) (*Result, error) {
	return s.exec(ctx, cmd, timeout, nil, false, nil)
}

// ExecStream emits guest-attested console output while the command runs.
func (s *Session) ExecStream(ctx context.Context, cmd string, timeout time.Duration, emit func([]byte) error) (*Result, error) {
	return s.exec(ctx, cmd, timeout, emit, false, nil)
}

// ExecArgs streams the output of a program with literal argv and closed stdin.
// The whole script is sent as one console line, so terminal echo precedes BEGIN.
func (s *Session) ExecArgs(ctx context.Context, argv [][]byte, timeout time.Duration, emit func([]byte) error) (*Result, error) {
	return s.ExecArgsWithInputLock(ctx, argv, timeout, emit, nil)
}

// ExecArgsWithInputLock acquires lockInput after both console slots are ready.
// A successful lockInput returns a release function for the guest stdin write.
func (s *Session) ExecArgsWithInputLock(ctx context.Context, argv [][]byte, timeout time.Duration, emit func([]byte) error, lockInput func() (func(), error)) (*Result, error) {
	if len(argv) == 0 || len(argv[0]) == 0 {
		return nil, fmt.Errorf("console: program is required")
	}
	var cmd strings.Builder
	cmd.WriteString("set --")
	for _, arg := range argv {
		if bytes.IndexByte(arg, 0) >= 0 {
			return nil, fmt.Errorf("console: NUL in program argument")
		}
		if bytes.IndexFunc(arg, func(r rune) bool { return r < ' ' || r > '~' }) < 0 {
			fmt.Fprintf(&cmd, " '%s'", strings.ReplaceAll(string(arg), "'", "'\\''"))
			continue
		}
		// Reconstruct control and non-ASCII bytes inside the guest so
		// terminal line processing cannot transform the argument. A suffix
		// keeps command substitution from stripping trailing newlines.
		cmd.WriteString("; pvm_arg=$(printf '%b_' '")
		for _, b := range arg {
			fmt.Fprintf(&cmd, "\\0%03o", b)
		}
		cmd.WriteString("'); set -- \"$@\" \"${pvm_arg%_}\"; set -- \"$@\"")
	}
	cmd.WriteString("; command -- \"$@\" </dev/null")
	return s.exec(ctx, cmd.String(), timeout, emit, true, lockInput)
}

func (s *Session) exec(ctx context.Context, cmd string, timeout time.Duration, emit func([]byte) error, singleLine bool, lockInput func() (func(), error)) (*Result, error) {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	begin := []byte("__PVM_B_" + token + "__")

	// Newlines before/after keep markers on their own lines even when the
	// console echo interleaves with a pending prompt.
	script := fmt.Sprintf("\necho %q\n%s\necho \"__PVM_E_%s__:$?\"\n", begin, cmd, token)
	if singleLine {
		script = fmt.Sprintf("\n(printf '__PVM_B_%%s__\\n' '%s'; if (%s); then pvm_status=0; else pvm_status=$?; fi; printf '__PVM_E_%%s__:%%d\\n' '%s' \"$pvm_status\")\n", token, cmd, token)
		if len(script)-2 > execArgsLineLimit {
			return nil, fmt.Errorf("console: encoded command exceeds the %d-byte console line limit", execArgsLineLimit)
		}
	}
	// One marker protocol at a time per session: concurrent scripts would
	// interleave in the shared stdin/stdout stream and cross-attribute
	// output and exit codes between callers.
	select {
	case s.execSem <- struct{}{}:
		defer func() { <-s.execSem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	w := s.stdinWriter()
	if w == nil {
		return nil, ErrNoStdin
	}
	started := time.Now()
	startOff := s.Total()
	writeCtx, cancel := context.WithTimeout(ctx, timeout)
	deadline, _ := writeCtx.Deadline()
	_, err = w.write(writeCtx, []byte(script), deadline, true, lockInput)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("console: stdin write: %w", err)
	}

	var collected []byte
	begun, emitted := false, false
	gapBeforeBegin := false
	endPrefix := []byte("__PVM_E_" + token + "__:")
	off := startOff
	deadline = time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// No fixed pre-sleep: waitTailSince blocks (bounded, ctx-aware)
		// until new bytes land or the deadline passes. The old shape slept
		// 100ms before the FIRST read, adding a flat 100-150ms to every
		// exec round-trip.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		chunk, next, err := s.waitTailSince(ctx, int(off), time.Until(deadline))
		if err != nil {
			break
		}
		if next-int64(len(chunk)) > off {
			if begun || bytes.Contains(collected, begin) {
				return nil, ErrOutputLost
			}
			collected = nil
			gapBeforeBegin = true
		}
		off = next
		collected = append(collected, chunk...)
		if !begun {
			start := bytes.Index(collected, begin)
			if start < 0 {
				if gapBeforeBegin {
					if end, _, _ := findMarkerEnd(collected, token); end >= 0 {
						return nil, ErrOutputLost
					}
				}
				collected = append([]byte(nil), tailN(collected, len(endPrefix)+4)...)
				continue
			}
			lf := bytes.IndexByte(collected[start:], '\n')
			if lf < 0 {
				collected = collected[start:]
				continue
			}
			begun = true
			collected = collected[start+lf+1:]
		}
		end, _, exit := findMarkerEnd(collected, token)
		if emit != nil {
			n := end
			if n < 0 {
				n = consoleOutputLength(collected, endPrefix)
			}
			part := collected[:n]
			if !emitted && !singleLine {
				part = bytes.TrimLeft(part, "\r\n")
			}
			if len(part) > 0 {
				if err := emit(part); err != nil {
					return nil, err
				}
				emitted = true
			}
			if end >= 0 {
				return &Result{ExitCode: exit, Duration: time.Since(started)}, nil
			}
			collected = append([]byte(nil), collected[n:]...)
			continue
		}
		if end >= 0 {
			out := collected[:end]
			if !singleLine {
				out = bytes.TrimLeft(out, "\r\n")
			}
			return &Result{Stdout: string(out), ExitCode: exit, Duration: time.Since(started)}, nil
		}
	}
	return nil, fmt.Errorf("console: exec timed out after %s (no END marker; guest may not be at a shell prompt); collected tail: %q", timeout, tailN(collected, 300))
}

// consoleOutputLength keeps only a suffix that could still form an end marker.
func consoleOutputLength(data, marker []byte) int {
	if i := bytes.LastIndex(data, marker); i >= 0 {
		tail := data[i+len(marker):]
		digits := bytes.TrimSuffix(tail, []byte{'\r'})
		if len(digits) <= 3 && bytes.IndexFunc(digits, func(r rune) bool { return r < '0' || r > '9' }) < 0 {
			return i
		}
	}
	for length := min(len(data), len(marker)-1); length > 0; length-- {
		if bytes.HasSuffix(data, marker[:length]) {
			return len(data) - length
		}
	}
	return len(data)
}

// tailN returns the last n bytes of buf.
func tailN(buf []byte, n int) []byte {
	if len(buf) <= n {
		return buf
	}
	return buf[len(buf)-n:]
}

func randomToken() (string, error) {
	b := make([]byte, 6)
	if _, err := randRead(b); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", b), nil
}

// PTY adapts a console session to the envd PTY surface: output streaming is
// the session's ring tail; input is stdin writes; resize is a no-op (the
// UML console is a fixed-width stream).
type PTY struct {
	session *Session
	id      string
	mu      sync.Mutex
	closed  bool
}

// OpenPTY registers a PTY handle on the session.
func (s *Session) OpenPTY(id string) *PTY { return &PTY{session: s, id: id} }

// Send writes user input to the guest console.
func (p *PTY) Send(input []byte) error {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return io.ErrClosedPipe
	}
	w := p.session.Stdin()
	if w == nil {
		return ErrNoStdin
	}
	_, err := w.Write(input)
	return err
}

// Resize is a no-op for the fixed console (kept for envd API parity).
func (p *PTY) Resize(rows, cols int) error { return nil }

// Kill closes the PTY handle: subsequent Send/Tail calls fail with
// io.ErrClosedPipe (the console session itself stays attached for other
// handles).
func (p *PTY) Kill() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
}

// Tail streams new console output by polling the ring buffer.
func (p *PTY) Tail(ctx context.Context, since int, maxWait time.Duration) ([]byte, int, error) {
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return nil, since, io.ErrClosedPipe
	}
	chunk, end, err := p.session.waitTailSince(ctx, since, maxWait)
	if err != nil {
		return nil, since, err
	}
	return chunk, int(end), nil
}

// CloseableStdin exposes the raw writer for launcher integration.
func (s *Session) writerForLauncher() io.Writer { return s }

var _ io.Writer = (*Session)(nil)

// randRead is indirected for tests.
var randRead = func(b []byte) (int, error) { return crand.Read(b) }

// TeeFor returns an io.Writer that fans console output into the session
// (used by the launcher via io.MultiWriter).
func (s *Session) TeeFor(logFile *os.File) io.Writer {
	if logFile == nil {
		return s
	}
	return io.MultiWriter(logFile, s)
}
