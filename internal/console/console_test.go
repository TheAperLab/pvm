package console

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWriteStdinCancellationReleasesBlockedPipe(t *testing.T) {
	sess := newSession("blocked-input", defaultRingSize)
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	sess.SetStdin(w)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- sess.WriteStdin(ctx, make([]byte, 1<<20), 10*time.Second) }()
	// Seeing the first byte proves the write is in progress. Leave the rest
	// unread so cancellation must interrupt the blocked write itself.
	if err := r.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(r, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked write returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release the blocked write")
	}
	if len(sess.stdinSem) != 0 {
		t.Fatal("canceled request still owns stdin")
	}
}

func TestExecMarkerProtocol(t *testing.T) {
	m := &Manager{sessions: map[string]*Session{}}
	sess := m.Attach("t-1")

	// Fake guest with a pty-like behavior: echo stdin lines to output and
	// respond to marker echoes.
	inR, inW, _ := os.Pipe()
	sess.SetStdin(inW)
	go func() {
		sc := bufio.NewScanner(inR)
		for sc.Scan() {
			line := sc.Text()
			// echo the typed line (interactive tty behavior)
			sess.Write([]byte(line + "\r\n"))
			if cmd, ok := strings.CutPrefix(line, "echo "); ok {
				cmd = strings.Trim(cmd, `"`)
				if strings.HasPrefix(cmd, "__PVM_B_") {
					sess.Write([]byte(cmd + "\n"))
				} else if strings.HasPrefix(cmd, "__PVM_E_") {
					sess.Write([]byte(strings.Replace(cmd, "$?", "7", 1) + "\n"))
				}
			}
		}
	}()

	res, err := sess.Exec(context.Background(), "true", 5*time.Second)
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	if res.ExitCode != 7 {
		t.Fatalf("expected exit 7 from fake guest, got %d", res.ExitCode)
	}
}

func TestExecNoStdin(t *testing.T) {
	m := &Manager{sessions: map[string]*Session{}}
	sess := m.Attach("t-2")
	if _, err := sess.Exec(context.Background(), "ls", time.Second); err != ErrNoStdin {
		t.Fatalf("expected ErrNoStdin, got %v", err)
	}
}

type execTestStdin func([]byte) (int, error)

func (w execTestStdin) Write(p []byte) (int, error) { return w(p) }
func (w execTestStdin) Close() error                { return nil }

func TestExecArgsPreservesOutputAndArguments(t *testing.T) {
	tests := []struct {
		name     string
		args     [][]byte
		want     string
		wantExit int
		wantErr  string
	}{
		{
			name: "mixed arguments and closed stdin",
			args: [][]byte{
				[]byte("/bin/sh"), []byte("-c"),
				[]byte("read line && exit 99; printf '\\n'; printf '<%s>' \"$@\"; exit 23"),
				[]byte("pvm-test"), []byte("literal ' $HOME * ;"), []byte(""), []byte("line\n"),
				{0xff, '\r'},
			},
			want:     "\n<literal ' $HOME * ;><><line\n><\xff\r>",
			wantExit: 23,
		},
		{
			name: "literal arguments",
			args: [][]byte{[]byte("printf"), []byte("%s"), []byte("two words")},
			want: "two words",
		},
		{
			name:    "line limit includes markers",
			args:    [][]byte{[]byte("printf"), []byte("%s"), []byte(strings.Repeat("x", execArgsLineLimit-100))},
			wantErr: "console line limit",
		},
		{
			name:    "embedded NUL",
			args:    [][]byte{[]byte("printf"), {'x', 0}},
			wantErr: "NUL in program argument",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			sess := newSession("argv", defaultRingSize)
			sess.SetStdin(execTestStdin(func(script []byte) (int, error) {
				if tc.wantErr != "" {
					t.Fatal("invalid command reached stdin")
				}
				_, _ = sess.Write(script) // The console echoes the command before executing it.
				output, err := exec.CommandContext(ctx, "/bin/sh", "-c", string(script)).CombinedOutput()
				if err != nil {
					return 0, err
				}
				_, _ = sess.Write(output)
				return len(script), nil
			}))
			var output strings.Builder
			result, err := sess.ExecArgs(ctx, tc.args, time.Second, func(p []byte) error {
				_, err := output.Write(p)
				return err
			})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("exec error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if output.String() != tc.want || result.ExitCode != tc.wantExit {
				t.Fatalf("output = %q, exit = %d, want %q and exit %d", output.String(), result.ExitCode, tc.want, tc.wantExit)
			}
		})
	}
}

func TestExecArgsChecksAdmissionWithBothConsoleSlots(t *testing.T) {
	sess := newSession("guarded", defaultRingSize)
	sess.SetStdin(execTestStdin(func([]byte) (int, error) {
		t.Fatal("rejected command reached stdin")
		return 0, nil
	}))
	paused := errors.New("paused before submission")
	_, err := sess.ExecArgsWithInputLock(context.Background(), [][]byte{[]byte("true")}, time.Second, nil, func() (func(), error) {
		if len(sess.execSem) != 1 || len(sess.stdinSem) != 1 {
			t.Fatal("admission must run after both console slots are acquired")
		}
		return nil, paused
	})
	if !errors.Is(err, paused) {
		t.Fatalf("exec error = %v, want %v", err, paused)
	}
	if len(sess.execSem) != 0 || len(sess.stdinSem) != 0 {
		t.Fatal("rejected request retained a console slot")
	}
}

func TestExecQueuedContextCancellation(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		name := "cancel"
		if deadline {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			sess := newSession("queued-"+name, defaultRingSize)
			writes := make(chan struct{}, 2)
			release := make(chan struct{})
			sess.SetStdin(execTestStdin(func(p []byte) (int, error) {
				writes <- struct{}{}
				<-release
				return 0, io.ErrClosedPipe
			}))
			activeDone := make(chan error, 1)
			go func() {
				_, err := sess.Exec(context.Background(), "active", time.Second)
				activeDone <- err
			}()
			t.Cleanup(func() {
				close(release)
				select {
				case err := <-activeDone:
					if !errors.Is(err, io.ErrClosedPipe) {
						t.Errorf("active exec: %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Error("active exec did not finish after stdin was released")
				}
				// The stdin error must also release the execution slot.
				sess.SetStdin(nil)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				if _, err := sess.Exec(ctx, "next", time.Second); err != ErrNoStdin {
					t.Errorf("exec after stdin error: %v", err)
				}
			})
			select {
			case <-writes:
			case <-time.After(2 * time.Second):
				t.Fatal("active exec did not reach stdin")
			}

			ctx, cancel := context.WithCancel(context.Background())
			wantErr := context.Canceled
			if deadline {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
				wantErr = context.DeadlineExceeded
			}
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := sess.Exec(ctx, "queued", time.Second)
				done <- err
			}()
			if !deadline {
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, wantErr) {
					t.Fatalf("queued exec: got %v, want %v", err, wantErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("queued exec did not return while active stdin was blocked")
			}
			select {
			case <-writes:
				t.Fatal("canceled queued exec wrote to stdin")
			default:
			}
		})
	}
}

func TestExecSerializesWithoutChargingQueueTime(t *testing.T) {
	sess := newSession("serialized", defaultRingSize)
	writes := make(chan string, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	sess.SetStdin(execTestStdin(func(p []byte) (int, error) {
		lines := strings.Split(string(p), "\n")
		cmd := lines[2]
		writes <- cmd
		if cmd == "first" {
			<-release
		}
		begin := strings.Trim(strings.TrimPrefix(lines[1], "echo "), `"`)
		end := strings.Trim(strings.TrimPrefix(lines[3], "echo "), `"`)
		_, err := sess.Write([]byte(begin + "\n" + cmd + "\n" + strings.Replace(end, "$?", "0", 1) + "\n"))
		return len(p), err
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	run := func(cmd string, done chan<- error) {
		res, err := sess.Exec(ctx, cmd, 100*time.Millisecond)
		if err == nil && (res.Stdout != cmd+"\n" || res.ExitCode != 0) {
			err = errors.New("exec returned incorrect output or exit code")
		}
		done <- err
	}
	go run("first", firstDone)
	select {
	case <-writes:
	case <-ctx.Done():
		t.Fatal("first exec did not reach stdin")
	}
	go run("second", secondDone)
	// Keep the first exec blocked longer than the second exec's timeout.
	select {
	case cmd := <-writes:
		t.Fatalf("exec %q wrote before the first exec completed", cmd)
	case err := <-secondDone:
		t.Fatalf("queued exec returned before acquiring its slot: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	for _, done := range []<-chan error{firstDone, secondDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("exec: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("exec did not finish after the first stdin write was released")
		}
	}
}

func TestRingWrapAndTail(t *testing.T) {
	s := newSession("t-3", 64)
	// Write 200 bytes; ring keeps last 64.
	chunk := strings.Repeat("x", 100)
	s.Write([]byte(chunk))
	s.Write([]byte(chunk))
	tail := s.Tail(16)
	if len(tail) != 16 {
		t.Fatalf("tail len = %d", len(tail))
	}
	// Since-offsets stay monotonic across wraps.
	off0 := int(s.total)
	s.Write([]byte("hello-after-wrap"))
	got, end, err := s.waitTailSince(context.Background(), off0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello-after-wrap" {
		t.Fatalf("since-offset broken after wrap: %q", got)
	}
	if end != s.total {
		t.Fatalf("end offset = %d, want the true total %d", end, s.total)
	}
}

func TestManagerGetDetach(t *testing.T) {
	m := &Manager{sessions: map[string]*Session{}}
	_ = m.Attach("a")
	if _, err := m.Get("a"); err != nil {
		t.Fatalf("get: %v", err)
	}
	m.Detach("a")
	if _, err := m.Get("a"); err != ErrNoSession {
		t.Fatalf("expected ErrNoSession after detach, got %v", err)
	}
	m.Detach("a") // idempotent
}

func TestSessionSinceStreaming(t *testing.T) {
	m := defaultManager
	sess := m.Attach("sse-test")
	defer m.Detach("sse-test")

	if _, err := sess.Write([]byte("hello ")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	t.Run("initial data", func(t *testing.T) {
		chunk, off, err := sess.Since(ctx, 0, 500*time.Millisecond)
		if err != nil || string(chunk) != "hello " || off != 6 {
			t.Fatalf("Since = %q %d %v", chunk, off, err)
		}
	})

	var off int64
	t.Run("idle timeout keeps offset", func(t *testing.T) {
		_, o, err := sess.Since(ctx, 6, 50*time.Millisecond)
		if err == nil || o != 6 {
			t.Fatalf("idle Since must time out in place: %d %v", o, err)
		}
		off = o
	})

	t.Run("subsequent data", func(t *testing.T) {
		if _, err := sess.Write([]byte("world")); err != nil {
			t.Fatal(err)
		}
		chunk, o, err := sess.Since(ctx, off, 500*time.Millisecond)
		if err != nil || string(chunk) != "world" || o != 11 {
			t.Fatalf("Since#2 = %q %d %v", chunk, o, err)
		}
	})
}

// Regression: after the ring wraps, a stale (too-old) offset must clamp
// FORWARD, the returned end offset must be the true ring end, and the next
// Since must not resend bytes the caller already saw.
func TestSessionSinceRingWrapNoResend(t *testing.T) {
	s := newSession("wrap-test", 8)
	if _, err := s.Write([]byte("01234567890123456789")); err != nil { // total=20, ring holds last 8
		t.Fatal(err)
	}
	chunk, next, err := s.Since(context.Background(), 0, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if string(chunk) != "23456789" {
		t.Fatalf("clamped chunk = %q, want the held window %q", chunk, "23456789")
	}
	if next != 20 {
		t.Fatalf("next = %d, want the true end 20 (not off+len(chunk))", next)
	}
	if _, err := s.Write([]byte("xyz")); err != nil {
		t.Fatal(err)
	}
	chunk2, _, err := s.Since(context.Background(), next, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if string(chunk2) != "xyz" {
		t.Fatalf("after wrap, Since resent old data: %q", chunk2)
	}
}

// TestRingTwoSegmentReadCrossesWrap drives many small writes across the
// wrap point and verifies every absolute window reads back byte-exact —
// the two-segment copy path (tail segment + rewound head segment) is where
// a true ring implementation most easily corrupts data.
func TestRingTwoSegmentReadCrossesWrap(t *testing.T) {
	s := newSession("seg-test", 16)
	// Fill exactly to capacity so the NEXT write starts evicting.
	s.Write([]byte("ABCDEFGHIJKLMNOP"))
	for i := 0; i < 40; i++ {
		b := byte('a' + i%26)
		if _, err := s.Write([]byte{b}); err != nil {
			t.Fatal(err)
		}
		// Read the full held window and verify it is exactly the last 16
		// bytes of the stream so far.
		out, _, err := s.Since(context.Background(), 0, 200*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		total := int(s.Total())
		want := make([]byte, 0, 16)
		for j := total - len(out); j < total; j++ {
			if j < 16 {
				want = append(want, byte('A'+j))
			} else {
				want = append(want, byte('a'+(j-16)%26))
			}
		}
		if string(out) != string(want) {
			t.Fatalf("iter %d: window corrupted:\n got %q\nwant %q", i, out, want)
		}
	}
}

func TestFindMarkerEnd(t *testing.T) {
	const token = "abc123"
	prefix := "__PVM_E_" + token + "__:"
	tests := []struct {
		name     string
		input    string
		wantExit int // negative means "no complete marker yet"
	}{
		{"LF terminated", "out\n" + prefix + "0\n", 0},
		{"multi-digit LF", prefix + "127\n", 127},
		{"CRLF terminated", prefix + "42\r\n", 42},
		{"multi-digit CRLF", prefix + "255\r\n", 255},
		{"first digit only keeps waiting", prefix + "1", -1},
		{"digits at buffer end keep waiting", prefix + "127", -1},
		{"lone CR at buffer end keeps waiting", prefix + "127\r", -1},
		{"echoed literal $? does not match", prefix + "$?\n", -1},
		{"no digits before LF", prefix + "\n", -1},
		{"digits glued to junk rejected", prefix + "12x\n", -1},
		{"CR without LF rejected", prefix + "12\rx\n", -1},
		{"junk candidate skipped for later valid marker",
			prefix + "12x\n" + prefix + "34\n", 34},
		{"no marker at all", "hello\n", -1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start, end, exit := findMarkerEnd([]byte(tc.input), token)
			if tc.wantExit < 0 {
				if start != -1 || end != -1 || exit != -1 {
					t.Fatalf("findMarkerEnd(%q) = (%d, %d, %d), want (-1, -1, -1)",
						tc.input, start, end, exit)
				}
				return
			}
			if start < 0 {
				t.Fatalf("findMarkerEnd(%q) did not find the marker", tc.input)
			}
			if got, want := tc.input[start:end], prefix+strconv.Itoa(tc.wantExit); got != want {
				t.Fatalf("marker slice = %q, want %q", got, want)
			}
			if exit != tc.wantExit {
				t.Fatalf("exit = %d, want %d", exit, tc.wantExit)
			}
		})
	}
}

// Regression: the END marker arrives in chunks, so Exec must not parse the
// exit code until the digits are followed by a complete line terminator.
// Otherwise a split "127" is misreported as exit 1.
func TestExecSplitMarkerWaitsForLineEnd(t *testing.T) {
	tests := []struct {
		name     string
		first    string // replaces $? in the first chunk
		second   string // completes the marker line
		wantExit int
	}{
		{"LF split multi-digit exit", "1", "27\n", 127},
		{"CRLF split before LF", "42\r", "\n", 42},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sess := newSession("split-marker", defaultRingSize)
			sess.SetStdin(execTestStdin(func(p []byte) (int, error) {
				lines := strings.Split(string(p), "\n")
				begin := strings.Trim(strings.TrimPrefix(lines[1], "echo "), `"`)
				end := strings.Trim(strings.TrimPrefix(lines[3], "echo "), `"`)
				marker := strings.Replace(end, "$?", tc.first, 1)
				if _, err := sess.Write([]byte(begin + "\n" + marker)); err != nil {
					return 0, err
				}
				// Complete the marker only after Exec has observed the
				// partial chunk on its own.
				go func() {
					time.Sleep(150 * time.Millisecond)
					sess.Write([]byte(tc.second))
				}()
				return len(p), nil
			}))
			res, err := sess.Exec(context.Background(), "cmd", 5*time.Second)
			if err != nil {
				t.Fatalf("exec: %v", err)
			}
			if res.ExitCode != tc.wantExit {
				t.Fatalf("exit = %d, want %d", res.ExitCode, tc.wantExit)
			}
		})
	}
}

func TestExecRingOverrun(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		stream, losesOutput, splitLogs bool
	}{
		{name: "batch recovers after boot logs"},
		{name: "stream recovers after boot logs", stream: true},
		{name: "batch waits for BEGIN after separate boot logs", splitLogs: true},
		{name: "stream waits for BEGIN after separate boot logs", stream: true, splitLogs: true},
		{name: "stream reports loss after BEGIN", stream: true, losesOutput: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := newSession("overrun", 128)
			bootLogs := strings.Repeat("x", 256) + "\n"
			var end string
			sess.SetStdin(execTestStdin(func(p []byte) (int, error) {
				lines := strings.Split(string(p), "\n")
				begin := strings.Trim(strings.TrimPrefix(lines[1], "echo "), `"`)
				end = strings.Replace(strings.Trim(strings.TrimPrefix(lines[3], "echo "), `"`), "$?", "0", 1) + "\n"
				if tc.losesOutput {
					_, err := sess.Write([]byte(begin + "\nfirst chunk\n"))
					return len(p), err
				}
				if tc.splitLogs {
					_, err := sess.Write([]byte(bootLogs))
					go func() {
						time.Sleep(100 * time.Millisecond)
						sess.Write([]byte(begin + "\nfirst chunk\n" + end))
					}()
					return len(p), err
				}
				_, err := sess.Write([]byte(bootLogs + begin + "\nfirst chunk\n" + end))
				return len(p), err
			}))
			var streamed strings.Builder
			var result *Result
			var err error
			if tc.stream {
				result, err = sess.ExecStream(context.Background(), "test", time.Second, func(p []byte) error {
					streamed.Write(p)
					if tc.losesOutput {
						sess.Write([]byte(bootLogs + end))
					}
					return nil
				})
			} else {
				result, err = sess.Exec(context.Background(), "test", time.Second)
			}
			if tc.losesOutput {
				if !errors.Is(err, ErrOutputLost) || streamed.String() != "first chunk\n" {
					t.Fatalf("output = %q, error = %v, want partial output and output loss", streamed.String(), err)
				}
				return
			}
			if err != nil || result.ExitCode != 0 {
				t.Fatalf("result = %+v, error = %v", result, err)
			}
			output := result.Stdout
			if tc.stream {
				output = streamed.String()
			}
			if output != "first chunk\n" {
				t.Fatalf("output = %q", output)
			}
		})
	}
}

func TestExecBoundsBlockedGuestStdin(t *testing.T) {
	for _, tc := range []struct {
		name       string
		otherInput bool
		want       error
	}{
		{"blocked command write", false, os.ErrDeadlineExceeded},
		{"blocked PTY input", true, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := newSession("blocked-stdin", 128)
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			defer w.Close()
			sess.SetStdin(w)
			inputDone := make(chan error, 1)
			if tc.otherInput {
				go func() { inputDone <- sess.OpenPTY("test").Send(make([]byte, 1<<20)) }()
				synced := make(chan error, 1)
				go func() {
					_, err := io.ReadFull(r, make([]byte, 1))
					synced <- err
				}()
				select {
				case err := <-synced:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("PTY writer did not start")
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := sess.Exec(ctx, strings.Repeat("x", 1<<20), time.Second)
				done <- err
			}()
			select {
			case err := <-done:
				if !errors.Is(err, tc.want) {
					t.Fatalf("blocked exec returned %v, want %v", err, tc.want)
				}
				if !tc.otherInput && !errors.Is(err, ErrStdinDesynchronized) {
					t.Fatalf("partial exec did not invalidate input: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("console stdin ignored the deadline")
			}
			if tc.otherInput {
				select {
				case err := <-inputDone:
					t.Fatalf("exec deadline interrupted PTY input: %v", err)
				default:
				}
				if err := r.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if _, err := io.CopyN(io.Discard, r, (1<<20)-1); err != nil {
					t.Fatal(err)
				}
				if err := <-inputDone; err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := sess.Exec(context.Background(), "true", time.Second); !errors.Is(err, ErrStdinDesynchronized) {
					t.Fatalf("second exec did not reject the old attachment: %v", err)
				}
				if err := sess.OpenPTY("test").Send([]byte("true\n")); !errors.Is(err, ErrStdinDesynchronized) {
					t.Fatalf("PTY did not reject the old attachment: %v", err)
				}
				sess.SetStdin(execTestStdin(func(p []byte) (int, error) { return len(p), nil }))
				if err := sess.OpenPTY("fresh").Send([]byte("true\n")); err != nil {
					t.Fatalf("fresh input failed: %v", err)
				}
			}
		})
	}
}
