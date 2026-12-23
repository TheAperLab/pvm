package vhost

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"uml-container/internal/cow"
	"uml-container/internal/state"
)

const (
	snapshotSocket       = "vhost-cap.sock"
	snapshotChunk        = 64 << 10
	snapshotWriteTimeout = 30 * time.Second
)

// DiskSnapshotProtocol is the version of the host-only vhost capture stream.
const DiskSnapshotProtocol = 1

// snapshotBackend saves unread blocks on their first overwrite during capture.
// The scratch file is sparse and the live image and its backing chain stay
// in place. The mutex covers one guest write or one capture read.
type snapshotBackend struct {
	cow.WritableBackend
	mu   sync.Mutex
	view *diskView
}

type diskView struct {
	f     *os.File
	next  int64
	saved map[int64]struct{}
	buf   [snapshotChunk]byte
	err   error
}

func (b *snapshotBackend) WriteAt(p []byte, off int64) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if view := b.view; view != nil && view.err == nil && off >= 0 && len(p) > 0 {
		first := off / snapshotChunk * snapshotChunk
		last := off + min(int64(len(p)), b.Size()-off)
		for start := max(first, view.next); start < last; start += snapshotChunk {
			if _, saved := view.saved[start]; saved {
				continue
			}
			block := view.buf[:min(int64(snapshotChunk), b.Size()-start)]
			if err := readSnapshotBlock(b.WritableBackend, block, start); err != nil {
				view.abort(err)
				break
			}
			if _, err := view.f.WriteAt(block, start); err != nil {
				view.abort(err)
				break
			}
			view.saved[start] = struct{}{}
		}
	}
	n, err := b.WritableBackend.WriteAt(p, off)
	if view := b.view; view != nil && view.err == nil && n < len(p) &&
		(errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT)) {
		// The snapshot's unlinked scratch file may be competing with the
		// guest for blocks. Free it before retrying the unwritten range.
		view.abort(err)
		retry, err := b.WritableBackend.WriteAt(p[n:], off+int64(n))
		return n + retry, err
	}
	return n, err
}

// abort releases temporary disk space while the backend mutex is held.
func (v *diskView) abort(err error) {
	v.err = err
	_ = v.f.Close()
	v.saved = nil
}

func (b *snapshotBackend) readView(view *diskView, block []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if view.err != nil {
		return view.err
	}
	var src io.ReaderAt = b.WritableBackend
	if _, saved := view.saved[view.next]; saved {
		src = view.f
		delete(view.saved, view.next)
	}
	if err := readSnapshotBlock(src, block, view.next); err != nil {
		return err
	}
	view.next += int64(len(block))
	return nil
}

func readSnapshotBlock(src io.ReaderAt, block []byte, off int64) error {
	n, err := src.ReadAt(block, off)
	if n == len(block) && (err == nil || errors.Is(err, io.EOF)) {
		return nil
	}
	if err == nil {
		return io.ErrUnexpectedEOF
	}
	return err
}

// serveDiskSnapshots exposes a stable sequential disk view to another host
// process through the private task directory. Each connection owns one view.
func serveDiskSnapshots(dir string, backend *snapshotBackend) (func(), error) {
	path := filepath.Join(dir, snapshotSocket)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	// The task directory can later become traversable for the jailed monitor.
	// This management socket always belongs exclusively to the host owner.
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	owner := uint32(os.Geteuid())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.AcceptUnix()
			if err != nil {
				return
			}
			if !authorizedSnapshotPeer(conn, owner) {
				_ = conn.Close()
				continue
			}
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			if err := backend.streamView(dir, conn); err != nil && ctx.Err() == nil {
				log.Printf("vhost: stream disk snapshot: %v", err)
			}
			stop()
			_ = conn.Close()
		}
	}()
	return func() {
		cancel()
		_ = ln.Close()
		<-done
	}, nil
}

func authorizedSnapshotPeer(conn *net.UnixConn, owner uint32) bool {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var peer *unix.Ucred
	err = raw.Control(func(fd uintptr) {
		peer, _ = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	})
	return err == nil && peer != nil && (peer.Uid == owner || peer.Uid == 0)
}

func (b *snapshotBackend) streamView(dir string, conn net.Conn) error {
	scratch, err := os.CreateTemp(dir, ".snapshot-blocks-*")
	if err != nil {
		return err
	}
	defer scratch.Close()
	if err := os.Remove(scratch.Name()); err != nil {
		return err
	}
	view := &diskView{f: scratch, saved: make(map[int64]struct{})}
	b.mu.Lock()
	b.view = view
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.view = nil
		b.mu.Unlock()
	}()

	size := b.Size()
	write := func(data []byte) error {
		if err := conn.SetWriteDeadline(time.Now().Add(snapshotWriteTimeout)); err != nil {
			return err
		}
		_, err := conn.Write(data)
		return err
	}
	var header [16]byte
	binary.LittleEndian.PutUint64(header[:8], DiskSnapshotProtocol)
	binary.LittleEndian.PutUint64(header[8:], uint64(size))
	if err := write(header[:]); err != nil {
		return err
	}
	// The header acknowledges that the view is installed. The caller may
	// now release the disk gate even if receiving this stream takes minutes.
	var buf [snapshotChunk]byte
	for off := int64(0); off < size; off += snapshotChunk {
		block := buf[:min(int64(snapshotChunk), size-off)]
		if err := b.readView(view, block); err != nil {
			return err
		}
		if err := write(block); err != nil {
			return err
		}
	}
	return nil
}

type diskSnapshotStream struct {
	net.Conn
	stop func() bool
}

func (s *diskSnapshotStream) Close() error {
	s.stop()
	return s.Conn.Close()
}

// OpenDiskSnapshot registers a copy-on-write view while the caller holds
// QuiesceDisk. Reads continue after the gate is released and stop with ctx.
func OpenDiskSnapshot(ctx context.Context, id string) (io.ReadCloser, int64, error) {
	dir, err := state.ContainerDir(id)
	if err != nil {
		return nil, 0, err
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "unix", filepath.Join(dir, snapshotSocket))
	if err != nil {
		return nil, 0, err
	}
	stream := &diskSnapshotStream{Conn: conn, stop: context.AfterFunc(ctx, func() { _ = conn.Close() })}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var header [16]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		_ = stream.Close()
		return nil, 0, err
	}
	if version := binary.LittleEndian.Uint64(header[:8]); version != DiskSnapshotProtocol {
		_ = stream.Close()
		return nil, 0, fmt.Errorf("vhost: unsupported disk snapshot protocol %d", version)
	}
	size := int64(binary.LittleEndian.Uint64(header[8:]))
	if size <= 0 {
		_ = stream.Close()
		return nil, 0, fmt.Errorf("vhost: invalid snapshot size %d", size)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return stream, size, nil
}
