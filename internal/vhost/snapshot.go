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

	"uml-container/internal/cow"
	"uml-container/internal/state"
)

const (
	snapshotSocket = "vhost-cap.sock"
	snapshotChunk  = 64 << 10
)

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
				view.err = err
				break
			}
			if _, err := view.f.WriteAt(block, start); err != nil {
				view.err = err
				break
			}
			view.saved[start] = struct{}{}
		}
	}
	// A failed capture must never fail an otherwise valid guest write.
	return b.WritableBackend.WriteAt(p, off)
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
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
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
	var header [8]byte
	binary.LittleEndian.PutUint64(header[:], uint64(size))
	if _, err := conn.Write(header[:]); err != nil {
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
		if _, err := conn.Write(block); err != nil {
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
	var header [8]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		_ = stream.Close()
		return nil, 0, err
	}
	size := int64(binary.LittleEndian.Uint64(header[:]))
	if size <= 0 {
		_ = stream.Close()
		return nil, 0, fmt.Errorf("vhost: invalid snapshot size %d", size)
	}
	_ = conn.SetReadDeadline(time.Time{})
	return stream, size, nil
}
