package image

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"uml-container/internal/tarutil"
)

// IsCachedRootfs reports whether path names an immutable OCI artifact.
func IsCachedRootfs(path string) bool {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	store, err := filepath.EvalSymlinks(DefaultDir)
	if err != nil || filepath.Dir(resolved) != store {
		return false
	}
	name := filepath.Base(resolved)
	return strings.HasPrefix(name, "oci-") && strings.HasSuffix(name, "-ext4-v1.img")
}

// CloneRootfs makes an independent writable copy of a raw image. Raw bytes
// are copied without opening a guest-controlled disk as a host image format.
func CloneRootfs(ctx context.Context, source, target string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("rootfs must be a regular file")
	}
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if err = unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err != nil {
		_, err = io.Copy(out, &rootfsReader{ctx: ctx, file: in})
	}
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		_ = os.Remove(target)
	}
	return err
}

type rootfsReader struct {
	ctx  context.Context
	file *os.File
}

func (r *rootfsReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.file.Read(p)
}

// buildRootfs streams the flattened OCI archive through the same hardened
// extractor used by snapshot imports, then builds ext4 without a loop device.
func buildRootfs(ctx context.Context, store, artifact string, export func(io.Writer) error) error {
	const minimumSize int64 = 500 << 20
	if err := checkDiskHeadroom(store, minimumSize); err != nil {
		return err
	}
	work, err := os.MkdirTemp(store, ".image-build-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	stage := filepath.Join(work, "root")
	if err := os.Mkdir(stage, 0o755); err != nil {
		return err
	}
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := export(writer)
		_ = writer.CloseWithError(err)
		done <- err
	}()
	entries, stageErr := tarutil.StageRootfs(reader, stage, tarutil.DefaultLimits())
	if stageErr == nil {
		// Drain the archive footer and any late exporter error.
		_, stageErr = io.Copy(io.Discard, reader)
	}
	_ = reader.CloseWithError(stageErr)
	if exportErr := <-done; stageErr != nil || exportErr != nil {
		return fmt.Errorf("image: stage OCI rootfs: %w", errors.Join(stageErr, exportErr))
	}
	var dataBytes, inodes int64
	if err := filepath.WalkDir(stage, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		inodes++
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			dataBytes += info.Size()
		}
		return ctx.Err()
	}); err != nil {
		return err
	}
	// Include per-entry block rounding and inode/extent metadata. Keep the
	// historical 500 MiB minimum so existing templates retain free space.
	size := max(minimumSize, dataBytes+dataBytes/4+inodes*8192+(64<<20))
	if err := checkDiskHeadroom(store, size); err != nil {
		return err
	}
	tmp := filepath.Join(work, "image.ext4")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	err = errors.Join(f.Truncate(size), f.Close())
	if err != nil {
		return err
	}
	if ext4TarSupported() {
		err = mkfsRootfsFromTar(ctx, tmp, stage, entries)
	} else {
		err = mkfsRootfsFromDir(ctx, tmp, stage, entries)
	}
	if err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o444); err != nil {
		return err
	}
	f, err = os.Open(tmp)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, artifact)
}

// Older e2fsprogs or builds without libarchive only accept a directory for -d.
var ext4TarSupported = sync.OnceValue(func() bool {
	dir, err := os.MkdirTemp("", "pvm-ext4-probe-")
	if err != nil {
		return false
	}
	defer os.RemoveAll(dir)
	var data bytes.Buffer
	tw := tar.NewWriter(&data)
	if err := tw.WriteHeader(&tar.Header{Name: "probe", Mode: 0o644, Typeflag: tar.TypeReg}); err != nil {
		return false
	}
	if err := tw.Close(); err != nil {
		return false
	}
	cmd := exec.Command("mke2fs", "-q", "-F", "-t", "ext4", "-d", "-", filepath.Join(dir, "probe.img"), "4096")
	cmd.Stdin = &data
	return cmd.Run() == nil
})

func mkfsRootfsFromTar(ctx context.Context, target, stage string, entries map[string]tarutil.RootfsEntry) error {
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := writeRootfsTar(ctx, writer, stage, entries)
		_ = writer.CloseWithError(err)
		done <- err
	}()
	cmd := exec.CommandContext(ctx, "mke2fs", "-q", "-F", "-t", "ext4", "-E", "root_owner=0:0", "-d", "-", target)
	cmd.Stdin = reader
	output, err := cmd.CombinedOutput()
	_ = reader.Close()
	tarErr := <-done
	if err != nil || tarErr != nil {
		return fmt.Errorf("image: populate ext4 from tar: %w: %s", errors.Join(err, tarErr), output)
	}
	return nil
}

func writeRootfsTar(ctx context.Context, w io.Writer, stage string, entries map[string]tarutil.RootfsEntry) error {
	tw := tar.NewWriter(w)
	links := make(map[uint64]string)
	err := filepath.WalkDir(stage, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		name, err := filepath.Rel(stage, path)
		if err != nil {
			return err
		}
		if name == "." {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		var link string
		if info.Mode()&os.ModeSymlink != 0 {
			link, err = os.Readlink(path)
			if err != nil {
				return err
			}
		}
		header, err := tar.FileInfoHeader(info, link)
		if err != nil {
			return err
		}
		meta, ok := entries[name]
		if !ok {
			meta.Mode = 0o755
		}
		header.Name, header.Mode = filepath.ToSlash(name), int64(meta.Mode)
		header.Uid, header.Gid = meta.UID, meta.GID
		header.Uname, header.Gname, header.PAXRecords = "", "", nil
		if info.Mode().IsRegular() {
			var st unix.Stat_t
			if err := unix.Lstat(path, &st); err != nil {
				return err
			}
			if st.Nlink > 1 {
				if first := links[st.Ino]; first != "" {
					header.Typeflag, header.Linkname, header.Size = tar.TypeLink, first, 0
				} else {
					links[st.Ino] = header.Name
				}
			}
		}
		if err := tw.WriteHeader(header); err != nil {
			return err
		}
		if header.Typeflag != tar.TypeReg {
			return nil
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		_, err = io.Copy(tw, f)
		return errors.Join(err, f.Close())
	})
	if err != nil {
		return err
	}
	return tw.Close()
}

func mkfsRootfsFromDir(ctx context.Context, target, stage string, entries map[string]tarutil.RootfsEntry) error {
	if os.Geteuid() != 0 {
		return errors.New("image: unprivileged ext4 builds require mke2fs with tar input support")
	}
	// Finalize children first so restrictive image directories do not prevent
	// applying metadata to their descendants.
	var paths []string
	if err := filepath.WalkDir(stage, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && path != stage {
			paths = append(paths, path)
		}
		return err
	}); err != nil {
		return err
	}
	sort.Slice(paths, func(i, j int) bool { return len(paths[i]) > len(paths[j]) })
	for _, path := range paths {
		name, err := filepath.Rel(stage, path)
		if err != nil {
			return err
		}
		meta, ok := entries[name]
		if !ok {
			meta.Mode = 0o755
		}
		if err := os.Lchown(path, meta.UID, meta.GID); err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink == 0 {
			if err := os.Chmod(path, meta.Mode); err != nil {
				return err
			}
		}
	}
	cmd := exec.CommandContext(ctx, "mke2fs", "-q", "-F", "-t", "ext4", "-E", "root_owner=0:0", "-d", stage, target)
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("image: populate ext4 from directory: %w: %s", err, output)
	}
	return nil
}
