package image

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/binary"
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
	"syscall"

	"golang.org/x/sys/unix"

	"uml-container/internal/tarutil"
)

// GrowExt4 grows a private raw filesystem image before it is opened by UML.
func GrowExt4(ctx context.Context, path string, size int64) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || size < info.Size() || size%4096 != 0 {
		return fmt.Errorf("rootfs size must be a multiple of 4096 bytes and must not shrink the base")
	}
	if size == info.Size() {
		return nil
	}
	var magic [2]byte
	if _, err := f.ReadAt(magic[:], 1024+56); err != nil || binary.LittleEndian.Uint16(magic[:]) != 0xef53 {
		return fmt.Errorf("rootfs expansion requires an ext4 image")
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	if output, err := exec.CommandContext(ctx, "resize2fs", path).CombinedOutput(); err != nil {
		return fmt.Errorf("resize private ext4 rootfs: %w: %s", err, output)
	}
	return f.Sync()
}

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

// ResolveRootfsUnder validates a kernel-safe rootfs path under a trusted image root.
func ResolveRootfsUnder(rootfs, root string) (string, error) {
	if rootfs == "" {
		return "", errors.New("rootfs is required")
	}
	if strings.ContainsAny(rootfs, " \t\n\r,") || strings.Contains(rootfs, ":") {
		return "", errors.New("rootfs must not contain whitespace, comma, or colon")
	}
	if !filepath.IsAbs(rootfs) {
		return "", errors.New("rootfs must be an absolute path")
	}
	clean := filepath.Clean(rootfs)
	for _, part := range strings.Split(clean, string(filepath.Separator)) {
		if part == ".." {
			return "", errors.New("rootfs must not contain '..'")
		}
	}
	// Resolve symlinks on BOTH sides BEFORE the containment check and return
	// the resolved path. A raw-string prefix check would accept a symlinked
	// rootfs name that later re-resolves elsewhere (symlink-swap window
	// between validation and use); handing the caller the resolved trusted
	// path closes that window — buildLegacyArgs/validateRootfs operate on
	// exactly what was checked.
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", fmt.Errorf("rootfs %s does not resolve: %w", clean, err)
	}
	resolvedRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", fmt.Errorf("image dir %s does not resolve: %w", root, err)
	}
	if resolved != resolvedRoot && !strings.HasPrefix(resolved, resolvedRoot+string(filepath.Separator)) {
		return "", fmt.Errorf("rootfs must live under %s", root)
	}
	return resolved, nil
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
	return buildRootfsProgress(ctx, store, artifact, func(string) {}, export)
}

func buildRootfsProgress(ctx context.Context, store, artifact string, stageProgress func(string), export func(io.Writer) error) error {
	stageProgress("extract")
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
	linkedFiles := make(map[[2]uint64]struct{})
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
			if st, ok := info.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
				key := [2]uint64{uint64(st.Dev), st.Ino}
				if _, seen := linkedFiles[key]; seen {
					return ctx.Err()
				}
				linkedFiles[key] = struct{}{}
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
	stageProgress("format")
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
