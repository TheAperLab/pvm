// convert.go exports image-format conversion between raw and qcow2 without a
// qemu-img subprocess — the pure-Go counterpart of:
//
//	qemu-img convert -O raw  <src> <dst>   # ConvertToRaw
//	qemu-img convert -O qcow2 <src> <dst>  # ConvertToQcow2
//
// ConvertToRaw flattens a (possibly layered) source into a standalone raw
// image; ConvertToQcow2 builds a standalone qcow2 (no backing file) from any
// source image, packing only the non-zero clusters. Both preserve the guest
// view byte-for-byte.
package cow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// convertSrcOpenedHook, when non-nil, runs synchronously inside
// ConvertToQcow2 immediately after the source chain is opened and its mode
// captured, before any copying. Test seam only — see the call site.
var convertSrcOpenedHook func()

// ConvertToRaw flattens the image (and its backing chain) at srcPath into a
// standalone raw image at destPath. Sparse in, sparse out: regions that read
// as zero everywhere are skipped with seeks instead of written. It is the
// exported form of convertToRaw (qcow2.go), kept so the cow package has a
// symmetric Convert API alongside ConvertToQcow2; CommitOverlay aliases it
// for the overlay-merge use case.
func ConvertToRaw(ctx context.Context, srcPath, destPath string) error {
	return convertToRaw(ctx, srcPath, destPath)
}

// checkNotInChain rejects destPath when it is the same inode as srcPath or
// any member of img's backing chain. Creating the destination (O_TRUNC or a
// rename over it) would destroy the source's own backing data mid-read or
// leave a live overlay pointing at replaced content, so both convert paths
// must refuse BEFORE touching the filesystem.
func checkNotInChain(img guestImage, srcPath, destPath string) error {
	df, err := os.Stat(destPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil // nothing to clobber
		}
		return fmt.Errorf("cow: convert: stat dest: %w", err)
	}
	if sf, err := os.Stat(srcPath); err == nil && os.SameFile(sf, df) {
		return fmt.Errorf("cow: convert: source and destination are the same file: %s", destPath)
	}
	// Walk the opened chain: every live backing is a file the destination
	// must not replace. Compare inodes (os.SameFile), not strings — the
	// header may store relative or differently-spelled names.
	cur := img
	for cur != nil {
		q, ok := cur.(*qcow2Image)
		if !ok {
			break // raw images never have a backing
		}
		if q.backingAbs == "" {
			break
		}
		bf, err := os.Stat(q.backingAbs)
		if err == nil && os.SameFile(bf, df) {
			return fmt.Errorf("cow: convert: destination %s is a backing file of source %s (replacing it would corrupt the chain)", destPath, srcPath)
		}
		cur = q.backing
	}
	return nil
}

// ConvertToQcow2 builds a STANDALONE qcow2 image at destPath (no backing file)
// from any source image (raw or qcow2, possibly with its own backing chain).
// Only clusters that read as non-zero are written; fully-zero clusters are
// left unallocated (a standalone image reads them as zero anyway), so the
// output is dense and small — the pure-Go equivalent of
// `qemu-img convert -O qcow2`.
//
// opt.ClusterBits controls the dest cluster size (0 = package default 4 KiB);
// opt.PreallocMetadata is honored but defeats the point of conversion (the
// default OverlayOpt{ClusterBits: 4KiB, PreallocMetadata: false} produces the
// smallest image). Pass ConvertDefaultOpt for that default.
var ConvertDefaultOpt = OverlayOpt{ClusterBits: clusterBits, PreallocMetadata: false}

// ConvertToQcow2 converts srcPath into a standalone qcow2 at destPath. opt
// configures the destination cluster size and metadata preallocation; pass
// ConvertDefaultOpt (or OverlayOpt{ClusterBits: <bits>}) for sensible defaults.
func ConvertToQcow2(ctx context.Context, srcPath, destPath string, opt OverlayOpt) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validatePath(srcPath); err != nil {
		return err
	}
	if err := validatePath(destPath); err != nil {
		return err
	}
	absSrc, err := filepath.Abs(srcPath)
	if err != nil {
		return fmt.Errorf("cow: resolve src: %w", err)
	}
	absDst, err := filepath.Abs(destPath)
	if err != nil {
		return fmt.Errorf("cow: resolve dest: %w", err)
	}
	// Same-file guard: creating the dest with O_TRUNC would truncate the
	// source mid-read, destroying data before we ever finish converting. Use
	// os.SameFile (handles symlinks/hardlinks/relative-vs-absolute) and reject
	// without touching either file when src and dest resolve to the same inode.
	if sf, dErr := os.Stat(absSrc); dErr == nil {
		if df, dErr2 := os.Stat(absDst); dErr2 == nil {
			if os.SameFile(sf, df) {
				return fmt.Errorf("cow: convert: source and destination are the same file: %s", absDst)
			}
		}
	}
	if err := os.MkdirAll(filepath.Dir(absDst), 0755); err != nil {
		return fmt.Errorf("cow: create dest dir: %w", err)
	}

	src, err := openGuestImage(absSrc)
	if err != nil {
		return fmt.Errorf("cow: convert: open src: %w", err)
	}
	defer src.Close()
	// Capture the source's permission bits from the ALREADY-OPEN descriptor
	// right here, before any copying: statting the PATH after the copy would
	// silently skip the chmod below whenever the path was replaced or
	// unlinked mid-convert (the open fd keeps the conversion alive), leaking
	// os.CreateTemp's 0600 through the final rename.
	srcMode := src.Mode()

	// Test seam: fires synchronously right after the chain is open and its
	// mode captured — before any copying. Tests use it to mutate the source
	// PATH state at a deterministic point inside the convert window (a
	// goroutine racing a fixed sleep can land before openGuestImage under
	// scheduler contention; see TestConvertDestModeSurvivesSourcePathUnlink,
	// which flaked exactly that way on a loaded CI runner).
	if convertSrcOpenedHook != nil {
		convertSrcOpenedHook()
	}

	// Now that the chain is OPEN (and its backing inodes known), re-check
	// the destination against every member: converting onto the overlay's
	// own backing would let the final rename replace a file a live overlay
	// still references. The direct src/dst SameFile check above stays as a
	// fast path that fires before any directory is created.
	if err := checkNotInChain(src, absSrc, absDst); err != nil {
		return err
	}
	if src.Size() == 0 {
		return fmt.Errorf("cow: convert: source %s has zero size", absSrc)
	}
	size := int64(src.Size())
	return writeQcow2(ctx, io.NewSectionReader(src, 0, size), size, srcMode, absDst, opt)
}

// ConvertStreamToQcow2 materializes exactly size bytes of a stable guest disk
// stream as a standalone qcow2 image. A truncated stream leaves dest untouched.
func ConvertStreamToQcow2(ctx context.Context, src io.Reader, size int64, mode os.FileMode, dest string) error {
	if size <= 0 {
		return fmt.Errorf("cow: convert: invalid stream size %d", size)
	}
	if err := validatePath(dest); err != nil {
		return err
	}
	absDst, err := filepath.Abs(dest)
	if err != nil {
		return fmt.Errorf("cow: resolve dest: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absDst), 0755); err != nil {
		return fmt.Errorf("cow: create dest dir: %w", err)
	}
	return writeQcow2(ctx, src, size, mode, absDst, ConvertDefaultOpt)
}

type capturedTop struct {
	*io.SectionReader
	io.Closer
}

// CaptureDiskTop opens the read-only backing chain and clones the writable
// top layer. The caller excludes writers until the view is returned.
func CaptureDiskTop(ctx context.Context, path, scratchDir string) (io.ReadCloser, int64, error) {
	img, err := openGuestImage(path)
	if err != nil {
		return nil, 0, err
	}
	var top **os.File
	switch image := img.(type) {
	case *qcow2Image:
		top = &image.f
	case *rawImage:
		top = &image.f
	}
	if top == nil || img.Size() == 0 {
		_ = img.Close()
		return nil, 0, fmt.Errorf("cow: unsupported or empty disk view: %s", path)
	}
	clone, err := cloneDiskFile(ctx, *top, filepath.Dir(path), scratchDir)
	if err != nil {
		_ = img.Close()
		return nil, 0, err
	}
	// Keep the backing descriptors open across rename/unlink of their paths.
	_ = (*top).Close()
	*top = clone
	size := int64(img.Size())
	return &capturedTop{SectionReader: io.NewSectionReader(img, 0, size), Closer: img}, size, nil
}

func cloneDiskFile(ctx context.Context, src *os.File, dir, scratchDir string) (_ *os.File, retErr error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := src.Stat()
	if err != nil {
		return nil, err
	}
	dst, err := os.CreateTemp(dir, ".snapshot-top-*")
	if err != nil && dir != scratchDir {
		dst, err = os.CreateTemp(scratchDir, ".snapshot-top-*")
	}
	if err != nil {
		return nil, err
	}
	defer func() {
		if retErr != nil {
			_ = dst.Close()
		}
	}()
	if err := os.Remove(dst.Name()); err != nil {
		return nil, err
	}
	if err := unix.IoctlFileClone(int(dst.Fd()), int(src.Fd())); err != nil {
		if err := copySparseDiskFile(ctx, dst, src, info.Size()); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return dst, nil
}

func copySparseDiskFile(ctx context.Context, dst, src *os.File, size int64) error {
	if err := dst.Truncate(size); err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	for offset := int64(0); offset < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		start, err := unix.Seek(int(src.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(err, unix.ENXIO) {
			return nil // The remainder is a hole.
		}
		if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) {
			return copyDiskExtent(ctx, dst, src, offset, size, buf)
		}
		if err != nil {
			return err
		}
		end, err := unix.Seek(int(src.Fd()), start, unix.SEEK_HOLE)
		if err != nil {
			return err
		}
		offset = min(end, size)
		if err := copyDiskExtent(ctx, dst, src, start, offset, buf); err != nil {
			return err
		}
	}
	return nil
}

func copyDiskExtent(ctx context.Context, dst, src *os.File, start, end int64, buf []byte) error {
	for offset := start; offset < end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		part := buf[:min(end-offset, int64(len(buf)))]
		if _, err := src.ReadAt(part, offset); err != nil {
			return err
		}
		n, err := dst.WriteAt(part, offset)
		if err != nil {
			return err
		}
		offset += int64(n)
	}
	return nil
}

func writeQcow2(ctx context.Context, src io.Reader, size int64, srcMode os.FileMode, absDst string, opt OverlayOpt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	virtualSize := uint64(size)
	if opt.ClusterBits == 0 {
		opt.ClusterBits = clusterBits
	}
	// Build into a sibling temp file in the SAME directory as the dest so
	// the final rename is atomic on the same filesystem; a crash or failure
	// leaves the original dest (if any) untouched. createQcow2 opens with
	// O_TRUNC, so writing absDst directly would clobber it before we know the
	// conversion succeeded. os.CreateTemp gives a unique path per conversion
	// (concurrent converts to the same dest cannot stomp each other's temp)
	// and an exclusive create, so we never delete a pre-existing file that
	// might belong to someone else. We only need the reserved path, so close
	// the fd immediately; cleanup responsibility starts the moment the temp
	// file exists, so even a createQcow2 failure removes the partial file.
	tmpF, err := os.CreateTemp(filepath.Dir(absDst), ".convert-*.tmp")
	if err != nil {
		return fmt.Errorf("cow: convert: create temp in dest dir: %w", err)
	}
	tmp := tmpF.Name()
	if err := tmpF.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("cow: convert: close temp placeholder: %w", err)
	}
	cleanupTmp := func() {
		// Best-effort: after a successful rename tmp no longer exists.
		_ = os.Remove(tmp)
	}
	// Standalone qcow2 (no backing). Preallocated metadata is pointless for a
	// conversion output and would bloat the dest; force it off unless the
	// caller is explicit — opt.PreallocMetadata true keeps what they asked.
	if err := createQcow2(tmp, virtualSize, "", "", opt); err != nil {
		cleanupTmp()
		return fmt.Errorf("cow: convert: create dest qcow2: %w", err)
	}

	w, err := OpenWritable(tmp)
	if err != nil {
		cleanupTmp()
		return fmt.Errorf("cow: convert: open dest: %w", err)
	}
	// closeAndCleanup closes w and removes tmp; called on every error return.
	// Rename happens only after an explicit successful close below, so we do
	// NOT defer w.Close() — that would close twice.
	closeAndCleanup := func() {
		w.Close()
		cleanupTmp()
	}

	// Stream the source through in cluster-sized chunks (aligned to the dest
	// cluster geometry so each write hits WriteAt's full-cluster fast path —
	// no CoW read-back). Whole-cluster zero regions are skipped so they stay
	// unallocated in the dest (reads as zero on a standalone image).
	bits := opt.ClusterBits
	cs := uint64(1) << bits
	// Round the transfer buffer up to a whole number of dest clusters and at
	// least 1 MiB for throughput; never larger than virtualSize.
	bufLen := uint64(1) << 20
	if r := bufLen % cs; r != 0 {
		bufLen += cs - r
	}
	if bufLen > virtualSize {
		bufLen = ((virtualSize + cs - 1) / cs) * cs
		if bufLen == 0 {
			bufLen = cs
		}
	}
	buf := make([]byte, bufLen)
	for off := uint64(0); off < virtualSize; off += bufLen {
		if err := ctx.Err(); err != nil {
			closeAndCleanup()
			return err
		}
		n := bufLen
		if rem := virtualSize - off; rem < n {
			n = rem
		}
		// Only write up to the virtual-size boundary of a partial tail cluster.
		end := off + n
		chunk := buf[:n]
		if _, err := io.ReadFull(src, chunk); err != nil {
			closeAndCleanup()
			return fmt.Errorf("cow: convert: read src at %#x: %w", off, err)
		}
		// Write cluster-by-cluster, skipping all-zero clusters.
		for c := off; c < end; c += cs {
			wlen := cs
			if rem := end - c; rem < wlen {
				wlen = rem
			}
			seg := chunk[c-off : c-off+wlen]
			if !allZero(seg) {
				if _, err := w.WriteAt(seg, int64(c)); err != nil {
					closeAndCleanup()
					return fmt.Errorf("cow: convert: write dest at %#x: %w", c, err)
				}
			}
		}
	}
	// Sync, then close BEFORE renaming: an open writer would race the rename
	// and leave the replaced file with an unflushed buffer. A sync or close
	// failure aborts and cleans up tmp, leaving absDst untouched.
	if err := w.Sync(); err != nil {
		closeAndCleanup()
		return fmt.Errorf("cow: convert: sync dest: %w", err)
	}
	if err := w.Close(); err != nil {
		cleanupTmp()
		return fmt.Errorf("cow: convert: close dest: %w", err)
	}
	// Align the temp file's mode with the source before renaming: os.CreateTemp
	// creates it 0600 (umask cannot widen that), and createQcow2's O_CREATE
	// open of the already-existing temp file does not change the mode, so
	// without an explicit chmod the renamed result would keep 0600 no matter
	// what the source allowed. Mirror the permission bits captured from the
	// source descriptor at open time (srcMode) — a source under a private
	// (0600) task dir must stay 0600 — exactly the policy Compact applies.
	// Unconditional: the mode is known by construction, and a chmod failure is
	// fatal — do NOT rename a file with the wrong mode and pretend success.
	if err := os.Chmod(tmp, srcMode); err != nil {
		cleanupTmp()
		return fmt.Errorf("cow: convert: align dest mode: %w", err)
	}
	if err := os.Rename(tmp, absDst); err != nil {
		cleanupTmp()
		return fmt.Errorf("cow: convert: rename into place: %w", err)
	}
	return nil
}

// SniffFormat reports the on-disk format of path: "qcow2" if it begins with
// the qcow2 magic, "raw" otherwise. It is a convenience for callers that want
// to log/branch on an image's format without the full open path.
func SniffFormat(path string) string {
	if isQcow2(path) {
		return "qcow2"
	}
	return "raw"
}
