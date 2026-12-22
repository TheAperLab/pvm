package image

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"uml-container/internal/state"

	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

func TestPull_AlreadyExistsShortCircuits(t *testing.T) {
	// Point the image store at a tmp dir and pre-create the target .img so
	// Pull's existence fast-path returns nil without touching the network.
	root := t.TempDir()
	origRoot := state.Root()
	state.SetRoot(root)
	defer func() { state.SetRoot(origRoot) }()

	// imgDir is hardcoded inside Pull; mirror it.
	imgDir := "/var/lib/uml-container/images"
	if err := os.MkdirAll(imgDir, 0755); err != nil {
		t.Skipf("cannot create %s without root: %v", imgDir, err)
	}
	defer os.RemoveAll(imgDir)

	const ref = "alpine"
	target := filepath.Join(imgDir, imageName(ref))
	if err := os.WriteFile(target, []byte("dummy"), 0644); err != nil {
		t.Fatalf("seed image: %v", err)
	}

	if err := Pull(ref); err != nil {
		t.Fatalf("Pull on existing image should be nil, got: %v", err)
	}
}

func TestRegistryAllowlist(t *testing.T) {
	tests := []struct {
		env  string
		ref  string
		want bool
	}{
		{"", "alpine:3.19", true},                               // default registry docker.io
		{"", "docker.io/library/alpine:3", true},                //
		{"", "ghcr.io/org/img:v1", true},                        //
		{"", "https://ghcr.io/org/img:v1", true},                // scheme stripped before registry extraction
		{"", "evil.example.com/img:latest", false},              // not on default list
		{"", "127.0.0.1:5000/foo:bar", true},                    // local dev registries allowed by default
		{"", "localhost:9000/foo:bar", true},                    //
		{"*", "anything.example.com/x", true},                   // explicit wildcard
		{"docker.io", "ghcr.io/a/b", false},                     // restrictive override
		{"docker.io,localhost:*", "localhost:5000/a", true},     // wildcard port entry
		{"docker.io,localhost:5000", "localhost:5001/a", false}, // exact port mismatch
		{"docker.io,localhost:*", "localhost/a", true},          // wildcard port matches portless host too
		{"docker.io,[::1]:*", "[::1]:5000/a", true},             // bracketed IPv6, explicit port
		{"docker.io,[::1]:*", "[::1]/a", true},                  // bracketed IPv6, no port
		{"docker.io,127.0.0.1:*", "127.0.0.1/a", true},          // wildcard port, portless ref
	}
	for i, tc := range tests {
		t.Run(fmt.Sprintf("%d: env=%s ref=%s want=%v", i, tc.env, tc.ref, tc.want), func(t *testing.T) {
			if tc.env == "" {
				t.Setenv("PVM_REGISTRY_ALLOWLIST", "")
				os.Unsetenv("PVM_REGISTRY_ALLOWLIST")
			} else {
				t.Setenv("PVM_REGISTRY_ALLOWLIST", tc.env)
			}
			if got := registryAllowed(tc.ref); got != tc.want {
				t.Errorf("registryAllowed(%q) with env %q = %v, want %v", tc.ref, tc.env, got, tc.want)
			}
		})
	}
}

func TestImageName_IsCollisionFreeSha256(t *testing.T) {
	a := imageName("a/b:1")
	b := imageName("a_b_1")
	if a == b {
		t.Fatalf("imageName collision: %q == %q", a, b)
	}
	// Old sanitizer collapsed both refs to the same name; sha256 naming must
	// be stable per ref and hex-only.
	if a != imageName("a/b:1") {
		t.Fatal("imageName must be deterministic")
	}
	if len(a) != 64+4 || !strings.HasSuffix(a, ".img") || strings.ContainsAny(a[:64], "/_:") {
		t.Fatalf("unexpected name format: %q", a)
	}
}

// TestStorePath_NormalizesScheme pins the normalization contract between
// Pull and StorePath: Pull strips an explicit http(s):// scheme before
// deriving its store name, so StorePath must map all three spellings of the
// same reference to the SAME on-disk path (DefaultDir/<imageName(normalized)>).
// Pre-fix, StorePath hashed the raw ref and template builds bound a path
// Pull would never write.
func TestStorePath_NormalizesScheme(t *testing.T) {
	want := filepath.Join(DefaultDir, imageName("reg/img:1"))
	for _, ref := range []string{"reg/img:1", "http://reg/img:1", "https://reg/img:1"} {
		got, err := StorePath(ref)
		if err != nil {
			t.Fatalf("StorePath(%q): %v", ref, err)
		}
		if got != want {
			t.Errorf("StorePath(%q) = %q, want %q", ref, got, want)
		}
	}
}

// TestStorePath_EmptyReferenceStillErrors: the emptiness guard survives the
// scheme normalization — a blank reference, or one that is ONLY a scheme
// (which normalizes to empty), must still be refused instead of hashing the
// empty string into a phantom store path.
func TestStorePath_EmptyReferenceStillErrors(t *testing.T) {
	for _, ref := range []string{"", "   ", "http://", "https://"} {
		if _, err := StorePath(ref); err == nil {
			t.Errorf("StorePath(%q) = nil error, want empty-reference rejection", ref)
		}
	}
}

func TestPull_RejectsNonAllowlistedRegistry(t *testing.T) {
	t.Setenv("PVM_REGISTRY_ALLOWLIST", "docker.io")
	err := Pull("evil.example.com/img:v1")
	if err == nil || !strings.Contains(err.Error(), "allowlist") {
		t.Fatalf("expected allowlist rejection, got: %v", err)
	}
}

// writeTar builds a tarball from the given headers (regular-file members get
// a small payload) and returns its path, for rootfs build tests.
func writeTar(t *testing.T, headers []*tar.Header) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "layer.tar")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create tar: %v", err)
	}
	defer f.Close()
	tw := tar.NewWriter(f)
	for _, hdr := range headers {
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write header %q: %v", hdr.Name, err)
		}
		if hdr.Typeflag == tar.TypeReg {
			if _, err := tw.Write([]byte("payload")); err != nil {
				t.Fatalf("write payload for %q: %v", hdr.Name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	return path
}

func TestBuildRootfsRejectsSpecialEntries(t *testing.T) {
	// The supported member set mirrors what tarutil.Extract handles.
	supported := []*tar.Header{
		{Name: "etc/", Typeflag: tar.TypeDir, Mode: 0755},
		{Name: "etc/file.txt", Typeflag: tar.TypeReg, Mode: 0644, Size: int64(len("payload"))},
		{Name: "etc/link", Typeflag: tar.TypeSymlink, Linkname: "file.txt"},
		{Name: "etc/hard", Typeflag: tar.TypeLink, Linkname: "etc/file.txt"},
		{Name: "pax_global_header", Typeflag: tar.TypeXGlobalHeader},
	}
	tests := []struct {
		name    string
		headers []*tar.Header
		wantErr string // empty means success expected
	}{
		{name: "supported members pass", headers: supported},
		{
			name: "fifo rejected",
			headers: append(append([]*tar.Header{}, supported...), &tar.Header{
				Name: "run/pipe", Typeflag: tar.TypeFifo,
			}),
			wantErr: "run/pipe",
		},
		{
			name: "char device rejected",
			headers: append(append([]*tar.Header{}, supported...), &tar.Header{
				Name: "dev/nullc", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3,
			}),
			wantErr: "dev/nullc",
		},
		{
			name: "block device rejected",
			headers: append(append([]*tar.Header{}, supported...), &tar.Header{
				Name: "dev/sdab", Typeflag: tar.TypeBlock, Devmajor: 8, Devminor: 0,
			}),
			wantErr: "dev/sdab",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := writeTar(t, tc.headers)
			dir := t.TempDir()
			artifact := filepath.Join(dir, "image.ext4")
			err := buildRootfs(context.Background(), dir, artifact, func(w io.Writer) error {
				file, err := os.Open(src)
				if err != nil {
					return err
				}
				defer file.Close()
				_, err = io.Copy(w, file)
				return err
			})
			if tc.wantErr == "" {
				if !ext4TarSupported() && os.Geteuid() != 0 {
					t.Skip("mke2fs lacks tar support")
				}
				if err != nil {
					t.Fatalf("buildRootfs: unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected rejection of special entry, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error should name the offending entry %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

func TestRootfsRetainsOwnershipAndHardLinks(t *testing.T) {
	if _, err := exec.LookPath("debugfs"); err != nil || (!ext4TarSupported() && os.Geteuid() != 0) {
		t.Skip("ext4 build tools unavailable")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "test.ext4")
	err := buildRootfs(context.Background(), dir, path, func(w io.Writer) error {
		tw := tar.NewWriter(w)
		if err := tw.WriteHeader(&tar.Header{Name: "file", Typeflag: tar.TypeReg, Size: 7, Mode: 04700, Uid: 1234, Gid: 2345}); err != nil {
			return err
		}
		if _, err := tw.Write([]byte("payload")); err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{Name: "link", Typeflag: tar.TypeLink, Linkname: "file"}); err != nil {
			return err
		}
		return tw.Close()
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"/file", "/link"} {
		data, err := exec.Command("debugfs", "-R", "cat "+name, path).Output()
		if err != nil || string(data) != "payload" {
			t.Fatalf("cat %s: data=%q err=%v", name, data, err)
		}
		stat, err := exec.Command("debugfs", "-R", "stat "+name, path).Output()
		if err != nil || !strings.Contains(string(stat), "Mode:  0700") ||
			!strings.Contains(string(stat), "1234") || !strings.Contains(string(stat), "2345") ||
			!strings.Contains(string(stat), "Links: 2") {
			t.Fatalf("stat %s: %s (%v)", name, stat, err)
		}
	}
}

func TestMountLayer_ClonesBaseImage(t *testing.T) {
	root := t.TempDir()
	origRoot := state.Root()
	state.SetRoot(root)
	defer func() { state.SetRoot(origRoot) }()

	const id = "c-clone"
	// Create a fake base "image".
	baseDir := filepath.Join(root, id)
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	base := filepath.Join(baseDir, "base.img")
	payload := []byte("BASE-CONTENTS")
	if err := os.WriteFile(base, payload, 0644); err != nil {
		t.Fatalf("seed base: %v", err)
	}

	out, err := MountLayer(id, base)
	if err != nil {
		t.Fatalf("MountLayer: %v", err)
	}
	if out == "" {
		t.Fatal("MountLayer returned empty path")
	}
	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read clone: %v", err)
	}
	if string(got) != string(payload) {
		t.Errorf("clone contents = %q, want %q", got, payload)
	}
	// Must be a separate file (writable copy), not the base itself.
	if out == base {
		t.Errorf("MountLayer returned the base path; must return a copy")
	}
}

func TestMountLayer_MissingBaseImage(t *testing.T) {
	root := t.TempDir()
	origRoot := state.Root()
	state.SetRoot(root)
	defer func() { state.SetRoot(origRoot) }()

	const id = "c-missing"
	if _, err := MountLayer(id, filepath.Join(root, "nope.img")); err == nil {
		t.Fatalf("expected error for missing base image, got nil")
	}
}

func TestOCIDigestCacheReusesArtifactAndPinsOldTag(t *testing.T) {
	if _, err := exec.LookPath("debugfs"); err != nil {
		t.Skip("debugfs unavailable")
	}
	if !ext4TarSupported() && os.Geteuid() != 0 {
		t.Skip("mke2fs lacks tar support")
	}
	server := httptest.NewServer(registry.New())
	defer server.Close()
	dir := t.TempDir()
	host := strings.TrimPrefix(server.URL, "http://")
	push := func(tag, payload string) {
		t.Helper()
		var archive bytes.Buffer
		tw := tar.NewWriter(&archive)
		if err := tw.WriteHeader(&tar.Header{Name: "file", Mode: 0o644, Size: int64(len(payload)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(tw, payload); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		layer, err := tarball.LayerFromReader(&archive)
		if err != nil {
			t.Fatal(err)
		}
		img, err := mutate.AppendLayers(empty.Image, layer)
		if err != nil {
			t.Fatal(err)
		}
		if err := crane.Push(img, host+"/base:"+tag, crane.Insecure); err != nil {
			t.Fatal(err)
		}
	}
	get := func(tag string) string {
		t.Helper()
		path, err := pullImage(context.Background(), server.URL+"/base:"+tag, dir)
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	push("first", "old")
	push("second", "old")
	old := get("first")
	if second := get("second"); second != old {
		t.Fatalf("identical OCI content built two artifacts: %s, %s", old, second)
	}
	push("first", "new")
	newPath := get("first")
	if newPath == old {
		t.Fatalf("changed tag still resolves to %s", old)
	}
	checks := map[string]string{old: "old", newPath: "new"}
	for path, want := range checks {
		out, err := exec.Command("debugfs", "-R", "cat /file", path).Output()
		if err != nil || string(out) != want {
			t.Fatalf("%s: got bytes %q, expected %q, err %v", path, out, want, err)
		}
	}
}

func TestGrowPrivateExt4(t *testing.T) {
	const (
		baseSize  = 16 << 20
		grownSize = 64 << 20
	)
	for _, command := range []string{"mkfs.ext4", "resize2fs", "dumpe2fs"} {
		if _, err := exec.LookPath(command); err != nil {
			t.Skipf("%s unavailable", command)
		}
	}
	t.Setenv("LC_ALL", "C")
	dir := t.TempDir()
	base, private := filepath.Join(dir, "base.img"), filepath.Join(dir, "private.img")
	out, err := exec.Command("mkfs.ext4", "-F", "-q", base, "16M").CombinedOutput()
	if err != nil {
		t.Fatalf("mkfs: %v: %s", err, out)
	}
	if err := CloneRootfs(context.Background(), base, private); err != nil {
		t.Fatal(err)
	}
	if err := GrowExt4(context.Background(), private, grownSize); err != nil {
		t.Fatal(err)
	}
	out, err = exec.Command("dumpe2fs", "-h", private).CombinedOutput()
	if err != nil {
		t.Fatalf("dumpe2fs: %v: %s", err, out)
	}
	var blockCount, blockSize int64
	for _, line := range strings.Split(string(out), "\n") {
		field, value, _ := strings.Cut(line, ":")
		switch field {
		case "Block count":
			_, _ = fmt.Sscan(value, &blockCount)
		case "Block size":
			_, _ = fmt.Sscan(value, &blockSize)
		}
	}
	if got := blockCount * blockSize; got != grownSize {
		t.Fatalf("resized filesystem: got %d bytes, want %d\n%s", got, grownSize, out)
	}
	if st, err := os.Stat(base); err != nil || st.Size() != baseSize {
		t.Fatalf("base changed: %v, %v", st, err)
	}
	if err := GrowExt4(context.Background(), private, baseSize); err == nil {
		t.Fatal("unexpected shrink")
	}
}
