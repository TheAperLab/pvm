package image

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"uml-container/internal/filesystem"
	"uml-container/internal/state"

	"github.com/google/go-containerregistry/pkg/crane"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"golang.org/x/sys/unix"
)

// defaultRegistryAllowlist is used when PVM_REGISTRY_ALLOWLIST is unset.
// localhost/127.0.0.1 (any port) are included so local development registries
// keep working; "*" anywhere in the list allows everything.
const defaultRegistryAllowlist = "docker.io,ghcr.io,gcr.io,quay.io,registry.k8s.io,localhost:*,127.0.0.1:*,[::1]:*"

// registryAllowed reports whether imageRef's registry is on the configured
// allowlist (env PVM_REGISTRY_ALLOWLIST, comma-separated hosts, optionally
// with a ":port" or ":*" suffix; "*" allows all).
func registryAllowed(imageRef string) bool {
	spec := os.Getenv("PVM_REGISTRY_ALLOWLIST")
	if spec == "" {
		spec = defaultRegistryAllowlist
	}
	if spec == "*" {
		return true
	}
	reg := registryHost(imageRef)
	regHost, _ := splitHostPortRight(reg)
	for _, ent := range strings.Split(spec, ",") {
		ent = strings.TrimSpace(ent)
		if ent == "" {
			continue
		}
		if ent == "*" {
			return true
		}
		// Split entry and reference from the RIGHT so a bracketed IPv6 host
		// ("[::1]:*" / "[::1]:5000") keeps its colons intact in the host part.
		entHost, entPort := splitHostPortRight(ent)
		if entPort == "*" {
			// Wildcard-port entry like "localhost:*" or "[::1]:*": match that
			// host with an explicit port OR with no port at all.
			if entHost == regHost {
				return true
			}
		}
		if ent == reg || strings.Trim(ent, "[]") == strings.Trim(reg, "[]") {
			return true
		}
	}
	return false
}

// splitHostPortRight splits "host:port" at the RIGHTMOST valid port suffix.
// A suffix counts as a port only when it is "*" or all digits, so bare IPv6
// hosts and registry names with colons elsewhere are left intact; bracketed
// IPv6 forms ("[::1]:5000") split cleanly regardless.
func splitHostPortRight(s string) (host, port string) {
	i := strings.LastIndex(s, ":")
	if i < 0 {
		return s, ""
	}
	suffix := s[i+1:]
	if suffix == "" || suffix == "*" {
		return s[:i], suffix
	}
	for _, r := range suffix {
		if r < '0' || r > '9' {
			return s, "" // not a port suffix; the whole string is the host
		}
	}
	return s[:i], suffix
}

// normalizeImageRef strips an explicit "http://" or "https://" scheme
// from an image reference. Every derivation from a reference — the store
// name (imageName), the registry host (registryHost) and the actual pull
// (go-containerregistry) — must run on the SAME normalized form: Pull has
// always stripped the scheme before computing its target path (name.
// ParseReference would otherwise treat "http:" as the registry host), so
// StorePath must normalize identically or the same reference would map to
// two different on-disk paths.
func normalizeImageRef(ref string) string {
	return strings.TrimPrefix(strings.TrimPrefix(ref, "http://"), "https://")
}

// registryHost extracts the registry host from an OCI image reference.
// Per the distribution-spec convention, the component before the first "/"
// is a registry only when it contains a "." or ":" or equals "localhost";
// otherwise the reference uses the default registry (docker.io).
func registryHost(imageRef string) string {
	// Strip an explicit scheme first (shared normalization with Pull and
	// StorePath): "http://host/img" must yield "host", not "http:" (the
	// first path segment would otherwise look like a registry with a port).
	imageRef = normalizeImageRef(imageRef)
	i := strings.IndexByte(imageRef, '/')
	if i < 0 {
		// No slash: the whole ref is <repo>[:<tag>] against the default
		// registry ("alpine" -> docker.io/library/alpine). A bare host would
		// name no repository and cannot be pulled.
		return "docker.io"
	}
	first := imageRef[:i]
	if strings.ContainsAny(first, ".:") || first == "localhost" {
		return first
	}
	return "docker.io"
}

// imageName maps an image reference to its on-disk file name. The raw ref
// cannot be used directly (two different refs can sanitize to the same name:
// "a/b:1" and "a_b_1" would both become a_b_1.img), so the store name is the
// SHA-256 of the reference — collision-free by construction. The original
// reference stays visible in logs.
func imageName(imageRef string) string {
	sum := sha256.Sum256([]byte(imageRef))
	return hex.EncodeToString(sum[:]) + ".img"
}

// StorePath returns the on-disk ext4 path a Pull of imageRef produces (or
// would reuse). Template builds bind this path into ImagePath once the
// pull/verify phase completes. The reference is normalized exactly the way
// Pull normalizes it (see normalizeImageRef) so both sides derive the same
// store name for the same reference.
func StorePath(imageRef string) (string, error) {
	imageRef = normalizeImageRef(imageRef)
	if strings.TrimSpace(imageRef) == "" {
		return "", fmt.Errorf("image: empty reference")
	}
	return filepath.Join(DefaultDir, imageName(imageRef)), nil
}

// DefaultDir is the on-disk root under which pulled images live. The API
// layer constrains caller-supplied rootfs paths to this tree.
const DefaultDir = "/var/lib/uml-container/images"

// Pull ensures the reference is available at its stable StorePath.
func Pull(imageRef string) error {
	_, err := PullImage(context.Background(), imageRef)
	return err
}

// PullImage resolves the image once and returns the immutable base path.
// Templates pin this path so a subsequent tag update cannot change their disk.
func PullImage(ctx context.Context, imageRef string) (string, error) {
	return pullImage(ctx, imageRef, DefaultDir)
}

// PullImageWithProgress reports bounded phase names as the build progresses.
func PullImageWithProgress(ctx context.Context, imageRef string, stage func(string)) (string, error) {
	return pullImageProgress(ctx, imageRef, DefaultDir, stage)
}

func pullImage(ctx context.Context, imageRef, storeDir string) (string, error) {
	return pullImageProgress(ctx, imageRef, storeDir, nil)
}

func pullImageProgress(ctx context.Context, imageRef, storeDir string, stage func(string)) (string, error) {
	if stage == nil {
		stage = func(string) {}
	}
	stage("pull")
	if !registryAllowed(imageRef) {
		return "", fmt.Errorf("image %q: registry %q is not on the allowlist (PVM_REGISTRY_ALLOWLIST)", imageRef, registryHost(imageRef))
	}
	ref := normalizeImageRef(imageRef)
	if strings.TrimSpace(ref) == "" {
		return "", fmt.Errorf("image: empty reference")
	}
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		return "", err
	}

	alias := filepath.Join(storeDir, imageName(ref))
	// Older installations published regular files directly at StorePath.
	if info, err := os.Lstat(alias); err == nil && info.Mode().IsRegular() {
		stage("cache")
		return alias, nil
	}
	unlock, err := lockImageBuild(ctx, alias+".lock")
	if err != nil {
		return "", err
	}
	defer unlock()

	opts := append(cranePullOptions(imageRef), crane.WithContext(ctx),
		crane.WithPlatform(&v1.Platform{OS: "linux", Architecture: runtime.GOARCH}))
	img, err := crane.Pull(ref, opts...)
	if err != nil {
		return "", fmt.Errorf("crane pull %q: %w", ref, err)
	}
	digest, err := img.Digest()
	if err != nil {
		return "", fmt.Errorf("image: resolve manifest digest: %w", err)
	}
	if _, err := v1.NewHash(digest.String()); err != nil {
		return "", err
	}
	name := fmt.Sprintf("oci-%s-%s-ext4-v1.img", digest.Algorithm, digest.Hex)
	artifact := filepath.Join(storeDir, name)
	buildUnlock, err := lockImageBuild(ctx, artifact+".lock")
	if err != nil {
		return "", err
	}
	defer buildUnlock()

	if info, err := os.Lstat(artifact); errors.Is(err, os.ErrNotExist) {
		if err := buildRootfsProgress(ctx, storeDir, artifact, stage, func(w io.Writer) error {
			return crane.Export(img, w)
		}); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	} else if !info.Mode().IsRegular() || info.Size() == 0 {
		return "", fmt.Errorf("image: invalid cached artifact %s", artifact)
	} else {
		stage("cache")
	}
	stage("publish")
	if old, err := os.Readlink(alias); err == nil && old == name {
		return artifact, nil
	}
	tmp, err := os.MkdirTemp(storeDir, ".image-ref-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	link := filepath.Join(tmp, "image")
	if err := os.Symlink(name, link); err != nil {
		return "", err
	}
	if err := os.Rename(link, alias); err != nil {
		return "", err
	}
	return artifact, nil
}

func lockImageBuild(ctx context.Context, path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		if err = unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err == nil {
			return func() { _ = f.Close() }, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			_ = f.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = f.Close()
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

func CreateLayer(containerID string) error {
	dir, err := state.ContainerDir(containerID)
	if err != nil {
		return err
	}
	return filesystem.SetupOverlayfs(dir)
}

// MountLayer historically mounted a host overlay at <dir>/merged and returned,
// expecting the caller to pass that directory as the UML rootfs. That contract
// is broken: UML's ubd0= expects a block image file, not a host directory, so
// root=/dev/ubda could never see the overlay contents.
//
// To keep the overlay semantics (writable layer over a read-only base image)
// while giving UML a real block image, we instead synthesize a fresh ext4
// image that contains a copy of the base image's contents, plus an empty
// "upper" area, and return its path. The guest mounts overlay inside itself.
// For simplicity (and because the guest already has overlayfs enabled per
// scripts/build_kernel.sh CONFIG_OVERLAY_FS) we also accept the simpler model
// where the synthesized image is fully writable and the guest uses it directly
// as root=/dev/ubda -- no in-guest overlay mount required.
func MountLayer(containerID, rootfs string) (string, error) {
	dir, err := state.ContainerDir(containerID)
	if err != nil {
		return "", err
	}

	// Resolve base image. If rootfs points at our image store (.img), use it;
	// otherwise treat it as a path the caller already arranged.
	baseImg := rootfs
	if _, err := os.Stat(baseImg); err != nil {
		return "", fmt.Errorf("overlay base image not found: %s", baseImg)
	}

	// Create a writable copy of the base image as the container's root disk.
	mergedImg := filepath.Join(dir, "rootfs.img")
	if err := copyFile(baseImg, mergedImg); err != nil {
		return "", fmt.Errorf("failed to clone base image: %v", err)
	}
	return mergedImg, nil
}

// copyFile copies src to dst byte-for-byte. Used to materialize a writable
// per-container root image from a read-only base image.
func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}
