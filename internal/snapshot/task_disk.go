package snapshot

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"uml-container/internal/spec"
	"uml-container/internal/state"
)

// taskOverlay resolves the writable vhost top layer. Older TaskSpec launches
// recorded the overlay configuration in spec.json only.
func taskOverlay(dir string, st *state.ContainerState) (path string, activeVhost bool, err error) {
	if st != nil && st.ActiveOverlay != "" {
		return st.ActiveOverlay, true, nil
	}
	raw, err := os.ReadFile(filepath.Join(dir, "spec.json"))
	if errors.Is(err, os.ErrNotExist) {
		return filepath.Join(dir, "overlay.qcow2"), false, nil
	}
	if err != nil {
		return "", false, err
	}
	var s spec.TaskSpec
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false, fmt.Errorf("snapshot: load task disk configuration: %w", err)
	}
	if s.Kernel.UseVhostBlk && !s.Workspace.Ephemeral && s.Workspace.BaseImage != "" {
		path := s.Workspace.Overlay
		switch {
		case path == "":
			path = filepath.Join(dir, "rootfs.qcow2")
		case !filepath.IsAbs(path) && state.PIDIdentityOK(st):
			cwd, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", st.PID))
			if err != nil {
				return "", true, fmt.Errorf("snapshot: resolve running task's relative overlay: %w", err)
			}
			path = filepath.Join(cwd, path)
		}
		abs, err := filepath.Abs(path)
		return abs, true, err
	}
	return filepath.Join(dir, "overlay.qcow2"), false, nil
}
