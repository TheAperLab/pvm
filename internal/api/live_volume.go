package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"uml-container/internal/container"
	"uml-container/internal/fsjson"
	"uml-container/internal/state"
	"uml-container/internal/volume"

	"github.com/labstack/echo/v4"
)

func requireMaster(next echo.HandlerFunc) echo.HandlerFunc {
	return func(c echo.Context) error {
		master := os.Getenv("API_SECRET")
		if master == "" || subtle.ConstantTimeCompare([]byte(requestKey(c.Request())), []byte(master)) != 1 {
			return echo.NewHTTPError(http.StatusForbidden, "master API key required")
		}
		return next(c)
	}
}

type liveMount struct {
	ID       string `json:"id"`
	Path     string `json:"path"`
	ReadOnly bool   `json:"read_only"`
	Source   string `json:"source,omitempty"`
	Pending  bool   `json:"pending,omitempty"`
}

var exportPath = regexp.MustCompile(`^/[a-zA-Z0-9._/-]*$`)
var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

func configuredVolume(env, id string) string {
	for _, entry := range strings.Split(os.Getenv(env), ",") {
		name, value, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if ok && name == id {
			return value
		}
	}
	return ""
}

func nfsSource(source string) bool {
	tilde := strings.LastIndex(source, ":/")
	if tilde < 0 {
		return false
	}
	host, dir := source[:tilde], source[tilde+1:]
	if strings.ContainsAny(host, ":[]") {
		bare, ok := strings.CutPrefix(host, "[")
		bare, closed := strings.CutSuffix(bare, "]")
		if !ok || !closed || !strings.Contains(bare, ":") || net.ParseIP(bare) == nil {
			return false
		}
	} else if net.ParseIP(host) == nil {
		return false
	}
	return exportPath.MatchString(dir) && path.Clean(dir) == dir
}

func registerLiveVolumes(api *echo.Group) {
	volumes := api.Group("/tasks/:id/live-volumes", requireMaster)
	volumes.GET("", liveVolumeRequest)
	volumes.PUT("/:volume", liveVolumeRequest)
	volumes.DELETE("/:volume", liveVolumeRequest)
	api.GET("/storage/s3/:volume", presignStorageObject, requireMaster)
}

func readLiveMounts(index string) (map[string]liveMount, error) {
	mounts := map[string]liveMount{}
	raw, err := os.ReadFile(index)
	if errors.Is(err, os.ErrNotExist) {
		return mounts, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &mounts); err != nil || mounts == nil {
		return nil, errors.New("invalid live mount state")
	}
	return mounts, nil
}

func liveVolumeRequest(c echo.Context) error {
	id := c.Param("id")
	if _, err := state.ContainerDir(id); err != nil {
		return echo.ErrNotFound
	}
	unlock := taskLock(id)
	defer unlock()
	st, err := state.LoadState(id)
	if err != nil {
		return echo.ErrNotFound
	}
	dir, _ := state.ContainerDir(id)
	index := filepath.Join(dir, "live-volumes.json")
	mounts, err := readLiveMounts(index)
	if err != nil {
		return echo.NewHTTPError(http.StatusInternalServerError, "invalid mount state")
	}
	if c.Request().Method == http.MethodGet {
		return c.JSON(http.StatusOK, map[string]any{"mounts": mounts, "guest_attested": true})
	}
	if st.Status != state.StatusRunning || !state.PIDIdentityOK(st) {
		return echo.NewHTTPError(http.StatusConflict, "task is not running")
	}
	vol := c.Param("volume")
	if !volume.ValidateID(vol) {
		return echo.NewHTTPError(http.StatusBadRequest, "invalid volume ID")
	}
	target := "/mnt/pvm-volumes/" + vol
	detach := c.Request().Method == http.MethodDelete
	mount, known := mounts[vol]
	var command string
	if detach {
		command = "(if mountpoint -q '" + target + "'; then umount '" + target + "' || exit; fi; " +
			"test -r /proc/self/mountinfo && awk -v target='" + target + "' '$5 == target { found = 1 } END { exit found }' /proc/self/mountinfo)"
	} else {
		source := configuredVolume("PVM_NFS_EXPORTS", vol)
		if !nfsSource(source) {
			return echo.ErrNotFound
		}
		mode := "ro"
		flag := c.QueryParam("readOnly")
		if flag != "" && flag != "true" && flag != "false" {
			return echo.NewHTTPError(http.StatusBadRequest, "readOnly must be a boolean")
		}
		readOnly := flag != "false"
		if !readOnly {
			mode = "rw"
		}
		if known && !mount.Pending && (mount.ReadOnly != readOnly || mount.Source != "" && mount.Source != source) {
			return echo.NewHTTPError(http.StatusConflict, "detach the mount before changing its source or mode")
		}
		mount = liveMount{ID: vol, Path: target, ReadOnly: readOnly, Source: source}
		command = "mkdir -p '" + target + "' && (mountpoint -q '" + target + "' || mount -t nfs -o vers=4," + mode + ",nosuid,nodev,noexec '" + source + "' '" + target + "') && " +
			"awk -v target='" + target + "' -v source='" + source + "' -v mode='" + mode + "' '" +
			`$5 == target {
				count++
				for (i = 7; i <= NF && $i != "-"; i++) {}
				opts = "," $6 ","
				if (($ (i+1) == "nfs" || $ (i+1) == "nfs4") && $ (i+2) == source &&
				    index(opts, "," mode ",") && index(opts, ",nosuid,") &&
				    index(opts, ",nodev,") && index(opts, ",noexec,")) verified++
			}
			END { exit !(count == 1 && verified == 1) }` + "' /proc/self/mountinfo"
	}
	// Persist the intent before touching the guest so a stopped API or a failed
	// final write leaves an explicit record that blocks a checkpoint.
	mount.ID, mount.Path, mount.Pending = vol, target, true
	mounts[vol] = mount
	if err := fsjson.Write(index, mounts); err != nil {
		return echo.NewHTTPError(http.StatusInternalServerError, "failed to record guest mount operation")
	}
	if err := container.RunLifecycleHook(c.Request().Context(), id, command); err != nil {
		return echo.NewHTTPError(http.StatusBadGateway, "guest mount operation could not be verified; detach mismatched mounts before retrying")
	}
	if detach {
		delete(mounts, vol)
	} else {
		mount.Pending = false
		mounts[vol] = mount
	}
	if err := fsjson.Write(index, mounts); err != nil {
		return echo.NewHTTPError(http.StatusInternalServerError, "failed to record guest mount; retry the request")
	}
	return c.JSON(http.StatusOK, map[string]any{"mounts": mounts, "guest_attested": true})
}

func presignStorageObject(c echo.Context) error {
	vol := c.Param("volume")
	if !volume.ValidateID(vol) {
		return echo.ErrNotFound
	}
	source := configuredVolume("PVM_S3_READ_VOLUMES", vol)
	bucket, prefix, _ := strings.Cut(strings.TrimPrefix(source, "s3://"), "/")
	if !strings.HasPrefix(source, "s3://") || !bucketName.MatchString(bucket) {
		return echo.ErrNotFound
	}
	object := c.QueryParam("key")
	if object == "" || len(object) > 1024 || strings.HasPrefix(object, "/") || path.Clean(object) != object || object == "." || object == ".." || strings.HasPrefix(object, "../") || strings.ContainsAny(object, "\x00\n\r\\") {
		return echo.NewHTTPError(http.StatusBadRequest, "invalid object key")
	}
	ctx, cancel := context.WithTimeout(c.Request().Context(), 5*time.Second)
	defer cancel()
	uri := "s3://" + bucket + "/" + path.Join(prefix, object)
	cmd := exec.CommandContext(ctx, "aws", "s3", "presign", uri, "--expires-in", "300")
	cmd.Env = append(os.Environ(), "AWS_PAGER=")
	out, err := cmd.Output()
	if err != nil {
		return echo.NewHTTPError(http.StatusBadGateway, "storage URL could not be issued")
	}
	link := strings.TrimSpace(string(out))
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return echo.NewHTTPError(http.StatusBadGateway, "storage endpoint did not return an HTTPS URL")
	}
	c.Response().Header().Set(echo.HeaderCacheControl, "no-store")
	return c.JSON(http.StatusOK, map[string]any{"url": link, "expiresIn": 300})
}
