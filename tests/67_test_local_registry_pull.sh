#!/usr/bin/env bash
# Pull a Docker v2 manifest and layer, then inspect the ext4 image without booting it.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $EUID -eq 0 ]] || { echo "SKIP: requires access to the system image store"; exit 0; }
for tool in python3 curl jq mkfs.ext4 debugfs; do
    command -v "$tool" >/dev/null || { echo "SKIP: requires $tool"; exit 0; }
done

tmp="$(mktemp -d)"
store=/var/lib/uml-container/images
registry_pid=
api_pid=
alias_cli=
alias_api=
artifact=
cleanup() {
    local rc=$? pid path
    for pid in "$api_pid" "$registry_pid"; do
        [[ -n "$pid" ]] || continue
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    for path in "$alias_cli" "$alias_api" "$artifact"; do
        [[ -n "$path" ]] && rm -f -- "$path" "$path.lock"
    done
    if (( rc != 0 )); then
        cat -- "$tmp/"*.log >&2 2>/dev/null || true
    fi
    rm -rf -- "$tmp"
}
trap cleanup EXIT

agentpvm="${AGENTPVM_BIN:-$tmp/agentpvm}"
umlctl="${UMLCTL_BIN:-$tmp/umlctl}"
if [[ -z "${AGENTPVM_BIN:-}" ]]; then
    go build -o "$agentpvm" ./cmd/agentpvm
fi
if [[ -z "${UMLCTL_BIN:-}" ]]; then
    go build -o "$umlctl" ./cmd/umlctl
fi

export PVM_STATE_ROOT="$tmp/state" PVM_AUDIT_ROOT="$tmp/audit"
export PVM_CGROUP_ROOT="$tmp/cg" PVM_TEMPLATE_ROOT="$tmp/templates"
export PVM_VOLUME_ROOT="$tmp/volumes" PVM_API_ADDR=127.0.0.1 PVM_ENVD_ENABLED=0
export API_SECRET="registry-test-$$-$RANDOM"
mkdir -p "$PVM_STATE_ROOT" "$PVM_CGROUP_ROOT"
payload="docker-fixture-$$-$RANDOM"
python3 -u - "$payload" > "$tmp/registry-info" 2> "$tmp/registry.log" <<'PYTHON' &
import gzip
import hashlib
import io
import json
import platform
import sys
import tarfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def document(value):
    return json.dumps(value, separators=(",", ":")).encode()


def descriptor(media_type, data):
    return {"mediaType": media_type, "size": len(data), "digest": digest(data)}


tar = io.BytesIO()
with tarfile.open(fileobj=tar, mode="w") as archive:
    payload = (sys.argv[1] + "\n").encode()
    entry = tarfile.TarInfo("pull-marker")
    entry.size = len(payload)
    archive.addfile(entry, io.BytesIO(payload))
raw = tar.getvalue()
layer = gzip.compress(raw, mtime=0)
architecture = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
config = document({"os": "linux", "architecture": architecture,
                   "rootfs": {"type": "layers", "diff_ids": [digest(raw)]}})
prefix = "application/vnd.docker"
manifest_type = prefix + ".distribution.manifest.v2+json"
config_type = prefix + ".container.image.v1+json"
layer_type = prefix + ".image.rootfs.diff.tar.gzip"
manifest = document({"schemaVersion": 2, "mediaType": manifest_type,
                     "config": descriptor(config_type, config),
                     "layers": [descriptor(layer_type, layer)]})
routes = {
    "/v2/": ("application/json", b"{}"),
    "/v2/fixture/manifests/cli": (manifest_type, manifest),
    "/v2/fixture/manifests/api": (manifest_type, manifest),
    "/v2/fixture/manifests/" + digest(manifest): (manifest_type, manifest),
    "/v2/fixture/blobs/" + digest(config): (config_type, config),
    "/v2/fixture/blobs/" + digest(layer): (layer_type, layer),
}


class Registry(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        if self.path not in routes:
            self.send_error(404)
            return
        content_type, data = routes[self.path]
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Docker-Content-Digest", digest(data))
        self.send_header("Docker-Distribution-API-Version", "registry/2.0")
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(data)


server = ThreadingHTTPServer(("127.0.0.1", 0), Registry)
print(server.server_port, digest(manifest).split(":")[1])
server.serve_forever()
PYTHON
registry_pid=$!
for _ in {1..40}; do
    [[ -s "$tmp/registry-info" ]] && break
    kill -0 "$registry_pid"
    sleep 0.25
done
read -r registry_port digest < "$tmp/registry-info"
registry="127.0.0.1:$registry_port"
export PVM_REGISTRY_ALLOWLIST="$registry"
cli_ref="$registry/fixture:cli"
api_ref="$registry/fixture:api"
alias_cli="$store/$(printf '%s' "$cli_ref" | sha256sum | cut -d' ' -f1).img"
alias_api="$store/$(printf '%s' "$api_ref" | sha256sum | cut -d' ' -f1).img"
artifact="$store/oci-sha256-$digest-ext4-v1.img"

timeout 45 "$umlctl" image pull "$cli_ref"
[[ -L "$alias_cli" && "$alias_cli" -ef "$artifact" ]]
[[ "$(debugfs -R 'cat /pull-marker' "$alias_cli" 2>/dev/null)" == "$payload" ]]
inode="$(stat -c %i "$artifact")"

api=http://127.0.0.1:18267
"$agentpvm" api -port 18267 > "$tmp/api.log" 2>&1 &
api_pid=$!
for _ in {1..40}; do
    curl -fsS --max-time 2 "$api/healthz" >/dev/null 2>&1 && break
    kill -0 "$api_pid"
    sleep 0.25
done
curl -fsS --max-time 45 -H "Authorization: Bearer $API_SECRET" -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg image "$api_ref" '{image: $image}')" "$api/api/images/pull" |
    jq -e --arg ref "$api_ref" '.status == "pulled" and .image == $ref'
[[ -L "$alias_api" && "$alias_api" -ef "$artifact" && "$(stat -c %i "$artifact")" == "$inode" ]]
echo "PASS: local Docker registry pull via CLI and API, ext4 payload and digest cache reuse"
