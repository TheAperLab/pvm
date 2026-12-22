# shellcheck shell=bash
# Shared setup for the UML shell suites. Source from a numbered Bash script.
e2e_skip() {
    echo "SKIP: $*"
    exit 0
}

e2e_fail() {
    echo "FAIL: $*" >&2
    exit 1
}

e2e_setup() {
    cd "$(dirname "${BASH_SOURCE[0]}")/../.." || e2e_fail "cannot locate the repository"
    [[ $EUID -eq 0 ]] || e2e_skip "requires root to launch a real jailed UML guest"
    PVM_KERNEL="${PVM_TEST_UML_KERNEL:-$PWD/bin/linux}"
    e2e_alpine="${PVM_TEST_ALPINE_TAR:-$PWD/alpine.tar.gz}"
    [[ -x "$PVM_KERNEL" ]] || e2e_skip "missing UML kernel ($PVM_KERNEL)"
    [[ -r "$e2e_alpine" ]] || e2e_skip "missing native Alpine archive ($e2e_alpine)"
    for tool in curl jq mkfs.ext4 resize2fs debugfs realpath stat timeout; do
        command -v "$tool" >/dev/null || e2e_skip "requires $tool"
    done
    [[ "$(stat -f -c %T /sys/fs/cgroup)" == cgroup2fs && -w /sys/fs/cgroup ]] ||
        e2e_skip "requires a writable cgroup v2 mount"
    PVM_KERNEL="$(realpath "$PVM_KERNEL")"
    export PVM_KERNEL

    e2e_tmp="$(mktemp -d)"
    e2e_images=
    e2e_cgroup=
    e2e_pids=()
    trap e2e_cleanup EXIT

    e2e_cgroup="$(mktemp -d /sys/fs/cgroup/pvm-e2e.XXXXXXXX)" ||
        e2e_skip "cannot create a dedicated test cgroup"
    [[ -w "$e2e_cgroup/cgroup.freeze" && -w "$e2e_cgroup/cgroup.kill" ]] ||
        e2e_skip "requires the cgroup v2 freezer and cgroup.kill"

    # The public template API resolves absolute image paths under this root.
    mkdir -p /var/lib/uml-container/images
    e2e_images="$(mktemp -d /var/lib/uml-container/images/pvm-e2e.XXXXXXXX)"
    export PVM_STATE_ROOT="$e2e_tmp/state"
    export PVM_AUDIT_ROOT="$e2e_tmp/audit"
    export PVM_VOLUME_ROOT="$e2e_tmp/volumes"
    export PVM_TEMPLATE_ROOT="$e2e_tmp/templates"
    export PVM_COW_ROOT="$e2e_tmp/cow"
    export PVM_CGROUP_ROOT="$e2e_cgroup"
    export PVM_IMAGE_ROOT="$e2e_images"
    export API_SECRET="test-native-$$-$RANDOM"
    export PVM_API_ADDR=127.0.0.1 PVM_ENVD_ENABLED=0 PVM_EXEC_SIM=0
    export PVM_CLUSTER_ROOT='' PVM_CLUSTER_WORKER_ID=''
    export PVM_VHOST_BACKEND='' PVM_CRIU_BIN="$e2e_tmp/no-criu"
    mkdir -p "$PVM_STATE_ROOT" "$e2e_tmp/rootfs"
    tar -xzf "$e2e_alpine" -C "$e2e_tmp/rootfs"

    if [[ -n "${AGENTPVM_BIN:-}" ]]; then
        e2e_bin="$(realpath "$AGENTPVM_BIN")"
        [[ -x "$e2e_bin" ]] || e2e_fail "agentpvm binary is not executable"
    else
        e2e_bin="$e2e_tmp/agentpvm"
        go build -o "$e2e_bin" ./cmd/agentpvm
    fi
}

e2e_cleanup() {
    local result=$? pid dir log task deadline populated=0
    local -a jails=()
    # The cgroup is unique to this suite; the kill covers jailed descendants
    # and also guests frozen when an assertion failed.
    if [[ -n "$e2e_cgroup" && -w "$e2e_cgroup/cgroup.kill" ]]; then
        printf 1 > "$e2e_cgroup/cgroup.kill" || true
        deadline=$((SECONDS + 5))
        until grep -qx 'populated 0' "$e2e_cgroup/cgroup.events"; do
            if (( SECONDS >= deadline )); then
                populated=1
                break
            fi
            sleep 0.25
        done
    fi
    for dir in "$e2e_tmp/state/"*/; do
        [[ -d "$dir" ]] || continue
        task="${dir%/}"
        task="${task##*/}"
        [[ "$task" =~ ^[a-zA-Z0-9_-]+$ ]] && jails+=("/tmp/pvm-jails/$task")
    done
    if (( !populated )); then
        deadline=$((SECONDS + 5))
        for dir in "${jails[@]}"; do
            while [[ -d "$dir" ]] && (( SECONDS < deadline )); do
                sleep 0.25
            done
        done
    fi
    for pid in "${e2e_pids[@]}"; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    if (( !populated )); then
        for dir in "${jails[@]}"; do
            [[ ! -d "$dir" ]] || rm -rf --one-file-system -- "$dir"
        done
    fi
    if (( result != 0 )); then
        for log in "$e2e_tmp/"*.log "$e2e_tmp/state/"*/logs/console.log; do
            [[ -f "$log" ]] || continue
            printf '\n--- %s ---\n' "$log"
            tail -60 "$log"
        done
    fi
    if [[ -n "$e2e_cgroup" ]]; then
        for dir in "$e2e_cgroup/"*/; do
            [[ -d "$dir" ]] && rmdir "$dir" 2>/dev/null || true
        done
        rmdir "$e2e_cgroup" 2>/dev/null || true
    fi
    [[ -z "$e2e_images" ]] || rm -rf -- "$e2e_images"
    rm -rf -- "$e2e_tmp"
}

e2e_make_image() {
    chmod 0755 "$e2e_tmp/rootfs/init.sh"
    truncate -s 128M "$1"
    mkfs.ext4 -q -F -d "$e2e_tmp/rootfs" "$1"
}

e2e_wait() {
    local what=$1 deadline=$((SECONDS + $2))
    shift 2
    until "$@"; do
        (( SECONDS < deadline )) || e2e_fail "timed out waiting for $what"
        sleep 0.25
    done
}

e2e_request() {
    local address=$1
    shift
    curl -fsS --connect-timeout 2 --max-time 60 -H "Authorization: Bearer $API_SECRET" \
        -H 'Content-Type: application/json' "$@" "$address"
}

e2e_server_ready() {
    kill -0 "$1" 2>/dev/null && e2e_request "$2/healthz" >/dev/null 2>&1
}

e2e_server() {
    local command=$1 port=$2 pid
    "$e2e_bin" "$command" --port "$port" > "$e2e_tmp/$command.log" 2>&1 &
    pid=$!
    e2e_pids+=("$pid")
    e2e_wait "$command health" 15 e2e_server_ready "$pid" "http://127.0.0.1:$port"
}
