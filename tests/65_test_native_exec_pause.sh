#!/usr/bin/env bash
# Exercise local exec from both CLIs, including task selection and manual pause/resume.
set -euo pipefail
# shellcheck source=tests/lib/native_guest.sh
source "$(dirname "$0")/lib/native_guest.sh"
e2e_setup

umlctl="${UMLCTL_BIN:-$e2e_tmp/umlctl}"
if [[ -z "${UMLCTL_BIN:-}" ]]; then
    go build -o "$umlctl" ./cmd/umlctl
fi

cat > "$e2e_tmp/rootfs/init.sh" <<'GUEST'
#!/bin/sh
mount -t proc proc /proc
stty -onlcr
echo PVM_EXEC_READY
exec /bin/sh
GUEST
printf 'api-guest\n' > "$e2e_tmp/rootfs/guest-name"
base="$e2e_images/api.img"
e2e_make_image "$base"
printf 'task-guest\n' > "$e2e_tmp/rootfs/guest-name"
task_base="$e2e_images/task.img"
e2e_make_image "$task_base"

e2e_server api 18266
api=http://127.0.0.1:18266
body="$(jq -nc --arg root "$base" '{templateID: $root, timeout: 120, memoryMB: 256, cpuCount: 1}')"
id="$(e2e_request "$api/sandboxes" -d "$body" | jq -er '.sandboxID')"
task_id="exec-task-$$"
cat > "$e2e_tmp/task.toml" <<EOF_SPEC
version = 1
caller = "native-test"
tenant = "native-test"

[runtime]
name = "$task_id"
memory = "256M"

[workspace]
base_image = "$task_base"
init = "/init.sh"

[kernel]
path = "$PVM_KERNEL"
use_vhost_blk = true

[network]
enabled = false
EOF_SPEC
"$e2e_bin" run -config "$e2e_tmp/task.toml" > "$e2e_tmp/task.log" 2>&1 &
e2e_pids+=("$!")
for guest in "$id" "$task_id"; do
    e2e_wait "$guest shell readiness" 45 grep -qs PVM_EXEC_READY "$PVM_STATE_ROOT/$guest/logs/console.log"
    e2e_wait "$guest exec socket" 5 test -S "$PVM_STATE_ROOT/$guest/logs/exec.sock"
    [[ "$(stat -c %a "$PVM_STATE_ROOT/$guest/logs")" == 700 ]]
done

[[ "$("$umlctl" exec "$id" /bin/cat /guest-name)" == api-guest ]]
[[ "$("$e2e_bin" exec "$task_id" /bin/cat /guest-name)" == task-guest ]]
literal="spaces ' and \$HOME ; *"
multiline=$'first\nsecond\n'
printf '<%s>\n' "$literal" '' "$multiline" > "$e2e_tmp/want"
"$umlctl" exec "$id" -- /bin/busybox printf '<%s>\n' "$literal" '' "$multiline" > "$e2e_tmp/got"
cmp "$e2e_tmp/want" "$e2e_tmp/got"

rc=0
output="$("$e2e_bin" exec "$task_id" /bin/sh -c 'printf "\nstdout\n"; printf stderr >&2; exit 23')" || rc=$?
[[ "$rc" == 23 && "$output" == $'\nstdout\nstderr' ]] || e2e_fail "unexpected output or exit code ($rc): $output"
if "$umlctl" exec missing /bin/true; then
    e2e_fail "exec accepted an unknown container"
fi

cg="$PVM_CGROUP_ROOT/$id"
[[ "$(cat "$cg/memory.max")" == 268435456 ]]
[[ "$(cat "$cg/cpu.max")" == '100000 100000' ]]
has_seccomp_filter() {
    local pid
    while read -r pid; do
        if awk '$1 == "Seccomp:" {filter = ($2 == 2)} $1 == "NoNewPrivs:" {nnp = ($2 == 1)} END {exit !(filter && nnp)}' "/proc/$pid/status" 2>/dev/null; then
            return 0
        fi
    done < "$cg/cgroup.procs"
    return 1
}
has_seccomp_filter || e2e_fail "guest has no host process with seccomp filter and no_new_privs"

state_file="$PVM_STATE_ROOT/$id/state.json"
runtime="$(jq -c '[.pid, .metadata.pid_start]' "$state_file")"
e2e_request "$api/api/tasks/$id/pause" -X POST >/dev/null
grep -qx 'frozen 1' "$cg/cgroup.events"
jq -e '.status == "suspended"' "$state_file" >/dev/null
if "$umlctl" exec -timeout 2s "$id" /bin/sh -c 'touch /ran-while-paused'; then
    e2e_fail "exec accepted a paused guest"
fi
e2e_request "$api/api/tasks/$id/resume" -X POST | jq -e '.status == "running"' >/dev/null
e2e_wait "same guest to thaw" 10 grep -qx 'frozen 0' "$cg/cgroup.events"
[[ "$(jq -c '[.pid, .metadata.pid_start]' "$state_file")" == "$runtime" ]]
"$umlctl" exec "$id" /bin/busybox test ! -e /ran-while-paused
[[ "$("$e2e_bin" exec "$id" /bin/cat /guest-name)" == api-guest ]]

e2e_request "$api/sandboxes/$id" -X DELETE >/dev/null
e2e_wait "console socket to go away after shutdown" 10 test ! -S "$PVM_STATE_ROOT/$id/logs/exec.sock"
echo "PASS: native exec, manual pause/resume, host cgroup limits and seccomp"
