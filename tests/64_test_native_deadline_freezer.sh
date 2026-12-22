#!/usr/bin/env bash
# Expire a real sandbox into the host's cgroup v2 freezer, then resume the same guest.
set -euo pipefail
# shellcheck source=tests/lib/native_guest.sh
source "$(dirname "$0")/lib/native_guest.sh"
e2e_setup

base="$e2e_images/freezer.img"
cat > "$e2e_tmp/rootfs/init.sh" <<'GUEST'
#!/bin/sh
set -eu
while :; do
    echo PVM_E2E_TICK
    sleep 1
done
GUEST
e2e_make_image "$base"
e2e_server api 18265
api=http://127.0.0.1:18265
body="$(jq -nc --arg root "$base" '{templateID: $root, autoPause: true, timeout: 90, memoryMB: 256}')"
id="$(e2e_request "$api/sandboxes" -d "$body" | jq -er '.sandboxID')"
status_path="$api/sandboxes/$id"
sandbox_state() { e2e_request "$status_path" | jq -e --arg state "$1" '.state == $state' >/dev/null; }
console="$PVM_STATE_ROOT/$id/logs/console.log"
state_file="$PVM_STATE_ROOT/$id/state.json"
events="$PVM_CGROUP_ROOT/$id/cgroup.events"
e2e_wait "real guest console ticks" 45 grep -q PVM_E2E_TICK "$console"
runtime="$(jq -ce '[.pid, .metadata.pid_start] | select(.[0] > 0 and .[1] != null)' "$state_file")"

e2e_request "$status_path/refreshes" -d '{"duration":2}' >/dev/null
e2e_wait "public API to report paused" 15 sandbox_state paused
grep -qx 'frozen 1' "$events"
grep -qx 'populated 1' "$events"
# Allow logs already queued at the moment of freeze to drain.
sleep 1
ticks="$(grep -c PVM_E2E_TICK "$console")"
sleep 2
[[ "$(grep -c PVM_E2E_TICK "$console")" == "$ticks" ]] || e2e_fail "guest still emitted ticks while frozen"

e2e_request "$status_path/connect" -d '{"timeout":60}' | jq -e '.state == "running"'
e2e_wait "kernel to thaw the sandbox" 10 grep -qx 'frozen 0' "$events"
[[ "$(jq -c '[.pid, .metadata.pid_start]' "$state_file")" == "$runtime" ]] ||
    e2e_fail "connect replaced the original runtime"
guest_ticked() { [[ "$(grep -c PVM_E2E_TICK "$console")" -gt "$ticks" ]]; }
e2e_wait "same guest to emit more ticks" 10 guest_ticked

e2e_request "$status_path" -X DELETE >/dev/null
echo "PASS: real cgroup timeout freeze, host verification and same-runtime resume"
