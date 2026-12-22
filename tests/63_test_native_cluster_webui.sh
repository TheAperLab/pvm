#!/usr/bin/env bash
# Exercise the real API and WebUI processes, one shared worker and guest disk handoff.
set -euo pipefail
# shellcheck source=tests/lib/native_guest.sh
source "$(dirname "$0")/lib/native_guest.sh"
e2e_setup

export PVM_CLUSTER_ROOT="$e2e_tmp/cluster"
export PVM_CLUSTER_WORKER_ID=integration-worker PVM_CLUSTER_SLOTS=1
base="$e2e_images/cluster.img"
cat > "$e2e_tmp/rootfs/init.sh" <<'GUEST'
#!/bin/sh
set -eu
mount -t proc proc /proc
mount -o remount,rw /
if [ -f /pvm-e2e-checkpoint ]; then
    printf 'PVM_E2E_CLUSTER_RESTORED=%s\n' "$(cat /pvm-e2e-checkpoint)"
else
    printf 'checkpoint-guest-write\n' > /pvm-e2e-checkpoint
    sync
    echo PVM_E2E_CLUSTER_READY
    sleep 25
fi
exec busybox poweroff -f
GUEST
e2e_make_image "$base"
e2e_server api 18263
e2e_server webui 18264
api=http://127.0.0.1:18263
ui=http://127.0.0.1:18264

e2e_request "$ui/cluster" --location | grep -F '/_nuxt/' > /dev/null
e2e_request "$ui/api/cluster" | jq -e '.nodes | keys == ["integration-worker"]'
e2e_request "$ui/api/cluster/nodes/integration-worker" -X PUT -d '{"drain":true}' >/dev/null
e2e_request "$api/api/cluster" | jq -e '.nodes["integration-worker"].drain'

body="$(jq -nc --arg template "$base" '{template: $template, cpu: 1, memoryMB: 256}')"
job="$(e2e_request "$ui/api/cluster/jobs" -d "$body")"
job_id="$(jq -er '.id' <<<"$job")"
job_state() { e2e_request "$api/api/cluster" | jq -ce --arg id "$job_id" '.jobs[$id]'; }
job_matches() { job_state | jq -e "$1" > /dev/null; }
request_action() { e2e_request "$ui/api/cluster/jobs/$job_id/$1" -X POST > /dev/null; }

job_matches '.phase == "queued" and (.sandbox == null)'
e2e_request "$ui/api/cluster/nodes/integration-worker" -X PUT -d '{"drain":false}' >/dev/null
e2e_wait "cluster worker to boot a guest" 45 job_matches '.phase == "running"'
source_id="$(job_state | jq -er '.sandbox')"
source_log="$PVM_STATE_ROOT/$source_id/logs/console.log"
e2e_wait "guest to write its checkpoint marker" 45 grep -q 'PVM_E2E_CLUSTER_READY' "$source_log"

request_action backup
e2e_wait "worker to reject online backup" 10 job_matches \
    '.action == null and .checkpoint == null and (.error | contains("cannot be independently verified"))'
e2e_wait "original cgroup to become empty" 35 grep -qx 'populated 0' "$PVM_CGROUP_ROOT/$source_id/cgroup.events"
task_stopped() {
    e2e_request "$api/api/tasks/$source_id" | jq -e '.status == "stopped" or .status == "exited"' >/dev/null
}
e2e_wait "sandbox to persist its stopped state" 10 task_stopped

request_action park
e2e_wait "worker to publish the offline checkpoint" 20 job_matches \
    '.phase == "parked" and (.checkpoint | length == 64)'
request_action resume
e2e_wait "worker to boot from the offline checkpoint" 45 job_matches '.phase == "running"'
resumed_id="$(job_state | jq -er '.sandbox')"
[[ "$resumed_id" != "$source_id" ]] || e2e_fail "cluster resume reused the source sandbox ID"
e2e_wait "restored guest to read checkpoint data" 45 grep -q \
    'PVM_E2E_CLUSTER_RESTORED=checkpoint-guest-write' "$PVM_STATE_ROOT/$resumed_id/logs/console.log"
echo "PASS: shared worker, WebUI cluster routes and offline checkpoint handoff"
