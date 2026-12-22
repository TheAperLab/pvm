#!/usr/bin/env bash
# Real vhost guest writes, qcow2 capture, event-snapshot API and a fresh boot after rollback.
set -euo pipefail
# shellcheck source=tests/lib/native_guest.sh
source "$(dirname "$0")/lib/native_guest.sh"
e2e_setup

id="vhost-snapshot-$$"
base="$e2e_images/base.img"
overlay="$PVM_STATE_ROOT/$id/custom.qcow2"
cat > "$e2e_tmp/rootfs/init.sh" <<'GUEST'
#!/bin/sh
set -eu
mount -t proc proc /proc
mount -o remount,rw /
if [ -f /pvm-e2e-payload ]; then
    printf 'PVM_E2E_RESTORED=%s\n' "$(cat /pvm-e2e-payload)"
else
    printf 'vhost-guest-write\n' > /pvm-e2e-payload
    sync
    echo PVM_E2E_VHOST_WROTE
fi
exec busybox poweroff -f
GUEST
e2e_make_image "$base"
cat > "$e2e_tmp/task.toml" <<EOF_SPEC
version = 1
caller = "native-test"
tenant = "native-test"

[runtime]
name = "$id"
memory = "256M"

[workspace]
base_image = "$base"
rootfs_size_mb = 160
overlay = "$overlay"
init = "/init.sh"

[kernel]
path = "$PVM_KERNEL"
use_vhost_blk = true

[network]
enabled = false
EOF_SPEC

e2e_server api 18262
url="http://127.0.0.1:18262/api/tasks/$id"
timeout -k 5 60 "$e2e_bin" run -config "$e2e_tmp/task.toml" > "$e2e_tmp/boot.log" 2>&1
console="$PVM_STATE_ROOT/$id/logs/console.log"
grep -q 'PVM_E2E_VHOST_WROTE' "$console"
jq -e --arg path "$overlay" '.active_overlay == $path' "$PVM_STATE_ROOT/$id/state.json"
# The grown raw disk is the backing image, so it must not contain the guest write.
debugfs -R 'ls -l /' "$PVM_STATE_ROOT/$id/rootfs.img" > "$e2e_tmp/backing.txt" 2>/dev/null
grep -q 'init.sh' "$e2e_tmp/backing.txt"
if grep -q 'pvm-e2e-payload' "$e2e_tmp/backing.txt"; then
    e2e_fail "guest unexpectedly wrote to the backing image"
fi

snapshot="$(e2e_request "$url/snapshots" -d '{"event_id":"native-vhost","filesystem_only":true}')"
snap_id="$(jq -er '.id' <<<"$snapshot")"
jq -e '.metadata.snapshot_scope == "filesystem" and .metadata.memory_state == "n/a"' <<<"$snapshot"
snap_disk="$(jq -er '.disk_overlay' <<<"$snapshot")"
[[ "$snap_disk" == "$PVM_STATE_ROOT/$id/snapshots/$snap_id/overlay.qcow2" ]]
e2e_request "$url/snapshots/$snap_id" | jq -e --arg id "$snap_id" '.id == $id'

temporary="$(e2e_request "$url/snapshots" -d '{"event_id":"retention","filesystem_only":true,"ttl":"2s"}')"
temporary_id="$(jq -er '.id' <<<"$temporary")"
jq -e '.expires_at | type == "string"' <<<"$temporary"

# Discard the test-owned active overlay after the snapshot. The snapshot
# must still contain the guest's data and be able to restore this disk.
truncate -s 0 "$overlay"
"$e2e_bin" cow -to-raw "$snap_disk" -overlay "$e2e_tmp/snapshot.raw"
debugfs -R 'cat /pvm-e2e-payload' "$e2e_tmp/snapshot.raw" 2>/dev/null | grep -Fx 'vhost-guest-write'
e2e_request "$url/rollback" -d "$(jq -nc --arg id "$snap_id" '{snapshot_id: $id}')" >/dev/null

timeout -k 5 60 "$e2e_bin" run -config "$e2e_tmp/task.toml" > "$e2e_tmp/reboot.log" 2>&1
grep -q 'PVM_E2E_RESTORED=vhost-guest-write' "$console"

e2e_request "$url/snapshots/$snap_id" -X DELETE >/dev/null
snapshot_expired() {
    local status
    status="$(curl -sS --max-time 5 -H "Authorization: Bearer $API_SECRET" -o /dev/null -w '%{http_code}' \
        "$url/snapshots/$temporary_id")" && [[ "$status" == 404 && ! -e "$PVM_STATE_ROOT/$id/snapshots/$temporary_id" ]]
}
# The production sweeper runs once a minute, independently of the TTL.
e2e_wait "API watchdog to expire the temporary snapshot" 75 snapshot_expired
echo "PASS: real vhost snapshot, rollback boot and expiry"
