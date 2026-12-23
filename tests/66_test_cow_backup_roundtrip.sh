#!/usr/bin/env bash
# Cross-check CoW isolation and portable snapshot backups with qemu-utils.
set -euo pipefail
cd "$(dirname "$0")/.."
for tool in qemu-img qemu-io jq; do
    command -v "$tool" >/dev/null || { echo "SKIP: requires $tool"; exit 0; }
done

tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
export PVM_STATE_ROOT="$tmp/state"
agentpvm="${AGENTPVM_BIN:-$tmp/agentpvm}"
if [[ -z "${AGENTPVM_BIN:-}" ]]; then
    go build -o "$agentpvm" ./cmd/agentpvm
fi
mkdir -p "$PVM_STATE_ROOT/source"
printf '{"id":"source","status":"stopped"}\n' > "$PVM_STATE_ROOT/source/state.json"

base="$PVM_STATE_ROOT/source/rootfs.img"
source_disk="$PVM_STATE_ROOT/source/overlay.qcow2"
clone_disk="$PVM_STATE_ROOT/clone/overlay.qcow2"
truncate -s 2M "$base"
qemu-io -f raw -c 'write -P 0x11 0 64k' "$base"
"$agentpvm" cow -backing "$base" -overlay "$source_disk"
qemu-io -f qcow2 -c 'write -P 0x22 64k 64k' "$source_disk"
"$agentpvm" snapshot clone source clone
qemu-img info --output=json "$clone_disk" | jq -e --arg path "$source_disk" '.["full-backing-filename"] == $path'
qemu-io -f qcow2 -c 'read -P 0x11 0 64k' -c 'read -P 0x22 64k 64k' "$clone_disk"
qemu-io -f qcow2 -c 'write -P 0x33 65536 4096' "$clone_disk"
qemu-io -f qcow2 -c 'read -P 0x22 64k 64k' "$source_disk"
qemu-io -f raw -c 'read -P 0x00 64k 64k' "$base"
"$agentpvm" cow -compact "$clone_disk"
qemu-img check "$clone_disk"
qemu-io -f qcow2 -c 'read -P 0x11 0 64k' -c 'read -P 0x33 65536 4096' -c 'read -P 0x22 69632 61440' "$clone_disk"

"$agentpvm" cow -to-raw "$clone_disk" -overlay "$tmp/expected.raw"
qemu-img convert -c -f raw -O qcow2 "$tmp/expected.raw" "$tmp/compressed.qcow2"
qemu-img check "$tmp/compressed.qcow2"
qemu-io -f qcow2 -c 'read -P 0x11 0 64k' -c 'read -P 0x33 65536 4096' "$tmp/compressed.qcow2"
# QEMU can update a compressed image. PVM's pure-Go reader and compactor
# report unsupported compressed clusters and leave the source bytes intact.
qemu-io -f qcow2 -c 'write -P 0x44 0 4096' -c 'read -P 0x44 0 4096' "$tmp/compressed.qcow2"
cp "$tmp/compressed.qcow2" "$tmp/compressed-before"
if "$agentpvm" cow -to-raw "$tmp/compressed.qcow2" -overlay "$tmp/unsupported.raw" > "$tmp/read.log" 2>&1; then
    echo "FAIL: PVM unexpectedly read compressed clusters" >&2
    exit 1
fi
grep -qi 'compressed.*unsupported' "$tmp/read.log"
if "$agentpvm" cow -compact "$tmp/compressed.qcow2" > "$tmp/compact.log" 2>&1; then
    echo "FAIL: PVM unexpectedly compacted compressed clusters" >&2
    exit 1
fi
grep -qi 'compressed.*unsupported' "$tmp/compact.log"
cmp "$tmp/compressed-before" "$tmp/compressed.qcow2"
qemu-img convert -O raw "$tmp/compressed.qcow2" "$tmp/inflated.raw"
qemu-io -f raw -c 'read -P 0x44 0 4096' -c 'read -P 0x33 65536 4096' "$tmp/inflated.raw"

# Flatten the clone before exporting so the backup does not depend on an
# absolute backing path. Verify it with the entire source tree moved away.
backup="$PVM_STATE_ROOT/portable"
mkdir -p "$backup/logs"
printf 'backup console log\n' > "$backup/logs/console.log"
"$agentpvm" cow -to-qcow2 "$clone_disk" -overlay "$backup/overlay.qcow2"
"$agentpvm" snapshot export portable "$tmp/backup.tgz"
mv "$PVM_STATE_ROOT" "$tmp/old-state"
mkdir "$PVM_STATE_ROOT"
"$agentpvm" snapshot import restored "$tmp/backup.tgz"
cmp "$tmp/old-state/portable/logs/console.log" "$PVM_STATE_ROOT/restored/logs/console.log"
"$agentpvm" cow -to-raw "$PVM_STATE_ROOT/restored/overlay.qcow2" -overlay "$tmp/restored.raw"
cmp "$tmp/expected.raw" "$tmp/restored.raw"
echo "PASS: CoW clone isolation, qcow2 interoperability, and portable backup round-trip"
