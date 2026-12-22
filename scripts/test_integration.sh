#!/bin/bash
set -ex
# Alpine 架构名与 uname -m 一致（x86_64/aarch64），riscv64 等未来再议
ALPINE_ARCH=$(uname -m)

echo "Building binary..."
go build -o bin/umlctl ./cmd/umlctl

echo "Creating rootfs.img..."
dd if=/dev/zero of=rootfs.img bs=1M count=100
mkfs.ext4 rootfs.img

echo "Downloading Alpine Edge minirootfs..."
EDGE_TAR=$(curl -s https://dl-cdn.alpinelinux.org/alpine/edge/releases/$ALPINE_ARCH/latest-releases.yaml | grep "file: alpine-minirootfs" | awk 'NR == 1 { print $2 }')
wget -q "https://dl-cdn.alpinelinux.org/alpine/edge/releases/$ALPINE_ARCH/${EDGE_TAR}" -O alpine.tar.gz

echo "Mounting and extracting..."
mkdir -p mnt
sudo mount -o loop rootfs.img mnt
sudo tar -xzf alpine.tar.gz -C mnt/

echo "Creating an init script..."
cat << 'EOF' | sudo tee mnt/init.sh
#!/bin/sh
echo "=============================="
echo " HELLO_FROM_UML_CONTAINER"
echo "=============================="
if [ "$(uname -m)" = aarch64 ]; then
    mount -o remount,rw /
    echo ARM64_SNAPSHOT_PAYLOAD >/arm64-snapshot-payload
    sync
    echo ARM64_SNAPSHOT_READY
    sleep 30
fi
# Power off the UML kernel
poweroff -f
EOF
sudo chmod +x mnt/init.sh

sudo umount mnt

echo "Running UML with custom compiled linux kernel..."
# umlctl's own stdout/stderr (status line, warnings) goes to uml.log.
# The UML kernel console is tee'd to a separate file by internal/log.SetupConsoleLog
# at <RootDir>/<id>/logs/console.log (RootDir defaults to /var/lib/uml-container/containers).
UMLCTL_LOG=uml.log
CONSOLE_LOG=/var/lib/uml-container/containers/integration-test/logs/console.log

ROOTFS_REAL=$(realpath ./rootfs.img)
STATE_DIR=/var/lib/uml-container/containers/integration-test
CGROUP_DIR=/sys/fs/cgroup/uml/integration-test
if [ "$ALPINE_ARCH" = aarch64 ]; then
    if [ -z "${AGENTPVM_BIN:-}" ]; then
        go build -o bin/agentpvm ./cmd/agentpvm
        AGENTPVM_BIN="$(pwd)/bin/agentpvm"
    fi
    sudo mkdir -p "$STATE_DIR"
    sudo install -m 0600 "$ROOTFS_REAL" "$STATE_DIR/rootfs.img"
    ROOTFS_REAL="$STATE_DIR/rootfs.img"
fi

# fb4ed76a hardened validateRootfs: the rootfs is interpolated into the UML
# kernel cmdline (ubd0=...) and must be absolute — resolve against the cwd
# of this script before invoking umlctl (sudo preserves the expanded path).
#
# A failed start must fail the script: dump umlctl's own log and exit now
# (the old '|| true' masked startup failures). The launch is also BOUNDED by
# timeout(1): if umlctl (or the UML kernel under it) hangs, timeout kills it
# after BOOT_TIMEOUT seconds so THIS script regains control and dumps every
# piece of evidence it has (uml.log, UML console.log, state.json, process
# table). Without the bound, a hang runs straight into the workflow's
# timeout-minutes CANCEL, which skips the workflow's own dump steps
# (cancel != failure) and leaves zero diagnostics behind — exactly the
# evidence-free failure seen in the 1090982 run.
# timeout(1) runs as root inside sudo so it can signal the privileged umlctl;
# -k adds a SIGKILL follow-up in case umlctl ignores the SIGTERM (rc 124 =
# timed out). BOOT_TIMEOUT must stay comfortably below the workflow step's
# timeout-minutes budget so the dumps below actually get emitted.
BOOT_TIMEOUT=480
# Canonical path of the kernel binary THIS test launches; the failure
# cleanup below compares /proc/<pid>/exe against it to verify process
# identity before killing (a cmdline substring match is spoofable by any
# process merely mentioning "bin/linux" in its argv).
KERNEL_REAL=$(realpath ./bin/linux)
# Hang diagnostics: run the launch in the BACKGROUND so this script can
# inspect the live UML process while it is still stuck. Once timeout(1)
# kills umlctl, the UML kernel dies via Pdeathsig (SIGKILL) and no live
# evidence survives — the previous runs' "(none)" process dumps were exactly
# that. DIAG_AFTER seconds into a still-alive launch, capture per-thread
# /proc syscall/wchan/stack (a wedge shows the exact call it is parked in;
# a seccomp-denied call loops as EPERM in the strace) plus a bounded live
# strace of the UML pid. All /proc reads are read-only.
DIAG_AFTER=90
if sudo test -f "$CONSOLE_LOG"; then
    sudo truncate -s 0 "$CONSOLE_LOG"
fi
set +e
sudo timeout -k 15 "${BOOT_TIMEOUT}" ./bin/umlctl start --name integration-test --kernel ./bin/linux --rootfs "$ROOTFS_REAL" --init /init.sh > "$UMLCTL_LOG" 2>&1 &
LAUNCH_PID=$!
ELAPSED=0
DIAG_DONE=0
ARM64_CHECK=0
while kill -0 "$LAUNCH_PID" 2>/dev/null; do
    sleep 5
    ELAPSED=$((ELAPSED + 5))
    if [ "$ALPINE_ARCH" = aarch64 ] && [ "$ARM64_CHECK" -eq 0 ] \
        && sudo grep -q ARM64_SNAPSHOT_READY "$CONSOLE_LOG" 2>/dev/null; then
        ARM64_CHECK=1
        echo 1 | sudo tee "$CGROUP_DIR/cgroup.freeze" >/dev/null
        for _ in $(seq 1 50); do
            sudo grep -qx 'frozen 1' "$CGROUP_DIR/cgroup.events" && break
            sleep 0.1
        done
        if sudo grep -qx 'frozen 1' "$CGROUP_DIR/cgroup.events"; then
            RESULT=$(sudo env PVM_CRIU_BIN=/nonexistent "$AGENTPVM_BIN" snapshot create integration-test native-arm64)
            SNAP_RC=$?
            SNAP_ID=$(awk '/^Event snapshot created:/ {print $4}' <<< "$RESULT")
            if [ "$SNAP_RC" -eq 0 ] && [ -n "$SNAP_ID" ] \
                && sudo debugfs -R 'cat /arm64-snapshot-payload' "$STATE_DIR/snapshots/$SNAP_ID/rootfs.img" 2>/dev/null \
                   | grep -qx ARM64_SNAPSHOT_PAYLOAD; then
                ARM64_CHECK=2
            else
                echo "ARM64 filesystem snapshot failed: $RESULT"
            fi
        fi
        echo 0 | sudo tee "$CGROUP_DIR/cgroup.freeze" >/dev/null
    fi
    if [ "$ELAPSED" -ge "$DIAG_AFTER" ] && [ "$DIAG_DONE" -eq 0 ]; then
        DIAG_DONE=1
        UML_PID_LIVE=$(sudo grep -o '"pid"[[:space:]]*:[[:space:]]*[0-9]\+' /var/lib/uml-container/containers/integration-test/state.json 2>/dev/null | grep -o '[0-9]\+$' || true)
        if [ -n "$UML_PID_LIVE" ] && sudo kill -0 "$UML_PID_LIVE" 2>/dev/null; then
            echo "=== HANG DIAGNOSTICS (launch alive after ${ELAPSED}s; UML pid $UML_PID_LIVE) ==="
            echo "--- process tree states (STAT+WCHAN) ---"
            sudo ps -eo pid,ppid,stat,wchan:32,cmd | grep -E 'bin/linux|umlctl' | grep -v grep || true
            echo "--- per-thread current syscall / wchan / kernel stack ---"
            for T in /proc/"$UML_PID_LIVE"/task/*; do
                echo "[$T]"
                sudo cat "$T/syscall" 2>/dev/null || echo "(syscall unreadable)"
                echo "wchan: $(sudo cat "$T/wchan" 2>/dev/null || echo '?')"
                sudo cat "$T/stack" 2>/dev/null || true
            done
            echo "--- live strace of UML pid (15s, last 150 lines; EPERM = seccomp-denied) ---"
            sudo timeout 15 strace -f -p "$UML_PID_LIVE" 2>&1 | tail -150 || true
            echo "=== END HANG DIAGNOSTICS ==="
        else
            echo "(no live UML pid for hang diagnostics)"
        fi
    fi
done
wait "$LAUNCH_PID"
START_RC=$?
set -e
if [ "$START_RC" -ne 0 ]; then
    if [ "$START_RC" -eq 124 ] || [ "$START_RC" -eq 137 ]; then
        echo "FAILED: umlctl start still alive after ${BOOT_TIMEOUT}s — HANG, not a clean failure."
    fi
    echo "FAILED: umlctl start exited $START_RC — $UMLCTL_LOG contents:"
    cat "$UMLCTL_LOG" 2>/dev/null || echo "(no umlctl log)"
    echo "---- UML console ($CONSOLE_LOG) ----"
    sudo cat "$CONSOLE_LOG" 2>/dev/null || echo "(no console.log found)"
    echo "---- container state.json ----"
    sudo cat /var/lib/uml-container/containers/integration-test/state.json 2>/dev/null || echo "(no state.json)"
    echo "---- surviving UML/umlctl processes (STAT+WCHAN show where they are stuck) ----"
    sudo ps -eo pid,ppid,stat,wchan:32,cmd | grep -E 'bin/linux|umlctl' | grep -v grep || echo "(none)"
    # The recorded PID is the stage-1 launcher for a jailed boot. Also
    # check its children and this test's cgroup for surviving UML processes.
    STATE_JSON="$STATE_DIR/state.json"
    UML_PID=$(sudo grep -o '"pid"[[:space:]]*:[[:space:]]*[0-9]\+' "$STATE_JSON" 2>/dev/null | grep -o '[0-9]\+$' || true)
    JAIL_ROOT=/tmp/pvm-jails/integration-test/root
    JAIL_KERNEL=/pvm/bin/linux
    for PID in "$UML_PID" $(sudo pgrep -P "$UML_PID" 2>/dev/null || true) \
        $(sudo cat "$CGROUP_DIR/cgroup.procs" 2>/dev/null || true); do
        [[ "$PID" =~ ^[1-9][0-9]*$ ]] || continue
        PROC="/proc/$PID"
        if sudo test "$PROC/root" -ef "$JAIL_ROOT" \
            && sudo test "$PROC/exe" -ef "$PROC/root$JAIL_KERNEL" \
            && sudo test "$PROC/exe" -ef "$KERNEL_REAL" \
            && sudo test "$PROC/root/images/rootfs.img" -ef "$ROOTFS_REAL"; then
            :
        elif sudo test "$PROC/exe" -ef "$KERNEL_REAL" \
            && sudo grep -qazFx "ubd0=$ROOTFS_REAL" "$PROC/cmdline" 2>/dev/null; then
            :
        else
            continue
        fi
        for CHILD in $(sudo pgrep -P "$PID" 2>/dev/null || true); do
            sudo kill -9 "$CHILD" 2>/dev/null || true
        done
        sudo kill -9 "$PID" 2>/dev/null || true
        echo "killed leftover UML kernel pid $PID (integration-test only)"
    done
    exit 1
fi

if [ "$ALPINE_ARCH" = aarch64 ] && [ "$ARM64_CHECK" -ne 2 ]; then
    echo "FAILED: ARM64 guest did not complete the freezer and filesystem snapshot test"
    exit 1
fi

echo "---- umlctl output ($UMLCTL_LOG) ----"
cat "$UMLCTL_LOG" 2>/dev/null || echo "(no umlctl log)"
echo "---- UML console ($CONSOLE_LOG) ----"
sudo cat "$CONSOLE_LOG" 2>/dev/null || echo "(no console.log found)"

# console.log is root-only (0600 inside a 0700 dir — see internal/log
# SetupConsoleLog hardening), and umlctl start runs under sudo, so grep the
# console log via sudo too; a plain grep gets EACCES which 2>/dev/null hides.
if grep -q "HELLO_FROM_UML_CONTAINER" "$UMLCTL_LOG" 2>/dev/null || sudo grep -q "HELLO_FROM_UML_CONTAINER" "$CONSOLE_LOG" 2>/dev/null; then
    echo "SUCCESS: UML booted and ran our init script!"
else
    echo "FAILED: Did not find expected output from UML."
    exit 1
fi
