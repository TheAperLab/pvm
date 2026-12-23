#!/usr/bin/env bash
# 51_test_deploy_artifacts.sh — offline validation of the deploy surface:
# install.sh syntax, compose/openapi YAML, systemd unit shape, deploy check
# script, webui i18n parity.
# CI-safe.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

fail() { echo "❌ $1"; exit 1; }

echo "--- 1. shell scripts parse"
bash -n deploy/install.sh || fail "install.sh syntax"
for f in tests/*.sh; do bash -n "$f" || fail "$f syntax"; done

echo "--- 2. YAML artifacts parse"
python3 - <<'PYEOF' || exit 1
import yaml
for p in ("deploy/docker-compose.yml", "api/openapi.yaml"):
    with open(p) as f:
        yaml.safe_load(f)
    print(p, "OK")
PYEOF

echo "--- 3. systemd units carry the hardening contract"
for u in deploy/systemd/*.service; do
    grep -q "Type=simple" "$u" || fail "$u Type"
    grep -q "EnvironmentFile=" "$u" || fail "$u EnvironmentFile"
    grep -q "Restart=on-failure" "$u" || fail "$u Restart"
    grep -q "NoNewPrivileges=true" "$u" || fail "$u NoNewPrivileges"
done

echo "--- 4. deploy surface check script runs green"
# The Makefile (and its deploy-check target) was removed with the deploy
# restructure; scripts/check_openapi.sh is the structural check now.
bash scripts/check_openapi.sh || fail "check_openapi.sh"

echo "--- 5. webui i18n parity"
node webui/test/i18n_parity.mjs >/dev/null || fail "i18n parity"

echo "--- 6. openapi covers the new endpoints"
for route in "/api/identity" "/api/incidents" "/metrics" "/healthz" "/version" "/api/exec" "/api/templates/{id}/build" "/api/tasks/{id}/metrics" "/api/tasks/{id}/console" "/api/approvals/{id}/edit"; do
    grep -q "$route" api/openapi.yaml || fail "openapi missing $route"
done

echo "--- 7. systemd upgrade and rollback use staged binaries and preserve config"
(
    stage=$(mktemp -d)
    trap 'for pidfile in "$stage"/*.pid; do [ ! -f "$pidfile" ] || kill "$(cat "$pidfile")" 2>/dev/null || true; done; rm -rf "$stage"' EXIT
    mkdir -p "$stage"/{etc,bin,tools,units,state/restore-task}
    cat >"$stage/process.go" <<'EOF'
package main

import "time"

func main() {
	time.Sleep(time.Minute)
}
EOF
    go build -o "$stage/process" "$stage/process.go"
    export PVM_TEST_PROCESS="$stage/process"
    export PREFIX="$stage/bin" PVM_INSTALL_ENV_DIR="$stage/etc" PVM_INSTALL_UNIT_DIR="$stage/units"
    export PVM_TEST_REAL_INSTALL="$(command -v install)" PVM_TEST_REAL_MV="$(command -v mv)"
    export PVM_TEST_RENAME_FAILURE="$stage/rename-failure" PVM_TEST_COMPENSATION_FAILURE="$stage/compensation-failure"
    export PATH="$stage/tools:$PATH"
    export PVM_TEST_RESTART_FAILURE="$stage/restart-failure"
    export PVM_TEST_UNIT_DIR="$stage" PVM_TEST_RESTART_LOG="$stage/restarts"
    export PVM_TEST_UNREADY="$stage/not-ready"
    export PVM_TEST_PUBLISH_FAILURE="$stage/publish-failure"
    export PVM_STATE_ROOT="$stage/state"
    export PVM_INSTALL_API_HEALTH_URL=http://127.0.0.1:8080/healthz
    export PVM_INSTALL_WEBUI_HEALTH_URL=http://127.0.0.1:3000/healthz
    (
        source deploy/install.sh --help >/dev/null
        for unit in agentpvm-api.service agentpvm-webui.service; do
            printf 'preserve me\n' > "$stage/$unit.original"
            ln -s "$stage/$unit.original" "$UNIT_DIR/$unit"
            write_service_unit "$unit" "/var/lib/pvm $stage/state"
            test ! -L "$UNIT_DIR/$unit"
            grep -Fxq 'preserve me' "$stage/$unit.original"
            grep -Fxq "ReadWritePaths=/var/lib/pvm $stage/state" "$UNIT_DIR/$unit"
        done
    )
    for bin in agentpvm umlctl; do
        cp "$PVM_TEST_PROCESS" "$PREFIX/$bin"
        printf '\nold-%s\n' "$bin" >> "$PREFIX/$bin"
    done
    printf 'API_SECRET=keep-test-key\n  PVM_STATE_ROOT=%s/state' "$stage" > "$PVM_INSTALL_ENV_DIR/pvm.env"
    cat >"$stage/tools/id" <<'EOF'
#!/usr/bin/env bash
echo 0
EOF
    cat >"$stage/tools/ss" <<'EOF'
#!/usr/bin/env bash
echo LISTEN
EOF
    cat >"$stage/tools/df" <<'EOF'
#!/usr/bin/env bash
echo "Filesystem 1024-blocks Used Available Capacity Mounted"
echo "mock 4194304 0 4194304 0% /var/lib"
EOF
    cat >"$stage/tools/go" <<'EOF'
#!/usr/bin/env bash
set -eu
if [[ "$1" == version ]]; then
    echo 'go version go1.23.12 linux/arm64'
    exit 0
fi
test "$1" = build
test -s webui/.output/public/index.html
test -s internal/network/bpf_bpfel.o
while [[ "$1" != -o ]]; do shift; done
out=$2
for bin in agentpvm umlctl; do
    cp "$PVM_TEST_PROCESS" "$out/$bin"
    printf '\nnew-%s\n' "$bin" >> "$out/$bin"
done
EOF
    cat >"$stage/tools/systemctl" <<'EOF'
#!/usr/bin/env bash
set -eu
unit=${!#}
pidfile="$PVM_TEST_UNIT_DIR/$unit.pid"
case "$1" in
    show)
        case "$2" in
            --property=LoadState) echo loaded ;;
            --property=ExecStart) printf '{ path=%s/agentpvm ; argv[]=agentpvm api -port 8080 ; }\n' "$PREFIX" ;;
            --property=EnvironmentFiles) printf '%s/pvm.env (ignore_errors=no)\n' "$PVM_INSTALL_ENV_DIR" ;;
            --property=MainPID) cat "$pidfile" ;;
        esac
        ;;
    restart|start)
        printf '%s %s\n' "$1" "$unit" >> "$PVM_TEST_RESTART_LOG"
        if [[ -f "$PVM_TEST_RESTART_FAILURE" ]]; then
            rm "$PVM_TEST_RESTART_FAILURE"
            exit 1
        fi
        [[ ! -f "$pidfile" ]] || kill "$(cat "$pidfile")" 2>/dev/null || true
        "$PREFIX/agentpvm" 60 </dev/null >/dev/null 2>&1 9>&- &
        echo "$!" > "$pidfile"
        ;;
    is-active)
        test -f "$pidfile"
        ;;
    stop)
        [[ ! -f "$pidfile" ]] || kill "$(cat "$pidfile")" 2>/dev/null || true
        rm -f "$pidfile"
        ;;
esac
EOF
    cat >"$stage/tools/install" <<'EOF'
#!/usr/bin/env bash
if [[ -f "$PVM_TEST_PUBLISH_FAILURE" ]]; then
    exit 17
fi
exec "$PVM_TEST_REAL_INSTALL" "$@"
EOF
    cat >"$stage/tools/mv" <<'EOF'
#!/usr/bin/env bash
source=${@: -2:1}
target=${!#}
if [[ -f "$PVM_TEST_RENAME_FAILURE" && "$source" == */new && "$target" == "$PREFIX/umlctl" ]]; then
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm" || exit 18
    exit 17
fi
if [[ -f "$PVM_TEST_COMPENSATION_FAILURE" && "$source" == */previous && "$target" == "$PREFIX/agentpvm" ]]; then
    exit 19
fi
exec "$PVM_TEST_REAL_MV" "$@"
EOF
    cat >"$stage/tools/pnpm" <<'EOF'
#!/usr/bin/env bash
touch "$PVM_TEST_PUBLISH_FAILURE.pnpm"
exit 17
EOF
    cat >"$stage/tools/curl" <<'EOF'
#!/usr/bin/env bash
if [[ -f "$PVM_TEST_UNREADY" ]] && LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"; then
    exit 1
fi
if [[ -f "$PVM_TEST_UNREADY.rollback" && "${!#}" == "$PVM_INSTALL_API_HEALTH_URL" ]]; then
    exit 1
fi
EOF
    chmod +x "$stage/tools/"*
    systemctl start agentpvm-api.service
    systemctl start agentpvm-webui.service
    mkdir -p "$stage/checkout/"{deploy,webui/.output/public,internal/network}
    cp deploy/install.sh deploy/pvm.env.example "$stage/checkout/deploy/"
    if bash "$stage/checkout/deploy/install.sh" --upgrade > "$stage/missing.log" 2>&1; then
        fail "upgrade accepted missing WebUI assets"
    fi
    grep -q 'missing WebUI build' "$stage/missing.log"
    test ! -e "$PVM_TEST_PUBLISH_FAILURE.pnpm"
    printf 'generated\n' > "$stage/checkout/webui/.output/public/index.html"
    if bash "$stage/checkout/deploy/install.sh" --upgrade > "$stage/missing.log" 2>&1; then
        fail "upgrade accepted missing eBPF assets"
    fi
    grep -q 'missing eBPF build' "$stage/missing.log"
    for name in bpf tapdp; do
        for arch in bpfel bpfeb; do
            printf 'generated\n' > "$stage/checkout/internal/network/${name}_${arch}.o"
            printf 'generated\n' > "$stage/checkout/internal/network/${name}_${arch}.go"
        done
    done
    bash "$stage/checkout/deploy/install.sh" --upgrade
    LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    grep -qx API_SECRET=keep-test-key "$PVM_INSTALL_ENV_DIR/pvm.env"
    grep -Fxq "  PVM_STATE_ROOT=$stage/state" "$PVM_INSTALL_ENV_DIR/pvm.env"
    test "$(grep -c 'PVM_STATE_ROOT=' "$PVM_INSTALL_ENV_DIR/pvm.env")" = 1
    grep -qx PVM_AUDIT_ROOT=/var/lib/pvm/audit "$PVM_INSTALL_ENV_DIR/pvm.env"
    backups=("$PVM_INSTALL_ENV_DIR"/upgrades/*/)
    state_file="$stage/state/restore-task/state.json"
    for restore_state in \
        '{"status":"resuming","metadata":{"status":"running"}}' \
        '{"status":"ready","overlay_restore":{"staged_path":"/staging/overlay.qcow2"}}' \
        '{"status":"ready","overlay_restore":{"spec_fp":"installed"}}' \
        '{"status":"ready","reuse_overlay":true}'; do
        printf '%s\n' "$restore_state" > "$state_file"
        if bash deploy/install.sh --rollback "${backups[0]}"; then
            fail "rollback replaced the current release during a restore: $restore_state"
        fi
        LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    done
    printf '{"status":"running","metadata":{"status":"resuming","overlay_restore":{},"reuse_overlay":true}}\n' > "$state_file"
    freeze_intent="${state_file%/*}/.snapshot-freeze.json"
    printf '{"pid":123,"pid_start":"42","boot_id":"test-boot"}\n' > "$freeze_intent"
    if bash deploy/install.sh --rollback "${backups[0]}"; then
        fail "rollback replaced the current release while a snapshot freeze needed recovery"
    fi
    LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    rm -f "$freeze_intent"
    (
        exec 8<"$PVM_STATE_ROOT"
        flock -s 8
        if bash deploy/install.sh --rollback "${backups[0]}"; then
            fail "rollback replaced the current release during a live raw snapshot"
        fi
        LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    )
    : > "$PVM_TEST_RESTART_LOG"
    touch "$PVM_TEST_PUBLISH_FAILURE"
    result=0
    bash deploy/install.sh --rollback "${backups[0]}" || result=$?
    [ "$result" = 17 ] || fail "rollback lost the file publication error, status $result"
    grep -Fxq 'start agentpvm-api.service' "$PVM_TEST_RESTART_LOG" || fail "API stayed stopped after publication error"
    grep -Fxq 'start agentpvm-webui.service' "$PVM_TEST_RESTART_LOG" || fail "WebUI stayed stopped after publication error"
    LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    rm -f "$PVM_TEST_PUBLISH_FAILURE"
    : > "$PVM_TEST_RESTART_LOG"
    touch "$PVM_TEST_RENAME_FAILURE"
    result=0
    bash deploy/install.sh --rollback "${backups[0]}" || result=$?
    [ "$result" = 17 ] || fail "rollback did not compensate for a partial publication, status $result"
    LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    LC_ALL=C grep -aqx new-umlctl "$PREFIX/umlctl"
    grep -Fxq 'start agentpvm-api.service' "$PVM_TEST_RESTART_LOG" || fail "API stayed stopped after compensation"

    : > "$PVM_TEST_RESTART_LOG"
    touch "$PVM_TEST_COMPENSATION_FAILURE"
    result=0
    bash deploy/install.sh --rollback "${backups[0]}" || result=$?
    [ "$result" = 17 ] || fail "rollback lost its publication error after failed compensation"
    test ! -s "$PVM_TEST_RESTART_LOG" || fail "services started with a partially restored release"
    rm -f "$PVM_TEST_RENAME_FAILURE" "$PVM_TEST_COMPENSATION_FAILURE"
    bash deploy/install.sh --rollback "${backups[0]}"
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
    touch "$PVM_TEST_RESTART_FAILURE"
    if bash "$stage/checkout/deploy/install.sh" --upgrade; then
        fail "failed service restart must fail the upgrade"
    fi
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
    touch "$PVM_TEST_UNREADY"
    if bash "$stage/checkout/deploy/install.sh" --upgrade; then
        fail "a running service without a healthy API must fail the upgrade"
    fi
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
    : > "$PVM_TEST_RESTART_LOG"
    touch "$PVM_TEST_UNREADY.rollback"
    if bash deploy/install.sh --rollback "${backups[0]}"; then
        fail "rollback must report an unhealthy service"
    fi
    grep -Fxq 'restart agentpvm-webui.service' "$PVM_TEST_RESTART_LOG" || fail "rollback skipped WebUI after an unhealthy API"
)
echo "✅ 51 deploy artifacts suite passed"
