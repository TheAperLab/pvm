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
    mkdir -p "$stage"/{etc,bin,tools,units}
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
    export PATH="$stage/tools:$PATH"
    export PVM_TEST_RESTART_FAILURE="$stage/restart-failure"
    export PVM_TEST_UNIT_DIR="$stage"
    export PVM_TEST_UNREADY="$stage/not-ready"
    for bin in agentpvm umlctl; do
        cp "$PVM_TEST_PROCESS" "$PREFIX/$bin"
        printf '\nold-%s\n' "$bin" >> "$PREFIX/$bin"
    done
    printf 'API_SECRET=keep-test-key\n  PVM_STATE_ROOT=/example/state' > "$PVM_INSTALL_ENV_DIR/pvm.env"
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
    restart)
        if [[ -f "$PVM_TEST_RESTART_FAILURE" ]]; then
            rm "$PVM_TEST_RESTART_FAILURE"
            exit 1
        fi
        [[ ! -f "$pidfile" ]] || kill "$(cat "$pidfile")" 2>/dev/null || true
        "$PREFIX/agentpvm" 60 </dev/null >/dev/null 2>&1 9>&- &
        echo "$!" > "$pidfile"
        ;;
esac
EOF
    cat >"$stage/tools/curl" <<'EOF'
#!/usr/bin/env bash
if [[ -f "$PVM_TEST_UNREADY" ]] && LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"; then
    exit 1
fi
EOF
    chmod +x "$stage/tools/"*
    bash deploy/install.sh --upgrade
    LC_ALL=C grep -aqx new-agentpvm "$PREFIX/agentpvm"
    grep -qx API_SECRET=keep-test-key "$PVM_INSTALL_ENV_DIR/pvm.env"
    grep -qx '  PVM_STATE_ROOT=/example/state' "$PVM_INSTALL_ENV_DIR/pvm.env"
    test "$(grep -c 'PVM_STATE_ROOT=' "$PVM_INSTALL_ENV_DIR/pvm.env")" = 1
    grep -qx PVM_AUDIT_ROOT=/var/lib/pvm/audit "$PVM_INSTALL_ENV_DIR/pvm.env"
    backups=("$PVM_INSTALL_ENV_DIR"/upgrades/*/)
    bash deploy/install.sh --rollback "${backups[0]}"
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
    touch "$PVM_TEST_RESTART_FAILURE"
    if bash deploy/install.sh --upgrade; then
        fail "failed service restart must fail the upgrade"
    fi
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
    touch "$PVM_TEST_UNREADY"
    if bash deploy/install.sh --upgrade; then
        fail "a running service without a healthy API must fail the upgrade"
    fi
    LC_ALL=C grep -aqx old-agentpvm "$PREFIX/agentpvm"
)
echo "✅ 51 deploy artifacts suite passed"
