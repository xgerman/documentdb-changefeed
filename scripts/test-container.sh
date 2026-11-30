#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
runtime="${CONTAINER_RUNTIME:-docker}"
major="${PG_MAJOR:-17}"
logical="${CHANGEFEED_LOGICAL_TEST:-1}"
if [[ "$major" != 17 || ( "$logical" != 0 && "$logical" != 1 ) ]]; then
    echo "Integration tests require PG_MAJOR=17 and CHANGEFEED_LOGICAL_TEST=0 or 1" >&2
    exit 1
fi

image="localhost/documentdb-changefeed-collections:pg${major}"
name="documentdb-changefeed-pg${major}-$$"
build_args=(-f tests/Dockerfile.documentdb --build-arg "PG_MAJOR=$major"
    --build-arg "DOCUMENTDB_IMAGE=${DOCUMENTDB_IMAGE:-ghcr.io/documentdb/documentdb/documentdb-local:pg17-0.117.0}")
log="$(mktemp)"
cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        "$runtime" logs "$name" 2>/dev/null || true
    fi
    "$runtime" rm -f "$name" >/dev/null 2>&1 || true
    rm -f "$log"
    exit "$status"
}
trap cleanup EXIT

if ! "$runtime" build "${build_args[@]}" -t "$image" . >"$log" 2>&1; then
    cat "$log"
    exit 1
fi
"$runtime" run -d --name "$name" -e PGHOST=/tmp \
    -e "CHANGEFEED_LOGICAL_TEST=$logical" "$image" >/dev/null
ready=false
for ((attempt=0; attempt<60; attempt++)); do
    if "$runtime" exec "$name" pg_isready -U postgres >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 1
done
if [ "$ready" != true ]; then
    echo "PostgreSQL $major did not become ready" >&2
    exit 1
fi
"$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/install_reference.py
if [ "$logical" == 1 ]; then
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/upgrade_reference.py
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/logical_reference.py
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/update_reference.py
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/watch_reference.py
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/demand_reference.py
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/restart_reference.py prepare
    "$runtime" restart "$name" >/dev/null
    for ((attempt=0; attempt<60; attempt++)); do
        if "$runtime" exec "$name" pg_isready -U postgres >/dev/null 2>&1; then
            break
        fi
        sleep 1
    done
    "$runtime" exec --user documentdb "$name" /usr/bin/python3 tests/restart_reference.py check
fi
