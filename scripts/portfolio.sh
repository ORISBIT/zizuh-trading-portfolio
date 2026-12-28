#!/usr/bin/env bash
# Run inside an isolated temporary database. No broker or exchange account needed.
set -euo pipefail
cd "$(dirname "$0")/.."
mode="${1:-demo}"
case "$mode" in demo|test) ;; *) echo 'Usage: scripts/portfolio.sh [demo|test]' >&2; exit 2 ;; esac
for tool in initdb pg_ctl psql createdb cargo; do
    command -v "$tool" >/dev/null || { echo "Missing $tool. Add PostgreSQL's bin directory and Cargo to PATH." >&2; exit 1; }
done
if [ "$(id -u)" -eq 0 ]; then echo 'Run as a non-root user for initdb.' >&2; exit 1; fi

umask 077
tmp=$(mktemp -d /tmp/zizuh-demo.XXXXXXXX)
cleanup() {
    if [ -f "$tmp/db/postmaster.pid" ]; then
        pg_ctl -D "$tmp/db" -m fast -w stop >/dev/null || { echo "Check temporary database in $tmp" >&2; return; }
    fi
    rm -rf -- "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
unset PGHOST PGHOSTADDR PGPORT PGUSER PGPASSWORD PGDATABASE PGSERVICE PGOPTIONS PGSSLMODE PGCONNECT_TIMEOUT
export EXECUTOR_MODE=simulate DELIVERY_MODE=simulate
export PGHOST="$tmp" PGPORT=5432 PGUSER=zizuh
# Only the invoking user can access the socket. No TCP listener.
initdb -D "$tmp/db" -U zizuh -A trust --no-locale -E UTF8 >/dev/null
pg_ctl -D "$tmp/db" -o "-c listen_addresses='' -c unix_socket_directories=$tmp -p 5432" -l "$tmp/postgres.log" -w start >/dev/null
createdb portfolio
export DATABASE_URL="postgresql://zizuh@localhost/portfolio?host=$tmp"
export APP_DATABASE_URL="postgresql://dola_app_login@localhost/portfolio?host=$tmp"
export COMPLIANCE_DATABASE_URL="postgresql://dola_compliance_login@localhost/portfolio?host=$tmp"
for file in migrations/*.sql scripts/login_roles.sql; do
    psql -X -q -v ON_ERROR_STOP=1 -d portfolio -f "$file" > /dev/null
done

run() {
    # Tests in the original workspace can skip in the absence of a database.
    # Reject a skipped database check even when the harness itself returns 0.
    if ! cargo test --locked "$@" -- --test-threads=1 --nocapture >"$tmp/test.log" 2>&1; then
        tail -70 "$tmp/test.log" >&2
        exit 1
    fi
    if grep -Ei 'skipping|cannot connect' "$tmp/test.log" >&2; then
        echo "A required check did not run." >&2; exit 1
    fi
    awk '/^test result: ok\./ {total+=$4} END { if(total<1) exit 1; printf "  %d passed\n",total }' "$tmp/test.log"
}

if [ "$mode" = test ]; then
    run --workspace
    exit
fi
echo 'Zizuh Trading · isolated PostgreSQL · synthetic orders'
echo '1  Price a simulated purchase from a fixed order book.'
run -p zizuh-api quote::tests
echo '   Reuse an order key and verify that a second hold is rejected.'
run -p zizuh-api replayed_order_key_reserves_funds_once
echo '2  Deliver the same execution message twice.'
run -p zizuh-executor redelivery_does_not_duplicate_fill_or_settle
run -p zizuh-executor concurrent_redelivery_writes_one_fill_and_event
echo '   One claim, one fill, one settlement event.'
echo '3  Settle a separate sample trade. Fund BRL 1000 and reserve BRL 600.'
run -p ledger --test ledger_pg funding_hold_and_settle_flow
echo '   Remaining BRL 400. BTC 0.01 credited. The clearing account mirrors both legs.'
echo '4  Repeat the recovery of an orphaned order against a mock exchange.'
run -p zizuh-reconciler recover_forward_is_idempotent
echo '5  Stop recovery when the exchange scan is incomplete.'
run -p zizuh-reconciler truncated_scan_withholds_mutation
echo '   No cancellation or settlement on incomplete data.'
echo 'Done. These are independent test scenarios. Discarding the temporary database.'
