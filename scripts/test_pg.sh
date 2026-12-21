#!/usr/bin/env bash
# Run from a clean checkout with dev dependencies and PostgreSQL tools on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d /tmp/tttpg.XXXXXXXX)
export PGHOST="$work" PGUSER=reviewer PGPORT=55438 PYTHONPATH=src
unset PGSERVICE PGHOSTADDR
cleanup() {
  if [[ -S "$work/redis.sock" ]]; then redis-cli -s "$work/redis.sock" shutdown nosave || true; fi
  if [[ -f "$work/pg/postmaster.pid" ]]; then pg_ctl -D "$work/pg" -m fast -w stop; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
initdb -D "$work/pg" -U "$PGUSER" -A trust --no-locale -E UTF8 >/dev/null
pg_ctl -D "$work/pg" -l "$work/server.log" -o "-k $work -p $PGPORT -c listen_addresses=''" -w start
createdb gw_priority_test
export GW_TEST_DSN=postgresql:///gw_priority_test
"${PYTHON:-python}" -m pytest -ra "$@"
