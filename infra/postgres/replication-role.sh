#!/bin/sh
set -eu
# Existing volumes from the single-node stack did not run Patroni's bootstrap.
case "$2" in primary|master|promoted) ;; *) exit 0 ;; esac
export PGUSER=rental PGDATABASE=postgres PGTARGETSESSIONATTRS=read-write
# Patroni emits on_role_change as promotion starts. Wait for recovery to finish.
for attempt in $(seq 1 30); do
    if psql -XAtqc 'SELECT 1' >/dev/null 2>&1; then break; fi
    sleep 1
done
psql -X -v ON_ERROR_STOP=1 <<'SQL'
\getenv repl_password RENTAL_REPLICATION_PASSWORD
SELECT format('CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD %L', :'repl_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'replicator')
\gexec
SQL
