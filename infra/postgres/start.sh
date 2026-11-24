#!/bin/sh
set -eu
# Patroni consumes its own environment variables before starting callbacks.
export RENTAL_REPLICATION_PASSWORD="$PATRONI_REPLICATION_PASSWORD"
# Only the original data volume may initialize a new cluster. An existing member
# can restart independently, including when the other node is down.
if [ "$PATRONI_NAME" = postgres-replica ] && [ ! -s "$PGDATA/PG_VERSION" ]; then
    until wget -q -T 2 -O /dev/null http://postgres:8008/primary; do sleep 1; done
fi
exec /opt/patroni/bin/patroni /etc/patroni/patroni.yml
