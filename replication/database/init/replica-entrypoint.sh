#!/bin/bash
set -e

PGDATA=/var/lib/postgresql/data
PRIMARY_HOST=demo-pg-primary

# Clone the primary only if the data directory is empty
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  # Wait for the primary only when a fresh clone is needed
  until pg_isready -h "$PRIMARY_HOST" -p 5432 -U postgres; do
    echo ">>> Waiting for primary..."
    sleep 3
  done

  echo ">>> Running pg_basebackup from $PRIMARY_HOST ..."
  rm -rf "${PGDATA:?}"/*
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"

  PGPASSWORD=replicator_pass gosu postgres pg_basebackup \
    -h "$PRIMARY_HOST" -U replicator \
    -D "$PGDATA" -X stream -S replica_slot -R -P \
    --checkpoint=fast
fi

exec gosu postgres postgres -c hot_standby=on
