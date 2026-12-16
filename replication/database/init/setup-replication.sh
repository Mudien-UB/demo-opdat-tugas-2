#!/bin/bash
set -e

# Create the replication user and slot
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d postgres <<-EOSQL
  CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator_pass';
  SELECT pg_create_physical_replication_slot('replica_slot');
EOSQL

# Allow the replication connection from the docker network
echo "host replication replicator all scram-sha-256" >>"$PGDATA/pg_hba.conf"
