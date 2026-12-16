#!/usr/bin/env bash
# Compare how the LOAD is distributed: single node vs sharded (router + 2 shards).
# For each workload it prints:
#   - pgbench throughput (TPS, latency)
#   - CPU / memory per container while the test runs (docker stats)
#   - database activity per node (rows read, blocks read, commits) from pg_stat_database
# Usage: DURATION=30 CLIENTS=8 ./load-benchmark.sh      (WORKLOAD=point|heavy|both)
set -uo pipefail

DURATION=${DURATION:-30}
CLIENTS=${CLIENTS:-8}
THREADS=${THREADS:-2}
WORKLOAD=${WORKLOAD:-both}

NETWORK=$(docker inspect demo-single --format '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}')
WORKDIR="$(cd "$(dirname "$0")" && pwd)/.bench-tmp"
mkdir -p "$WORKDIR"
trap 'rm -rf "$WORKDIR"' EXIT

# ---------- pgbench scripts ----------
# Light workload: random point lookup by user_id (touches a tiny slice of data)
cat > "$WORKDIR/point_single.sql" <<'SQL'
\set uid random(1, 100000)
SELECT * FROM transactions WHERE user_id = :uid;
SQL
cat > "$WORKDIR/point_sharded.sql" <<'SQL'
\set uid random(1, 100000)
\set par :uid % 2
SELECT * FROM transactions WHERE user_id = :uid AND user_id % 2 = :par;
SQL

# Heavy workload: join + aggregate over all data (CPU and I/O intensive)
cat > "$WORKDIR/heavy_single.sql" <<'SQL'
SELECT u.city, sum(t.total_amount) FROM users u JOIN transactions t ON t.user_id = u.id GROUP BY u.city;
SQL
cat > "$WORKDIR/heavy_sharded.sql" <<'SQL'
SELECT u.city, sum(t.total_amount) FROM users u JOIN transactions t ON t.user_id = u.id AND t.user_id % 2 = u.id % 2 GROUP BY u.city;
SQL

# ---------- helpers ----------
psql_in() { docker exec -i "$1" psql -U postgres -d data_ecommerce -qAt -c "$2"; }

sample_stats() { # $1 = output file, rest = containers to watch
  local out=$1; shift
  while true; do
    docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' "$@" >> "$out" 2>/dev/null
    sleep 1
  done
}

summarize() { # $1 = docker stats samples file
  awk '
    { name=$1; cpu=$2; sub("%","",cpu); mem=$3; v=mem+0
      if (mem ~ /GiB/) v*=1024; else if (mem ~ /KiB/) v/=1024
      n[name]++; cs[name]+=cpu; if (cpu+0>cm[name]) cm[name]=cpu+0
      ms[name]+=v; if (v>mm[name]) mm[name]=v }
    END { printf "%-20s %9s %9s %10s\n","container","avg CPU%","max CPU%","avg MiB"
          for (k in n) printf "%-20s %9.1f %9.1f %10.1f\n", k, cs[k]/n[k], cm[k], ms[k]/n[k] }
  ' "$1" | sort
}

db_stats() { # rest = containers
  printf "%-20s %12s %14s %14s %12s %12s\n" container commits rows_returned rows_fetched blks_read blks_hit
  for c in "$@"; do
    psql_in "$c" "SELECT xact_commit, tup_returned, tup_fetched, blks_read, blks_hit FROM pg_stat_database WHERE datname='data_ecommerce'" \
      | awk -F'|' -v c="$c" '{printf "%-20s %12s %14s %14s %12s %12s\n", c,$1,$2,$3,$4,$5}'
  done
}

run_scenario() { # $1=label $2=pg host (compose service) $3=script file, rest = containers to watch
  local label=$1 host=$2 script=$3; shift 3
  echo "=== $label"
  for c in "$@"; do psql_in "$c" "SELECT pg_stat_reset()" > /dev/null; done
  local stats="$WORKDIR/stats.txt"; : > "$stats"
  sample_stats "$stats" "$@" &
  local spid=$!
  docker run --rm --network "$NETWORK" -e PGPASSWORD=postgres -v "$WORKDIR":/w:ro postgres:17 \
    pgbench -n -h "$host" -U postgres -d data_ecommerce -c "$CLIENTS" -j "$THREADS" -T "$DURATION" -f "/w/$script" \
    | grep -E "tps =|latency average|transactions actually"
  kill "$spid" 2>/dev/null; wait "$spid" 2>/dev/null
  echo "-- resource usage during the run (docker stats; 100% = 1 CPU core)"
  summarize "$stats"
  echo "-- database activity per node (pg_stat_database)"
  db_stats "$@"
  echo
}

# ---------- run ----------
echo "=== Data size per node"
for c in demo-single demo-shard-router demo-shard-1 demo-shard-2; do
  printf "%-20s %s\n" "$c" "$(psql_in "$c" "SELECT pg_size_pretty(pg_database_size('data_ecommerce'))")"
done
echo

SHARDED="demo-shard-router demo-shard-1 demo-shard-2"
if [[ "$WORKLOAD" == "point" || "$WORKLOAD" == "both" ]]; then
  run_scenario "Light workload (point lookup) - single"  single point_single.sql  demo-single
  run_scenario "Light workload (point lookup) - sharded" router point_sharded.sql $SHARDED
fi
if [[ "$WORKLOAD" == "heavy" || "$WORKLOAD" == "both" ]]; then
  run_scenario "Heavy workload (join + aggregate) - single"  single heavy_single.sql  demo-single
  run_scenario "Heavy workload (join + aggregate) - sharded" router heavy_sharded.sql $SHARDED
fi
