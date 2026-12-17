
#!/usr/bin/env bash
set -euo pipefail

# ---------- Config ----------
REPLICATION=${REPLICATION:-false}
DURATION=${DURATION:-60}

WRITE_CLIENTS=${WRITE_CLIENTS:-4}
READ_CLIENTS=${READ_CLIENTS:-16}
REPORT_CLIENTS=${REPORT_CLIENTS:-8}
THREADS=${THREADS:-2}

PGHOST=${PGHOST:-localhost}
PGUSER=${PGUSER:-postgres}
PGPASSWORD=${PGPASSWORD:-postgres}
PGDATABASE=${PGDATABASE:-data_ecommerce}

PRIMARY_PORT=${PRIMARY_PORT:-5441}
REPLICA_PORT=${REPLICA_PORT:-5442}

# ---------- Setup ----------
export PGPASSWORD

WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT

PRIMARY=(
  -h "$PGHOST"
  -p "$PRIMARY_PORT"
  -U "$PGUSER"
  -d "$PGDATABASE"
)

REPLICA=(
  -h "$PGHOST"
  -p "$REPLICA_PORT"
  -U "$PGUSER"
  -d "$PGDATABASE"
)

# ---------- Validation ----------
command -v pgbench >/dev/null || {
  echo "ERROR: pgbench is not installed"
  exit 1
}

command -v psql >/dev/null || {
  echo "ERROR: psql is not installed"
  exit 1
}

psql "${PRIMARY[@]}" -qAt -c "SELECT 1" >/dev/null

if [[ "$REPLICATION" == "true" ]]; then
  STANDBY=$(psql "${REPLICA[@]}" -qAt \
    -c "SELECT pg_is_in_recovery()")

  if [[ "$STANDBY" != "t" ]]; then
    echo "ERROR: Replica is not a standby"
    exit 1
  fi
fi

# ---------- Get ID bounds ----------
IFS='|' read -r MIN_USER MAX_USER MIN_TRX MAX_TRX < <(
  psql "${PRIMARY[@]}" -qAt -F '|' -c "
    SELECT
      (SELECT min(id) FROM users),
      (SELECT max(id) FROM users),
      (SELECT min(id) FROM transactions),
      (SELECT max(id) FROM transactions);
  "
)

if [[ -z "$MIN_USER" || -z "$MIN_TRX" ]]; then
  echo "ERROR: Required tables are empty"
  exit 1
fi

# ---------- SQL workloads ----------
cat > "$WORKDIR/write.sql" <<'SQL'
\set trx_id random(:minTrx, :maxTrx)
UPDATE transactions
SET quantity = quantity
WHERE id = :trx_id;
SQL

cat > "$WORKDIR/read.sql" <<'SQL'
\set uid random(:minUser, :maxUser)

SELECT t.id, t.transaction_date, t.total_amount, p.name
FROM transactions t
JOIN products p ON p.id = t.product_id
WHERE t.user_id = :uid
ORDER BY t.transaction_date DESC
LIMIT 20;
SQL

cat > "$WORKDIR/report.sql" <<'SQL'
SELECT
    p.category,
    count(*) AS total_trx,
    sum(t.total_amount) AS revenue
FROM transactions t
JOIN products p ON p.id = t.product_id
WHERE t.status <> 'cancelled'
GROUP BY p.category;
SQL

# ---------- Routing ----------
READ_PORT=$PRIMARY_PORT

if [[ "$REPLICATION" == "true" ]]; then
  READ_PORT=$REPLICA_PORT
fi

# ---------- Display config ----------
echo "======================================"
echo " PostgreSQL Replication Benchmark"
echo "======================================"

echo "Mode          : REPLICATION=$REPLICATION"
echo "Write target  : Primary ($PRIMARY_PORT)"
echo "Read target   : $READ_PORT"
echo "Duration      : ${DURATION}s"
echo "Clients       : write=$WRITE_CLIENTS read=$READ_CLIENTS report=$REPORT_CLIENTS"
echo "Threads       : $THREADS"
echo "Retry         : Not configured (pgbench)"
echo "======================================"
echo

# ---------- Reset statistics ----------
psql "${PRIMARY[@]}" -qAt -c "SELECT pg_stat_reset()" >/dev/null

if [[ "$REPLICATION" == "true" ]]; then
  psql "${REPLICA[@]}" -qAt -c "SELECT pg_stat_reset()" >/dev/null
fi

# ---------- Benchmark runner ----------
run_benchmark() {
  local name=$1
  local port=$2
  local clients=$3
  local sql=$4

  if (( clients == 0 )); then
    return
  fi

  echo "Starting $name ($clients clients)..."

  pgbench \
    -n \
    -h "$PGHOST" \
    -p "$port" \
    -U "$PGUSER" \
    -d "$PGDATABASE" \
    -c "$clients" \
    -j "$THREADS" \
    -T "$DURATION" \
    -f "$WORKDIR/$sql" \
    -D minUser="$MIN_USER" \
    -D maxUser="$MAX_USER" \
    -D minTrx="$MIN_TRX" \
    -D maxTrx="$MAX_TRX" \
    > "$WORKDIR/$name.log" 2>&1
}

# ---------- Run workloads concurrently ----------
run_benchmark write "$PRIMARY_PORT" "$WRITE_CLIENTS" write.sql &
PID_WRITE=$!

run_benchmark read "$READ_PORT" "$READ_CLIENTS" read.sql &
PID_READ=$!

run_benchmark report "$READ_PORT" "$REPORT_CLIENTS" report.sql &
PID_REPORT=$!

FAILED=0

wait "$PID_WRITE" || FAILED=1
wait "$PID_READ" || FAILED=1
wait "$PID_REPORT" || FAILED=1

if (( FAILED != 0 )); then
  echo "ERROR: One or more benchmarks failed"
  for f in "$WORKDIR"/*.log; do
    echo "=== $f"
    cat "$f"
  done
  exit 1
fi

# ---------- Results ----------
echo
echo "======================================"
echo " Benchmark Results"
echo "======================================"

TOTAL_TPS=0

for name in write read report; do
  LOG="$WORKDIR/$name.log"

  echo
  echo "=== ${name^^}"
  cat "$LOG"

  TPS=$(awk '/tps =/ {
    sub(/^.*tps = /, "")
    print $1
    exit
  }' "$LOG")

  TPS=${TPS:-0}
  TOTAL_TPS=$(awk -v a="$TOTAL_TPS" -v b="$TPS" \
    'BEGIN {printf "%.2f", a+b}')
done

echo
echo "======================================"
echo "Total TPS: $TOTAL_TPS"
echo "======================================"

# ---------- Database activity ----------
echo
echo "=== Database Activity"

show_stats() {
  local name=$1
  shift

  echo
  echo "-- $name"

  psql "$@" -P pager=off -c "
    SELECT
      xact_commit,
      tup_returned,
      tup_fetched,
      tup_inserted,
      tup_updated,
      blks_read,
      blks_hit
    FROM pg_stat_database
    WHERE datname = '$PGDATABASE';
  "
}

show_stats "PRIMARY" "${PRIMARY[@]}"

if [[ "$REPLICATION" == "true" ]]; then
  show_stats "REPLICA" "${REPLICA[@]}"
fi

echo
echo "Benchmark completed."

