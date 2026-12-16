#!/usr/bin/env bash
# Quick checks to show that sharding works (run after `docker compose up -d` finished init).
# Rule: even id/user_id -> shard-1, odd id/user_id -> shard-2.
R="docker exec -i demo-shard-router psql -U postgres -d data_ecommerce"
S1="docker exec -i demo-shard-1 psql -U postgres -d data_ecommerce"
S2="docker exec -i demo-shard-2 psql -U postgres -d data_ecommerce"

echo "== Rows per shard, as seen from the router =="
$R -c "SELECT tableoid::regclass AS shard, count(*) FROM transactions GROUP BY 1 ORDER BY 1;"

echo "== Rows directly on each shard (and which user_id parity it holds) =="
$S1 -c "SELECT 'shard-1' AS node, count(*) AS rows, min(user_id % 2) AS min_parity, max(user_id % 2) AS max_parity FROM transactions;"
$S2 -c "SELECT 'shard-2' AS node, count(*) AS rows, min(user_id % 2) AS min_parity, max(user_id % 2) AS max_parity FROM transactions;"

echo "== Shard pruning: filter with the shard expression touches ONE shard =="
$R -c "EXPLAIN (COSTS OFF) SELECT * FROM transactions WHERE user_id = 42 AND user_id % 2 = 0;"

echo "== Co-located join: should be pushed down to each shard =="
$R -c "EXPLAIN (COSTS OFF) SELECT u.city, sum(t.total_amount) FROM users u JOIN transactions t ON t.user_id = u.id AND t.user_id % 2 = u.id % 2 GROUP BY u.city;"
