"use strict";

const fs = require("fs");
const path = require("path");
const { Pool, Client } = require("pg");

// ============================================================
// Configuration
// ============================================================
const env = (key, fallback) => process.env[key] ?? fallback;

const CONFIG = {
  replication: env("REPLICATION", "false") === "true",
  durationSec: Number(env("DURATION", 60)),
  warmupSec: Number(env("WARMUP", 10)),
  clients: {
    write: Number(env("WRITE_CLIENTS", 4)),
    read: Number(env("READ_CLIENTS", 16)),
    report: Number(env("REPORT_CLIENTS", 8)),
  },
  maxRetries: Number(env("MAX_RETRIES", 3)),
  retryDelayMs: Number(env("RETRY_DELAY_MS", 100)),
  lagSampleMs: Number(env("LAG_SAMPLE_MS", 1000)),
  outputDir: env("OUTPUT_DIR", ""), // if set, results are saved as JSON here
  primaryPort: Number(env("PRIMARY_PORT", 5441)),
  replicaPort: Number(env("REPLICA_PORT", 5442)),
  db: {
    host: env("PGHOST", "localhost"),
    user: env("PGUSER", "postgres"),
    password: env("PGPASSWORD", "postgres"),
    database: env("PGDATABASE", "data_ecommerce"),
  },
};

const TYPES = ["write", "read", "report"];
const totalClients = TYPES.reduce((sum, t) => sum + CONFIG.clients[t], 0);

// ============================================================
// Connection pools
// ============================================================
const primary = new Pool({
  ...CONFIG.db,
  port: CONFIG.primaryPort,
  max: totalClients,
});
const replica = CONFIG.replication
  ? new Pool({ ...CONFIG.db, port: CONFIG.replicaPort, max: totalClients })
  : null;

// Idle clients can emit errors (e.g. server restart); don't crash the run
for (const pool of [primary, replica]) {
  pool?.on("error", (err) => console.error("Pool error:", err.message));
}

// Writes always go to the primary; reads go to the replica only when enabled
const writePool = primary;
const readPool = replica ?? primary;

// ============================================================
// Helpers
// ============================================================
const randInt = (min, max) => Math.floor(Math.random() * (max - min + 1)) + min;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nowMs = () => Number(process.hrtime.bigint()) / 1e6;

// ============================================================
// Workload definitions
// ============================================================
const WORKLOAD = {
  write: {
    pool: writePool,
    sql: "UPDATE transactions SET quantity = quantity WHERE id = $1",
    params: (b) => [randInt(b.minTrx, b.maxTrx)],
  },
  read: {
    pool: readPool,
    sql: `SELECT t.id, t.transaction_date, t.total_amount, p.name
          FROM transactions t
          JOIN products p ON p.id = t.product_id
          WHERE t.user_id = $1
          ORDER BY t.transaction_date DESC
          LIMIT 20`,
    params: (b) => [randInt(b.minUser, b.maxUser)],
  },
  report: {
    pool: readPool,
    sql: `SELECT p.category, count(*) AS total_trx, sum(t.total_amount) AS revenue
          FROM transactions t
          JOIN products p ON p.id = t.product_id
          WHERE t.status <> 'cancelled'
          GROUP BY p.category`,
    params: () => [],
  },
};

// ============================================================
// Stats
// ============================================================
function createStats() {
  const stats = {};
  for (const type of TYPES) {
    stats[type] = {
      count: 0,
      retries: 0,
      failed: 0,
      latencies: [],
      errors: new Map(), // error message -> occurrences
    };
  }
  return stats;
}

function recordError(stat, err) {
  const key = err.message.split("\n")[0].slice(0, 120);
  stat.errors.set(key, (stat.errors.get(key) ?? 0) + 1);
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

function summarize(type, stat, elapsedSec) {
  const sorted = [...stat.latencies].sort((a, b) => a - b);
  const avg = sorted.reduce((a, b) => a + b, 0) / (sorted.length || 1);
  return {
    type,
    queries: stat.count,
    retries: stat.retries,
    failed: stat.failed,
    tps: +(stat.count / elapsedSec).toFixed(1),
    "avg (ms)": +avg.toFixed(2),
    "p95 (ms)": +percentile(sorted, 0.95).toFixed(2),
    "p99 (ms)": +percentile(sorted, 0.99).toFixed(2),
  };
}

// ============================================================
// Worker (simulates one user)
// ============================================================
async function worker(type, deadline, bounds, stats) {
  const { pool, sql, params } = WORKLOAD[type];
  const stat = stats[type];

  while (Date.now() < deadline) {
    // Same params on every retry, like reloading the same page
    const args = params(bounds);
    const start = nowMs(); // user-perceived time starts at the first attempt
    let success = false;

    for (let attempt = 0; attempt <= CONFIG.maxRetries; attempt++) {
      try {
        await pool.query(sql, args);
        success = true;
        break;
      } catch (err) {
        recordError(stat, err);
        if (attempt < CONFIG.maxRetries) {
          stat.retries++;
          await sleep(CONFIG.retryDelayMs); // user reloads after a short pause
        }
      }
    }

    if (success) {
      stat.count++;
      stat.latencies.push(nowMs() - start); // includes failed attempts and delays
    } else {
      stat.failed++; // gave up after maxRetries reloads
    }
  }
}

function startWorkers(deadline, bounds, stats) {
  const workers = [];
  for (const type of TYPES) {
    for (let i = 0; i < CONFIG.clients[type]; i++) {
      workers.push(worker(type, deadline, bounds, stats));
    }
  }
  return Promise.all(workers);
}

// ============================================================
// Replication lag sampler (runs on a dedicated connection)
// ============================================================
async function sampleReplicationLag(deadline, samples) {
  const client = new Client({ ...CONFIG.db, port: CONFIG.primaryPort });
  await client.connect();
  try {
    while (Date.now() < deadline) {
      const { rows } = await client.query(`
        SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS lag_bytes,
               EXTRACT(EPOCH FROM replay_lag) * 1000             AS lag_ms
        FROM pg_stat_replication
        LIMIT 1`);
      if (rows[0]) {
        samples.bytes.push(Number(rows[0].lag_bytes));
        if (rows[0].lag_ms !== null) samples.ms.push(Number(rows[0].lag_ms));
      }
      await sleep(CONFIG.lagSampleMs);
    }
  } finally {
    await client.end();
  }
}

function summarizeLag(samples) {
  const stat = (arr) =>
    arr.length === 0
      ? { avg: 0, max: 0 }
      : {
          avg: arr.reduce((a, b) => a + b, 0) / arr.length,
          max: Math.max(...arr),
        };
  const bytes = stat(samples.bytes);
  const ms = stat(samples.ms);
  return {
    samples: samples.bytes.length,
    "avg lag (KB)": +(bytes.avg / 1024).toFixed(1),
    "max lag (KB)": +(bytes.max / 1024).toFixed(1),
    "avg lag (ms)": +ms.avg.toFixed(1),
    "max lag (ms)": +ms.max.toFixed(1),
  };
}

// ============================================================
// Pre-flight checks
// ============================================================
async function verifyReplica() {
  const { rows } = await replica.query("SELECT pg_is_in_recovery() AS standby");
  if (!rows[0].standby) {
    throw new Error(
      `Port ${CONFIG.replicaPort} is not a standby. Set up streaming replication first.`,
    );
  }

  const { rows: repl } = await primary.query(
    "SELECT application_name, state, sync_state FROM pg_stat_replication",
  );
  if (repl.length === 0) {
    throw new Error(
      "Primary reports no connected standby (pg_stat_replication is empty).",
    );
  }
  const sync = repl.map(
    (r) => `${r.application_name}:${r.state}/${r.sync_state}`,
  );
  console.log(`Standby     : ${sync.join(", ")}`);
}

async function fetchBounds() {
  const { rows } = await primary.query(`
    SELECT (SELECT min(id) FROM users)        AS "minUser",
           (SELECT max(id) FROM users)        AS "maxUser",
           (SELECT min(id) FROM transactions) AS "minTrx",
           (SELECT max(id) FROM transactions) AS "maxTrx"`);
  return Object.fromEntries(
    Object.entries(rows[0]).map(([k, v]) => [k, Number(v)]),
  );
}

// ============================================================
// Output
// ============================================================
function printConfig() {
  const {
    replication,
    clients,
    maxRetries,
    retryDelayMs,
    warmupSec,
    durationSec,
  } = CONFIG;
  console.log(`Mode        : REPLICATION=${replication}`);
  console.log(`Write target: primary :${CONFIG.primaryPort}`);
  console.log(
    `Read target : ${replication ? `replica :${CONFIG.replicaPort}` : `primary :${CONFIG.primaryPort}`}`,
  );
  console.log(
    `Clients     : write=${clients.write} read=${clients.read} report=${clients.report}`,
  );
  console.log(`Retry       : max=${maxRetries}, delay=${retryDelayMs}ms`);
  console.log(`Duration    : ${durationSec}s (warm-up ${warmupSec}s)`);
}

function printErrors(stats) {
  const rows = [];
  for (const type of TYPES) {
    for (const [message, count] of stats[type].errors) {
      rows.push({ type, count, message });
    }
  }
  if (rows.length === 0) {
    console.log("\nErrors: none");
    return;
  }
  console.log("\nErrors:");
  console.table(rows.sort((a, b) => b.count - a.count));
}

function saveResults(payload) {
  if (!CONFIG.outputDir) return;
  fs.mkdirSync(CONFIG.outputDir, { recursive: true });
  const file = path.join(
    CONFIG.outputDir,
    `bench-${CONFIG.replication ? "on" : "off"}.json`,
  );
  fs.writeFileSync(file, JSON.stringify(payload, null, 2));
  console.log(`\nResults saved to ${file}`);
}

// ============================================================
// Main
// ============================================================
async function main() {
  printConfig();

  if (CONFIG.replication) await verifyReplica();
  const bounds = await fetchBounds();

  // Warm-up: fill caches, results are discarded
  if (CONFIG.warmupSec > 0) {
    console.log("\nWarming up...");
    const warmupDeadline = Date.now() + CONFIG.warmupSec * 1000;
    await startWorkers(warmupDeadline, bounds, createStats());
  }

  // Measured run
  console.log("Running benchmark...\n");
  const stats = createStats();
  const lagSamples = { bytes: [], ms: [] };
  const startedAt = Date.now();
  const deadline = startedAt + CONFIG.durationSec * 1000;

  const tasks = [startWorkers(deadline, bounds, stats)];
  if (CONFIG.replication)
    tasks.push(sampleReplicationLag(deadline, lagSamples));
  await Promise.all(tasks);

  const elapsedSec = (Date.now() - startedAt) / 1000;
  const results = TYPES.map((type) => summarize(type, stats[type], elapsedSec));
  const totalQueries = results.reduce((sum, r) => sum + r.queries, 0);
  const totalTps = +(totalQueries / elapsedSec).toFixed(1);

  console.table(results);
  console.log(`Total TPS: ${totalTps}`);

  printErrors(stats);

  let lag = null;
  if (CONFIG.replication) {
    lag = summarizeLag(lagSamples);
    console.log("\nReplication lag:");
    console.table([lag]);
  }

  saveResults({
    config: { ...CONFIG, db: { ...CONFIG.db, password: undefined } },
    elapsedSec,
    results,
    totalTps,
    lag,
  });
}

async function shutdown() {
  await Promise.allSettled([primary.end(), replica?.end()]);
}

main()
  .catch((err) => {
    console.error("Benchmark failed:", err.message);
    process.exitCode = 1;
  })
  .finally(shutdown);
