const { Pool } = require("pg");

// ---------- Config ----------
const REPLICATION = (process.env.REPLICATION ?? "false") === "true";
const DURATION_SEC = Number(process.env.DURATION ?? 60);
const WRITE_CLIENTS = Number(process.env.WRITE_CLIENTS ?? 4);
const READ_CLIENTS = Number(process.env.READ_CLIENTS ?? 16);
const REPORT_CLIENTS = Number(process.env.REPORT_CLIENTS ?? 8);
const MAX_RETRIES = Number(process.env.MAX_RETRIES ?? 3);
const RETRY_DELAY_MS = Number(process.env.RETRY_DELAY_MS ?? 100); // pause before "reload"

const baseConfig = {
  host: process.env.PGHOST ?? "localhost",
  user: process.env.PGUSER ?? "postgres",
  password: process.env.PGPASSWORD ?? "postgres",
  database: process.env.PGDATABASE ?? "data_ecommerce",
};

const totalClients = WRITE_CLIENTS + READ_CLIENTS + REPORT_CLIENTS;

// ---------- Connection pools ----------
const primary = new Pool({ ...baseConfig, port: 5441, max: totalClients });
const replica = REPLICATION
  ? new Pool({ ...baseConfig, port: 5442, max: totalClients })
  : null;

// Routing: writes always go to primary, reads go to replica only if enabled
const writePool = primary;
const readPool = replica ?? primary;

// ---------- Helpers ----------
const randInt = (min, max) => Math.floor(Math.random() * (max - min + 1)) + min;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// ---------- Queries ----------
const QUERIES = {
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

// ---------- Stats ----------
const emptyStat = () => ({ count: 0, retries: 0, failed: 0, latencies: [] });
const stats = {
  write: emptyStat(),
  read: emptyStat(),
  report: emptyStat(),
};

// ---------- Worker (simulated user) ----------
async function worker(type, deadline, bounds) {
  const q = QUERIES[type];
  while (Date.now() < deadline) {
    const params = q.params(bounds); // same params on every retry, like reloading the same page
    const start = process.hrtime.bigint(); // user-perceived time starts at the first attempt
    let attempt = 0;
    let success = false;

    while (attempt <= MAX_RETRIES) {
      try {
        await q.pool.query(q.sql, params);
        success = true;
        break;
      } catch (err) {
        attempt++;
        if (attempt <= MAX_RETRIES) {
          stats[type].retries++;
          await sleep(RETRY_DELAY_MS); // user reloads after a short pause
        }
      }
    }

    if (success) {
      const ms = Number(process.hrtime.bigint() - start) / 1e6;
      stats[type].count++;
      stats[type].latencies.push(ms); // includes failed attempts and delays
    } else {
      stats[type].failed++; // gave up after MAX_RETRIES reloads
    }
  }
}

// ---------- Summary ----------
function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * p))];
}

function summarize(type) {
  const s = stats[type];
  const sorted = [...s.latencies].sort((a, b) => a - b);
  const avg = sorted.reduce((a, b) => a + b, 0) / (sorted.length || 1);
  return {
    type,
    queries: s.count,
    retries: s.retries,
    failed: s.failed,
    tps: +(s.count / DURATION_SEC).toFixed(1),
    "avg (ms)": +avg.toFixed(2),
    "p95 (ms)": +percentile(sorted, 0.95).toFixed(2),
  };
}

// ---------- Main ----------
async function main() {
  console.log(`Mode        : REPLICATION=${REPLICATION}`);
  console.log(`Write target: primary :5441`);
  console.log(
    `Read target : ${REPLICATION ? "replica :5442" : "primary :5441"}`,
  );
  console.log(
    `Clients     : write=${WRITE_CLIENTS} read=${READ_CLIENTS} report=${REPORT_CLIENTS}`,
  );
  console.log(`Retry       : max=${MAX_RETRIES}, delay=${RETRY_DELAY_MS}ms`);
  console.log(`Duration    : ${DURATION_SEC}s\n`);

  // Guard: make sure the replica really is a standby
  if (REPLICATION) {
    const { rows } = await replica.query(
      "SELECT pg_is_in_recovery() AS standby",
    );
    if (!rows[0].standby) {
      throw new Error(
        "Port 5442 is not a standby. Set up streaming replication first.",
      );
    }
  }

  // ID ranges for random access
  const { rows } = await primary.query(`
    SELECT (SELECT min(id) FROM users) AS "minUser",
           (SELECT max(id) FROM users) AS "maxUser",
           (SELECT min(id) FROM transactions) AS "minTrx",
           (SELECT max(id) FROM transactions) AS "maxTrx"`);
  const bounds = Object.fromEntries(
    Object.entries(rows[0]).map(([k, v]) => [k, Number(v)]),
  );

  const deadline = Date.now() + DURATION_SEC * 1000;
  const workers = [];
  for (let i = 0; i < WRITE_CLIENTS; i++)
    workers.push(worker("write", deadline, bounds));
  for (let i = 0; i < READ_CLIENTS; i++)
    workers.push(worker("read", deadline, bounds));
  for (let i = 0; i < REPORT_CLIENTS; i++)
    workers.push(worker("report", deadline, bounds));

  await Promise.all(workers);

  const result = ["write", "read", "report"].map(summarize);
  console.table(result);
  const total = result.reduce((sum, r) => sum + r.queries, 0);
  console.log(`Total TPS: ${(total / DURATION_SEC).toFixed(1)}`);

  await primary.end();
  if (replica) await replica.end();
}

main().catch((err) => {
  console.error("Benchmark failed:", err.message);
  process.exit(1);
});
