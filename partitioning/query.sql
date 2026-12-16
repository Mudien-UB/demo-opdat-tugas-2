
-- ============================================================
-- POSTGRESQL PARTITIONING DEMO
-- Database : data_ecommerce
-- Strategy : RANGE PARTITIONING (MONTHLY)
-- Source   : transactions
-- Target   : transactions_partition_demo
-- ============================================================


-- ============================================================
-- 1. CREATE TEMPORARY DEMO TABLE
-- ============================================================

DROP TABLE IF EXISTS transactions_partition_demo CASCADE;

CREATE TABLE transactions_partition_demo (
    LIKE transactions INCLUDING DEFAULTS
);


-- ============================================================
-- 2. MIGRATE ORIGINAL DATA TO DEMO TABLE
-- ============================================================

INSERT INTO transactions_partition_demo (
    id,
    user_id,
    product_id,
    quantity,
    total_amount,
    transaction_date,
    status
)
SELECT
    id,
    user_id,
    product_id,
    quantity,
    total_amount,
    transaction_date,
    status
FROM transactions;


-- ============================================================
-- 3. PARTITIONING SETUP
-- ============================================================

DO $$
DECLARE
    current_month DATE := '2025-01-01';
    end_month DATE := '2027-01-01';
    next_month DATE;
    partition_name TEXT;
BEGIN

    -- 3.1 Backup migrated data

    DROP TABLE IF EXISTS transactions_partition_backup;

    CREATE TEMP TABLE transactions_partition_backup AS
    SELECT *
    FROM transactions_partition_demo;


    -- 3.2 Remove ordinary demo table

    DROP TABLE transactions_partition_demo CASCADE;


    -- 3.3 Recreate as partitioned table

    CREATE TABLE transactions_partition_demo (
        id BIGINT NOT NULL,
        user_id BIGINT NOT NULL,
        product_id BIGINT NOT NULL,
        quantity INTEGER NOT NULL CHECK (quantity > 0),
        total_amount NUMERIC(14,2) NOT NULL,
        transaction_date DATE NOT NULL,
        status VARCHAR(20) NOT NULL,

        PRIMARY KEY (id, transaction_date),

        FOREIGN KEY (user_id) REFERENCES users(id),
        FOREIGN KEY (product_id) REFERENCES products(id)
    )
    PARTITION BY RANGE (transaction_date);


    -- 3.4 Create monthly partitions using WHILE LOOP

    WHILE current_month < end_month LOOP

        next_month := (current_month + INTERVAL '1 month')::DATE;

        partition_name :=
            'transactions_demo_' || TO_CHAR(current_month, 'YYYY_MM');

        EXECUTE FORMAT(
            'CREATE TABLE %I
             PARTITION OF transactions_partition_demo
             FOR VALUES FROM (%L) TO (%L)',
            partition_name,
            current_month,
            next_month
        );

        RAISE NOTICE 'Created partition: %', partition_name;

        current_month := next_month;

    END LOOP;


    -- 3.5 Create default partition

    CREATE TABLE transactions_demo_default
    PARTITION OF transactions_partition_demo DEFAULT;


    -- 3.6 Restore data into partitions

    INSERT INTO transactions_partition_demo
    SELECT *
    FROM transactions_partition_backup;


    -- 3.7 Create indexes

    CREATE INDEX idx_trx_demo_product
    ON transactions_partition_demo (product_id);

    CREATE INDEX idx_trx_demo_status
    ON transactions_partition_demo (status);

    CREATE INDEX idx_trx_demo_user
    ON transactions_partition_demo (user_id);

    CREATE INDEX idx_trx_demo_date
    ON transactions_partition_demo (transaction_date);


    RAISE NOTICE 'Monthly partitioning setup completed successfully';

END $$;


-- ============================================================
-- 4. ANALYZE TABLES
-- ============================================================

ANALYZE transactions;
ANALYZE transactions_partition_demo;


-- ============================================================
-- 5. VERIFY DATA
-- ============================================================


-- 5.1 Compare total rows

SELECT
    'Original' AS table_name,
    COUNT(*) AS total_rows
FROM transactions

UNION ALL

SELECT
    'Partitioned',
    COUNT(*)
FROM transactions_partition_demo;


-- 5.2 Show partition distribution

SELECT
    tableoid::regclass AS partition_name,
    COUNT(*) AS total_rows,
    MIN(transaction_date) AS oldest_date,
    MAX(transaction_date) AS newest_date
FROM transactions_partition_demo
GROUP BY tableoid
ORDER BY partition_name;


-- 5.3 Show all partition sizes, including empty partitions

SELECT
    child.relname AS partition_name,
    pg_size_pretty(
        pg_total_relation_size(child.oid)
    ) AS total_size
FROM pg_inherits
JOIN pg_class parent
    ON parent.oid = pg_inherits.inhparent
JOIN pg_class child
    ON child.oid = pg_inherits.inhrelid
WHERE parent.relname = 'transactions_partition_demo'
ORDER BY child.relname;


-- ============================================================
-- 6. BENCHMARK
-- ============================================================


-- ------------------------------------------------------------
-- TEST 1: Filter transactions in January 2025
-- ------------------------------------------------------------

-- Original

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM transactions
WHERE transaction_date >= '2025-01-01'
  AND transaction_date < '2025-02-01';


-- Partitioned

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM transactions_partition_demo
WHERE transaction_date >= '2025-01-01'
  AND transaction_date < '2025-02-01';


-- ------------------------------------------------------------
-- TEST 2: Filter transactions in February 2026
-- ------------------------------------------------------------

-- Original

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM transactions
WHERE transaction_date >= '2026-02-01'
  AND transaction_date < '2026-03-01';


-- Partitioned

EXPLAIN (ANALYZE, BUFFERS)
SELECT *
FROM transactions_partition_demo
WHERE transaction_date >= '2026-02-01'
  AND transaction_date < '2026-03-01';


-- ------------------------------------------------------------
-- TEST 3: Aggregate transactions by status in March 2026
-- ------------------------------------------------------------

-- Original

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    status,
    COUNT(*) AS total_transactions,
    SUM(total_amount) AS total_revenue
FROM transactions
WHERE transaction_date >= '2026-03-01'
  AND transaction_date < '2026-04-01'
GROUP BY status;


-- Partitioned

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    status,
    COUNT(*) AS total_transactions,
    SUM(total_amount) AS total_revenue
FROM transactions_partition_demo
WHERE transaction_date >= '2026-03-01'
  AND transaction_date < '2026-04-01'
GROUP BY status;


-- ============================================================
-- END OF DEMO
-- ============================================================
