-- Runs on the router AFTER the original dump (01-data_ecommerce.sql) has been restored.
-- Sharding rule: even key -> shard1, odd key -> shard2 (LIST partitioning on key % 2).
-- Steps: connect shards -> rename restored tables -> create sharded tables
--        -> move data to the shards -> verify -> drop the original copies.
-- This file must be used as a whole (do not run only the CREATE TABLE part).

CREATE EXTENSION IF NOT EXISTS postgres_fdw;

-- 1. Register both shards
CREATE SERVER shard1 FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'shard-1', port '5432', dbname 'data_ecommerce',
             use_remote_estimate 'true', fetch_size '10000', batch_size '1000');

CREATE SERVER shard2 FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'shard-2', port '5432', dbname 'data_ecommerce',
             use_remote_estimate 'true', fetch_size '10000', batch_size '1000');

CREATE USER MAPPING FOR CURRENT_USER SERVER shard1 OPTIONS (user 'postgres', password 'postgres');
CREATE USER MAPPING FOR CURRENT_USER SERVER shard2 OPTIONS (user 'postgres', password 'postgres');

-- 2. Keep the restored tables as a temporary source (the names must be freed first)
ALTER TABLE public.users        RENAME TO users_src;
ALTER TABLE public.transactions RENAME TO transactions_src;

-- 3. users: even id -> shard1, odd id -> shard2
CREATE TABLE public.users (
    id    bigint NOT NULL,
    name  character varying(100) NOT NULL,
    email character varying(150) NOT NULL,
    city  character varying(50) NOT NULL
) PARTITION BY LIST ((id % 2));

CREATE FOREIGN TABLE public.users_shard1 PARTITION OF public.users
    FOR VALUES IN (0)
    SERVER shard1 OPTIONS (schema_name 'public', table_name 'users');

CREATE FOREIGN TABLE public.users_shard2 PARTITION OF public.users
    FOR VALUES IN (1)
    SERVER shard2 OPTIONS (schema_name 'public', table_name 'users');

-- 4. transactions: same rule on user_id, so a user's rows stay on the same shard as the user
CREATE TABLE public.transactions (
    id               bigint NOT NULL,
    user_id          bigint NOT NULL,
    product_id       bigint NOT NULL,
    quantity         integer NOT NULL,
    total_amount     numeric(14,2) NOT NULL,
    transaction_date date NOT NULL,
    status           character varying(20) NOT NULL
) PARTITION BY LIST ((user_id % 2));

CREATE FOREIGN TABLE public.transactions_shard1 PARTITION OF public.transactions
    FOR VALUES IN (0)
    SERVER shard1 OPTIONS (schema_name 'public', table_name 'transactions');

CREATE FOREIGN TABLE public.transactions_shard2 PARTITION OF public.transactions
    FOR VALUES IN (1)
    SERVER shard2 OPTIONS (schema_name 'public', table_name 'transactions');

-- 5. Move data: the router evaluates key % 2 and sends each row to the right shard
INSERT INTO public.users        SELECT id, name, email, city FROM public.users_src;
INSERT INTO public.transactions SELECT id, user_id, product_id, quantity, total_amount,
                                       transaction_date, status FROM public.transactions_src;

-- 6. Verify nothing was lost before dropping the source tables
DO $$
BEGIN
    IF (SELECT count(*) FROM public.users) <> (SELECT count(*) FROM public.users_src) THEN
        RAISE EXCEPTION 'users row count mismatch after sharding';
    END IF;
    IF (SELECT count(*) FROM public.transactions) <> (SELECT count(*) FROM public.transactions_src) THEN
        RAISE EXCEPTION 'transactions row count mismatch after sharding';
    END IF;
END $$;

DROP TABLE public.transactions_src;
DROP TABLE public.users_src;

-- 7. Let the planner push joins/aggregates down to the shards
ALTER DATABASE data_ecommerce SET enable_partitionwise_join = on;
ALTER DATABASE data_ecommerce SET enable_partitionwise_aggregate = on;

ANALYZE public.users;
ANALYZE public.transactions;
