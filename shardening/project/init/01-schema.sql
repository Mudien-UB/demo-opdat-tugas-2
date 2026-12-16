-- Runs on every shard: same structure, each shard stores only its own slice of the data.
-- Foreign keys are omitted on purpose (products lives on the router, not on the shards).
-- Note: UNIQUE(email) is enforced per shard only, not globally.

CREATE TABLE public.users (
    id    bigint NOT NULL,
    name  character varying(100) NOT NULL,
    email character varying(150) NOT NULL,
    city  character varying(50) NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id),
    CONSTRAINT users_email_key UNIQUE (email)
);

CREATE TABLE public.transactions (
    id               bigint NOT NULL,
    user_id          bigint NOT NULL,
    product_id       bigint NOT NULL,
    quantity         integer NOT NULL,
    total_amount     numeric(14,2) NOT NULL,
    transaction_date date NOT NULL,
    status           character varying(20) NOT NULL,
    CONSTRAINT transactions_pkey PRIMARY KEY (id),
    CONSTRAINT transactions_quantity_check CHECK (quantity > 0)
);

CREATE INDEX idx_trx_date    ON public.transactions USING btree (transaction_date);
CREATE INDEX idx_trx_product ON public.transactions USING btree (product_id);
CREATE INDEX idx_trx_status  ON public.transactions USING btree (status);
CREATE INDEX idx_trx_user    ON public.transactions USING btree (user_id);
