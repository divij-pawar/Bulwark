-- Read model and checkpoints. Amounts are fixed-point integers scaled by 1e8.

CREATE TABLE IF NOT EXISTS schema_migrations (
    version    int PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

-- Last account.events offset applied per consumer and partition. Written in
-- the same transaction as the state it describes.
CREATE TABLE checkpoints (
    consumer  text   NOT NULL,
    partition int    NOT NULL,
    "offset"  bigint NOT NULL,
    PRIMARY KEY (consumer, partition)
);

CREATE TABLE accounts (
    account_id text PRIMARY KEY,
    partition  int         NOT NULL,
    "offset"   bigint      NOT NULL,
    balance    bigint      NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX accounts_partition_idx ON accounts (partition);

CREATE TABLE positions (
    account_id text   NOT NULL REFERENCES accounts (account_id) ON DELETE CASCADE,
    symbol     text   NOT NULL,
    qty        bigint NOT NULL,
    avg_price  bigint NOT NULL,
    realized   bigint NOT NULL,
    PRIMARY KEY (account_id, symbol)
);

CREATE TABLE fills (
    fill_id     text PRIMARY KEY,
    order_id    text        NOT NULL,
    account_id  text        NOT NULL,
    symbol      text        NOT NULL,
    side        smallint    NOT NULL,
    qty         bigint      NOT NULL,
    price       bigint      NOT NULL,
    fee         bigint      NOT NULL,
    liquidation boolean     NOT NULL,
    exec_ts     timestamptz NOT NULL,
    partition   int         NOT NULL,
    "offset"    bigint      NOT NULL
);
CREATE INDEX fills_account_ts_idx ON fills (account_id, exec_ts DESC);

CREATE TABLE breaches (
    breach_id   text PRIMARY KEY,
    account_id  text        NOT NULL,
    type        text        NOT NULL,
    severity    text        NOT NULL,
    symbol      text        NOT NULL DEFAULT '',
    value       bigint      NOT NULL,
    limit_value bigint      NOT NULL,
    opened_at   timestamptz NOT NULL,
    cleared_at  timestamptz
);
CREATE INDEX breaches_account_idx ON breaches (account_id, opened_at DESC);
CREATE INDEX breaches_open_idx ON breaches (account_id) WHERE cleared_at IS NULL;

CREATE TABLE sagas (
    saga_id     text PRIMARY KEY,
    account_id  text        NOT NULL,
    partition   int         NOT NULL,
    state       text        NOT NULL,
    attempt     int         NOT NULL,
    open_orders text[]      NOT NULL,
    deadline    timestamptz NOT NULL,
    started_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL,
    detail      text        NOT NULL
);
CREATE INDEX sagas_active_idx ON sagas (partition) WHERE state IN ('started', 'orders_sent');
CREATE INDEX sagas_account_idx ON sagas (account_id, started_at DESC);

-- Transactional outbox. partition >= 0: owned by the engine worker holding
-- that account.events partition. partition = -1: owned by the admin relay.
CREATE TABLE outbox (
    id         bigserial PRIMARY KEY,
    partition  int         NOT NULL,
    topic      text        NOT NULL,
    key        text        NOT NULL,
    payload    bytea       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    claimed_at timestamptz
);
CREATE INDEX outbox_partition_idx ON outbox (partition, id);

-- Latest value of each control setting, mirrored from what admin publishes.
CREATE TABLE control_state (
    key        text PRIMARY KEY,
    value      jsonb       NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE audit_log (
    id      bigserial PRIMARY KEY,
    at      timestamptz NOT NULL DEFAULT now(),
    actor   text        NOT NULL,
    action  text        NOT NULL,
    target  text        NOT NULL,
    details jsonb
);

CREATE TABLE dlq (
    id          bigserial PRIMARY KEY,
    topic       text        NOT NULL,
    partition   int         NOT NULL,
    "offset"    bigint      NOT NULL,
    key         text        NOT NULL,
    value       bytea       NOT NULL,
    error       text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    redriven_at timestamptz,
    UNIQUE (topic, partition, "offset")
);
