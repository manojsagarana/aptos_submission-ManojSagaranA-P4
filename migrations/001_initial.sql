-- PostgreSQL source-of-truth schema. A broker may notify workers, but every
-- state transition needed to recover from a crash is committed here.
CREATE TABLE tenants (
    tenant_id       text PRIMARY KEY,
    weight          integer NOT NULL DEFAULT 1 CHECK (weight > 0),
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
    endpoint_id     text PRIMARY KEY,
    tenant_id       text NOT NULL REFERENCES tenants(tenant_id),
    url             text NOT NULL,
    enabled         boolean NOT NULL DEFAULT true,
    rate_per_second double precision NOT NULL DEFAULT 100,
    burst           integer NOT NULL DEFAULT 20,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- The bucket is durable and endpoint-scoped so multiple worker replicas share
-- one request budget instead of enforcing an independent budget per process.
CREATE TABLE endpoint_rate_limits (
    endpoint_id      text PRIMARY KEY REFERENCES endpoints(endpoint_id) ON DELETE CASCADE,
    tokens           double precision NOT NULL,
    last_refill_at   timestamptz NOT NULL
);

CREATE TABLE endpoint_circuit_breakers (
    endpoint_id       text PRIMARY KEY REFERENCES endpoints(endpoint_id) ON DELETE CASCADE,
    state             text NOT NULL DEFAULT 'closed'
                      CHECK (state IN ('closed', 'open', 'half-open')),
    failure_count     integer NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    window_started_at timestamptz,
    opened_at         timestamptz,
    probe_owner       text,
    probe_expires_at  timestamptz
);

CREATE TABLE signing_keys (
    key_id          text PRIMARY KEY,
    secret          bytea NOT NULL,
    valid_from      timestamptz NOT NULL,
    valid_until     timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
    event_id        text PRIMARY KEY,
    tenant_id       text NOT NULL REFERENCES tenants(tenant_id),
    partition_key   text NOT NULL,
    sequence_no     bigint NOT NULL,
    event_type      text NOT NULL,
    payload         jsonb NOT NULL,
    idempotency_key text,
    accepted_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, partition_key, sequence_no),
    UNIQUE (tenant_id, idempotency_key)
);

CREATE TABLE subscriptions (
    tenant_id       text NOT NULL REFERENCES tenants(tenant_id),
    endpoint_id     text NOT NULL REFERENCES endpoints(endpoint_id),
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, endpoint_id)
);

CREATE TABLE deliveries (
    delivery_id     text PRIMARY KEY,
    event_id        text NOT NULL REFERENCES events(event_id),
    endpoint_id     text NOT NULL REFERENCES endpoints(endpoint_id),
    tenant_id       text NOT NULL,
    partition_key   text NOT NULL,
    sequence_no     bigint NOT NULL,
    status          text NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'leased', 'delivered', 'dlq')),
    attempts        integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text,
    lease_owner     text,
    lease_token     bigint,
    lease_expires_at timestamptz,
    delivered_at    timestamptz,
    UNIQUE (event_id, endpoint_id)
);

CREATE INDEX deliveries_ready_idx
    ON deliveries (tenant_id, next_attempt_at)
    WHERE status = 'pending';
CREATE INDEX deliveries_key_idx
    ON deliveries (endpoint_id, tenant_id, partition_key, sequence_no);

CREATE TABLE key_leases (
    endpoint_id     text NOT NULL,
    tenant_id       text NOT NULL,
    partition_key   text NOT NULL,
    lease_owner     text NOT NULL,
    fence_token     bigint NOT NULL,
    expires_at      timestamptz NOT NULL,
    PRIMARY KEY (endpoint_id, tenant_id, partition_key)
);

CREATE TABLE dlq_entries (
    dlq_id          bigserial PRIMARY KEY,
    delivery_id     text NOT NULL REFERENCES deliveries(delivery_id),
    endpoint_id     text NOT NULL,
    tenant_id       text NOT NULL,
    partition_key   text NOT NULL,
    sequence_no     bigint NOT NULL,
    reason          text NOT NULL,
    moved_at        timestamptz NOT NULL DEFAULT now(),
    replayed_at     timestamptz,
    UNIQUE (endpoint_id, tenant_id, partition_key, sequence_no)
);

CREATE INDEX dlq_order_idx
    ON dlq_entries (endpoint_id, tenant_id, partition_key, sequence_no)
    WHERE replayed_at IS NULL;

-- The worker's critical claim query must select only the head of each
-- endpoint/key stream, use SKIP LOCKED for worker parallelism, and reject a
-- head whose predecessor is not delivered or present in the ordered DLQ.
-- Application code should run the following shape inside a transaction:
--
--   SELECT d.delivery_id
--   FROM deliveries d
--   WHERE d.status = 'pending' AND d.next_attempt_at <= now()
--     AND NOT EXISTS (
--       SELECT 1 FROM deliveries p
--       WHERE p.endpoint_id = d.endpoint_id
--         AND p.tenant_id = d.tenant_id
--         AND p.partition_key = d.partition_key
--         AND p.sequence_no < d.sequence_no
--         AND p.status NOT IN ('delivered', 'dlq')
--     )
--   FOR UPDATE SKIP LOCKED;
