# Multi-tenant event delivery platform

This repository contains the delivery platform described in the Etsy DevOps case:
durable, signed, at-least-once event delivery with per-partition ordering and
weighted fairness across tenants.

## Implementation

The service includes a dependency-light local runtime plus a PostgreSQL
durability adapter. The correctness boundaries are explicit before adding a
broker or dashboard:

- `internal/ordering` models a per-key ordered stream and head-of-line blocking.
- `internal/scheduler` implements weighted deficit round-robin over tenant queues.
- `internal/signing` produces deterministic HMAC-SHA256 signatures and supports
  dual-signing during key rotation.
- `internal/api` exposes the ingestion and health/metrics HTTP surface.
- `internal/storage` provides fenced in-memory state for tests and PostgreSQL
  state for durable claims, acknowledgements, retries, ordered DLQ movement,
  and replay.
- `internal/worker` connects storage, fair scheduling, HTTP delivery, retries,
  shared endpoint rate limits, circuit breakers, signatures, and graceful
  draining.

The executable defaults to the in-memory store for a zero-dependency local run;
`migrations/001_initial.sql` and `internal/storage/postgres.go` provide the
durable production path. The API and worker contracts stay stable across both.

## Run

```bash
go test ./...
go run ./cmd/deliveryd
```

For the complete PostgreSQL-backed deployment, including the database and the
delivery worker, run:

```bash
docker compose up --build
```

The API is then available at `http://localhost:8080`. Stop it with
`docker compose down`; use `docker compose down -v` only when you want to
discard the local PostgreSQL volume and start with an empty database.

The local observability services are also available:

- Grafana: `http://localhost:3000` (`admin` / `admin`)
- Prometheus: `http://localhost:9090`
- The provisioned dashboard is in the `Delivery` folder.

Prometheus scrapes the service at `/metrics`, and Grafana loads the dashboard
from `deploy/grafana/tenant-delivery-dashboard.json` automatically.

The PostgreSQL integration test is enabled with `POSTGRES_TEST_URL` and expects
an empty disposable database; it applies the migration itself and verifies
concurrent sequence allocation, ordered DLQ replay, fanout reconciliation, and
the shared endpoint rate bucket. CI supplies a disposable PostgreSQL service.

The service listens on `:8080` by default. Set `HTTP_ADDR` to change it.
Set `DATABASE_URL` to use the PostgreSQL source of truth; when it is omitted,
the executable intentionally uses the fenced in-memory reference store for
local development. `docker compose up -d postgres` starts the schema-backed
database from [`migrations/001_initial.sql`](migrations/001_initial.sql).

Register a partner before publishing events:

```http
POST /v1/tenants/tenant-a/endpoints
Content-Type: application/json

{"id":"partner-a","url":"https://partner.example/events"}
```

## API

```http
POST /v1/events
Content-Type: application/json

{
  "tenant_id": "tenant-a",
  "partition_key": "order-42",
  "type": "order.paid",
  "payload": {"order_id":"order-42"}
}
```

The response contains the immutable event/delivery identity used for retries and
deduplication. Delivery is at-least-once: a successful remote response is only
acknowledged after the transport returns success, so a crash can cause a repeat
with the same delivery ID.

Clients may send an `Idempotency-Key`; retries with the same key for a tenant
return the original event ID and sequence instead of creating another event.

DLQ replay is ordered and endpoint/key scoped:

```http
POST /v1/tenants/tenant-a/endpoints/partner-a/keys/order-42/dlq/replay
```

Set `SIGNING_KEY_SECRET`, `SIGNING_KEY_ID`, `SIGNING_KEY2_SECRET`, and
`SIGNING_KEY2_ID` to configure one or two active signing keys. During rotation,
both signatures are sent in `X-Signature`.

## Known limits

- Delivery is intentionally at-least-once. A worker crash after the partner
  accepts a request but before the acknowledgement is committed can produce a
  repeat with the same delivery ID; partners should deduplicate by that ID.
- The local `go run` mode uses in-memory state and is for development and fast
  tests. PostgreSQL mode is required for durable recovery and multi-replica
  operation.
- The service exposes metrics and a Grafana dashboard definition rather than a
  custom web UI. A separate authentication and tenant-management layer is
  expected to sit in front of this internal platform.
- The included HTTP transport is synchronous per delivery; throughput is
  controlled by worker concurrency, endpoint token buckets, and tenant
  scheduling rather than an external broker.

## Design decisions

1. The partition key is the ordering boundary. A key has at most one in-flight
   event per endpoint; unrelated keys can proceed in parallel.
2. A failed key is blocked, not its tenant. The scheduler can continue leasing
   work for other keys and tenants.
3. Tenant queues are separate logical scheduling domains. The scheduler never
   scans a single global FIFO, which prevents a noisy tenant from owning the
   head of the queue.
4. Signatures are generated over the canonical delivery envelope, not an
   incidental HTTP representation. During rotation all active keys are emitted.

See [`docs/architecture.md`](docs/architecture.md) for the target production
topology and rollout plan.
