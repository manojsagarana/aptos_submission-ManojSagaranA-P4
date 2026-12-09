# Delivery platform architecture

## Required guarantees

- At-least-once delivery. A remote success is acknowledged only after the
  response is received. A worker crash before acknowledgement may duplicate a
  request, but the delivery ID remains unchanged.
- Per `(endpoint, partition_key)` ordering. The next sequence is not leased until
  the current sequence succeeds or the key is moved to the ordered DLQ.
- Parallelism across keys, endpoints, and tenants.
- Fairness across tenants using weighted deficit round-robin, with a bounded
  per-tenant quantum and metrics for scheduler wait time.

## Assumptions and scope

Events are accepted from trusted internal producers, and each producer supplies
one stable partition key such as an order ID. Partners may retry safely when
they use the stable delivery ID for deduplication. PostgreSQL is available for
the durable deployment; the in-memory store exists only for local development
and deterministic tests. The platform owns delivery state and signing keys,
but not partner business semantics or tenant authentication.

## Target production topology

```text
ingest API -> PostgreSQL events/outbox -> tenant ready queues -> workers
                                      \-> subscription fanout
workers -> endpoint limiter + breaker -> HTTP partner
       \-> attempts / ordered DLQ / metrics
```

PostgreSQL is the source of truth. Redis (or a broker with equivalent leasing)
is an acceleration layer for ready-key notifications, never the only copy of an
event. The repository implementation is in `internal/storage/postgres.go`, and
the schema is in `migrations/001_initial.sql`. A worker claims a key with a
lease and renews it while delivering. The claim is released only after success,
retry scheduling, or ordered DLQ movement.

### Storage model

- `events`: immutable event payload, tenant, partition key, tenant sequence,
  creation time, and event ID.
- `subscriptions`: tenant-to-endpoint relation and endpoint configuration.
- `deliveries`: one row per event/subscription, status, attempt count, next try,
  and last error. A unique `(event_id, endpoint_id)` constraint makes fanout
  idempotent.
- `endpoint_rate_limits`: one durable token bucket per endpoint, shared by all
  worker replicas.
- `key_leases`: endpoint/key ownership, lease expiry, and fencing token.
- `dlq_entries`: ordered copy of the blocked suffix with the original sequence.
- `signing_keys`: active/previous key windows; both active keys are emitted.

The durable worker transaction is: claim the key with a fencing token, read its
head delivery, perform HTTP, and transactionally record success or the next
retry. If the process dies after HTTP and before commit, the same delivery ID is
sent again; this is the documented at-least-once boundary.

The SQL runtime also runs a bounded fanout reconciliation sweep. It materializes
missing `(event, subscription)` delivery rows from the committed `events` and
`subscriptions` tables, so a crash or transient error between API acceptance
and immediate fanout cannot permanently lose a delivery.

## Scheduling

Each tenant owns a logical ready queue of endpoint/key work. The scheduler keeps
one cursor and deficit counter per tenant. A tenant can spend deficit only on
work it can currently run (not rate-limited, circuit-open, or already leased).
Weights add quantum per round, so a weight-3 tenant receives approximately three
times the service of a weight-1 tenant under sustained load. Idle tenants do not
accumulate unbounded priority, preventing a burst from starving active tenants.

The key-level gate is checked before leasing. A blocked key is removed from the
ready set until its retry time; other keys from the same tenant remain eligible.

## Failure controls

- Exponential backoff with full jitter, capped by policy.
- `Retry-After` takes precedence for 429 responses and applies only to the
  endpoint that returned it.
- Endpoint token bucket limits requests and records wait time.
- Endpoint registration stores its own token rate and burst. In PostgreSQL mode
  the bucket state is transactionally shared by all workers, so adding replicas
  does not multiply an endpoint's allowed request rate. The in-memory reference
  store shares the same bucket across workers using that store.
- Circuit breaker is endpoint-scoped: closed -> open after the configured
  consecutive/windowed failure threshold -> half-open after cooldown -> closed
  after a successful probe.
- After N attempts, the failed head and every later event for that key move to an
  ordered DLQ transactionally. Replay creates the same ordered work in sequence;
  it never bypasses the failed head.

## Graceful rollout

SIGTERM marks the worker draining. It stops claiming new keys, renews existing
leases, waits for in-flight calls until the shutdown deadline, then releases any
unacknowledged leases. The replacement worker uses the fencing token and starts
from the committed head. Readiness goes false before drain begins.

## Observability

Every event and attempt carries tenant, endpoint, partition key, event ID,
delivery ID, sequence, attempt, scheduler weight, lease owner, and status.

The tenant dashboard must expose: accepted rate, ready depth, blocked-key count,
oldest event age, scheduler wait p50/p95, endpoint latency, 429s, breaker state,
retry/DLQ counts, and in-flight leases. This directly answers “Why is tenant B
slow right now?” by separating backlog, fair-scheduler wait, endpoint limiting,
remote latency, retries, and blocked keys.

## Delivery phases

1. Core domain, test vectors, and local HTTP API.
2. PostgreSQL schema/repository and durable fanout.
3. Worker leasing, HTTP transport, retries, rate limiting, and breakers.
4. DLQ replay, key rotation, metrics/dashboard, and load tests.
5. Container image, CI tests/scans, and rolling-deploy verification.

The executable's local mode uses the same worker state machine against the
fenced `MemoryStore`; this keeps ordering, DLQ, retry, and rollout tests fast.
Production wiring replaces it with the SQL adapter and keeps the delivery ID
and lease protocol unchanged.

## Intentionally left out

There is no custom frontend, user login, tenant self-service portal, or broker
cluster in this submission. The HTTP metrics endpoint and Grafana dashboard
definition provide the required operational view without adding product UI.
PostgreSQL remains the source of truth; a broker or Redis notification layer
can be added later as an acceleration layer without changing correctness.
