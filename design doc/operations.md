# Operations guide

## Why is tenant B slow right now?

Start with the tenant dashboard or `GET /v1/tenants/{tenant_id}/metrics` and
separate the signals:

- `ready` high and p95 latency low: the scheduler or worker pool is the
  bottleneck. Compare tenant weights and `delivery_in_flight`.
- p95 high with retry growth: the partner is slow or returning failures. Check
  endpoint latency and HTTP status logs.
- HTTP 429s or rate-limited count high: that endpoint's token bucket is the
  bottleneck. A `Retry-After` is scoped to that endpoint.
- breaker-open count high: the partner is flapping; unrelated endpoints remain
  eligible.
- DLQ growth: a key exhausted its retry budget. The whole blocked suffix can be
  replayed with the ordered replay endpoint after the partner is repaired.

Every request log and delivery ID can be correlated with tenant, endpoint,
partition key, sequence, attempt, and lease owner. The delivery ID is stable
across retries and any crash-induced duplicate.

## Rolling deploy checklist

For a new cluster or a schema change, apply the migration bundle and wait for
the migration job before treating the worker rollout as healthy:

```bash
kubectl apply -k .
kubectl wait --for=condition=complete job/deliveryd-migrate-001 --timeout=120s
kubectl rollout status deployment/deliveryd
```

The migration job uses the same database secret as the workers. The deployment
may restart while the job is running; readiness remains false until the worker
can initialize its durable store.

1. Wait for readiness to turn false on the old worker.
2. Confirm in-flight work drains or leases expire and are taken by the new
   worker.
3. Verify no delivery IDs disappear; repeats are allowed only with the same
   delivery ID.
4. Check per-key ordering and DLQ counts before declaring the rollout healthy.
