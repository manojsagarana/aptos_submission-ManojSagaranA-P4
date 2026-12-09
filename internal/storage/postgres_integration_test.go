package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// The test is opt-in because the normal unit suite must remain dependency-free.
// CI enables POSTGRES_TEST_URL against its disposable PostgreSQL service.
func TestPostgresStoreIntegration(t *testing.T) {
	connectionString := os.Getenv("POSTGRES_TEST_URL")
	if connectionString == "" {
		t.Skip("POSTGRES_TEST_URL is not set")
	}

	db, err := sql.Open("pgx", connectionString)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	applySchema(t, ctx, db)
	store, err := NewSQLStore(db)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("serializes concurrent sequence allocation", func(t *testing.T) {
		const total = 24
		sequences := make(chan int64, total)
		errors := make(chan error, total)
		var group sync.WaitGroup
		for i := 0; i < total; i++ {
			group.Add(1)
			go func(index int) {
				defer group.Done()
				event, err := store.AppendWithContext(ctx, "tenant-concurrent", "order-1", "updated", []byte(`{"ok":true}`), fmt.Sprintf("event-%d", index), "")
				if err != nil {
					errors <- err
					return
				}
				sequences <- event.Sequence
			}(i)
		}
		group.Wait()
		close(sequences)
		close(errors)
		for err := range errors {
			t.Fatal(err)
		}
		got := make([]int64, 0, total)
		for sequence := range sequences {
			got = append(got, sequence)
		}
		sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
		if len(got) != total {
			t.Fatalf("stored %d events, want %d", len(got), total)
		}
		for index, sequence := range got {
			if sequence != int64(index+1) {
				t.Fatalf("sequence at index %d = %d, want %d", index, sequence, index+1)
			}
		}
	})

	firstIdempotent, err := store.AppendWithContext(ctx, "tenant-idempotent", "order-1", "paid", []byte(`{"ok":true}`), "idempotent-1", "request-1")
	if err != nil {
		t.Fatal(err)
	}
	secondIdempotent, err := store.AppendWithContext(ctx, "tenant-idempotent", "order-1", "paid", []byte(`{"ok":true}`), "idempotent-2", "request-1")
	if err != nil {
		t.Fatal(err)
	}
	if secondIdempotent.ID != firstIdempotent.ID || secondIdempotent.Sequence != firstIdempotent.Sequence {
		t.Fatalf("idempotency returned %#v after %#v", secondIdempotent, firstIdempotent)
	}

	const concurrentIdempotencyRequests = 8
	idempotentEvents := make(chan delivery.Event, concurrentIdempotencyRequests)
	idempotentErrors := make(chan error, concurrentIdempotencyRequests)
	var idempotencyGroup sync.WaitGroup
	for index := 0; index < concurrentIdempotencyRequests; index++ {
		idempotencyGroup.Add(1)
		go func(index int) {
			defer idempotencyGroup.Done()
			event, err := store.AppendWithContext(ctx, "tenant-concurrent-idempotent", "order-1", "updated", []byte(`{"ok":true}`), fmt.Sprintf("concurrent-idempotent-%d", index), "same-request")
			if err != nil {
				idempotentErrors <- err
				return
			}
			idempotentEvents <- event
		}(index)
	}
	idempotencyGroup.Wait()
	close(idempotentEvents)
	close(idempotentErrors)
	for err := range idempotentErrors {
		t.Fatal(err)
	}
	var concurrentFirst delivery.Event
	for event := range idempotentEvents {
		if concurrentFirst.ID == "" {
			concurrentFirst = event
			continue
		}
		if event.ID != concurrentFirst.ID || event.Sequence != concurrentFirst.Sequence {
			t.Fatalf("concurrent idempotency returned %#v after %#v", event, concurrentFirst)
		}
	}
	if concurrentFirst.ID == "" || concurrentFirst.Sequence != 1 {
		t.Fatalf("unexpected concurrent idempotent event %#v", concurrentFirst)
	}

	endpoint := delivery.Endpoint{
		ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner",
		RatePerSecond: 1, Burst: 1,
	}
	if err := store.UpsertEndpoint(ctx, endpoint); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertEndpoint(ctx, delivery.Endpoint{ID: endpoint.ID, TenantID: "tenant-b", URL: endpoint.URL}); err == nil {
		t.Fatal("endpoint ownership changed tenants")
	}
	events := make([]delivery.Event, 0, 3)
	for index, typ := range []string{"paid", "shipped", "delivered"} {
		event, err := store.AppendWithContext(ctx, endpoint.TenantID, "order-42", typ, []byte(`{"order":"42"}`), fmt.Sprintf("order-42-%s", typ), "")
		if err != nil {
			t.Fatal(err)
		}
		if event.Sequence != int64(index+1) {
			t.Fatalf("event sequence = %d, want %d", event.Sequence, index+1)
		}
		events = append(events, event)
		if err := store.EnqueueFanout(ctx, event, []delivery.Endpoint{endpoint}); err != nil {
			t.Fatal(err)
		}
	}

	if wait, allowed, err := store.AllowEndpoint(ctx, endpoint.ID, time.Now().UTC()); err != nil || !allowed {
		t.Fatalf("first durable token = wait %s allowed %v err %v", wait, allowed, err)
	}
	if wait, allowed, err := store.AllowEndpoint(ctx, endpoint.ID, time.Now().UTC()); err != nil || allowed || wait <= 0 {
		t.Fatalf("second durable token = wait %s allowed %v err %v", wait, allowed, err)
	}

	circuitConfig := breaker.Config{FailureThreshold: 2, FailureWindow: 10 * time.Second, OpenFor: 30 * time.Second}
	circuitNow := time.Now().UTC()
	if state, err := store.AllowEndpointCircuit(ctx, endpoint.ID, "worker-1", circuitNow, circuitConfig); err != nil || state != breaker.Closed {
		t.Fatalf("initial durable circuit = %s, err %v", state, err)
	}
	if state, err := store.FailureEndpointCircuit(ctx, endpoint.ID, "worker-1", circuitNow, circuitConfig); err != nil || state != breaker.Closed {
		t.Fatalf("first durable circuit failure = %s, err %v", state, err)
	}
	if state, err := store.FailureEndpointCircuit(ctx, endpoint.ID, "worker-2", circuitNow, circuitConfig); err != nil || state != breaker.Open {
		t.Fatalf("second durable circuit failure = %s, err %v", state, err)
	}
	if state, err := store.AllowEndpointCircuit(ctx, endpoint.ID, "worker-2", circuitNow, circuitConfig); !errors.Is(err, breaker.ErrOpen) || state != breaker.Open {
		t.Fatalf("open durable circuit = %s, err %v", state, err)
	}
	if state, err := store.AllowEndpointCircuit(ctx, endpoint.ID, "worker-2", circuitNow.Add(31*time.Second), circuitConfig); err != nil || state != breaker.HalfOpen {
		t.Fatalf("half-open durable circuit = %s, err %v", state, err)
	}
	if state, err := store.SuccessEndpointCircuit(ctx, endpoint.ID, "worker-2", circuitNow.Add(31*time.Second)); err != nil || state != breaker.Closed {
		t.Fatalf("closed durable circuit = %s, err %v", state, err)
	}

	ready, err := store.Ready(ctx, time.Now().UTC(), 100)
	if err != nil {
		t.Fatal(err)
	}
	first := findCandidate(t, ready, endpoint.ID, endpoint.TenantID, "order-42", 1)
	lease, err := store.Claim(ctx, first, "integration-lease", time.Now().UTC(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	lease, err = store.MarkAttempt(ctx, lease)
	if err != nil || lease.Candidate.Delivery.Attempt != 1 {
		t.Fatalf("mark attempt = %#v, err %v", lease, err)
	}
	if err := store.MoveToDLQ(ctx, lease, "integration failure", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if ready, err := store.Ready(ctx, time.Now().UTC(), 100); err != nil || hasKey(ready, endpoint.ID, endpoint.TenantID, "order-42") {
		t.Fatalf("DLQ key remained ready: %v %#v", err, ready)
	}
	state, err := store.TenantState(ctx, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if state[endpoint.TenantID].Ready != 0 || state[endpoint.TenantID].Blocked != 1 {
		t.Fatalf("DLQ tenant state = %#v", state[endpoint.TenantID])
	}
	count, err := store.Replay(ctx, endpoint.ID, endpoint.TenantID, "order-42", time.Now().UTC())
	if err != nil || count != 3 {
		t.Fatalf("replay count = %d, err %v", count, err)
	}
	for sequence := int64(1); sequence <= 3; sequence++ {
		ready, err := store.Ready(ctx, time.Now().UTC(), 100)
		if err != nil {
			t.Fatal(err)
		}
		candidate := findCandidate(t, ready, endpoint.ID, endpoint.TenantID, "order-42", sequence)
		lease, err := store.Claim(ctx, candidate, fmt.Sprintf("replay-%d", sequence), time.Now().UTC(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Ack(ctx, lease, time.Now().UTC()); err != nil {
			t.Fatal(err)
		}
	}

	reconcileEndpoint := delivery.Endpoint{ID: "endpoint-b", TenantID: "tenant-a", URL: "http://partner-b"}
	if err := store.UpsertEndpoint(ctx, reconcileEndpoint); err != nil {
		t.Fatal(err)
	}
	reconcileEvent, err := store.AppendWithContext(ctx, reconcileEndpoint.TenantID, "order-99", "paid", []byte(`{"order":"99"}`), "order-99-paid", "")
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := store.ReconcileFanout(ctx, 100); err != nil || changed == 0 {
		t.Fatalf("reconciliation changed %d rows, err %v", changed, err)
	}
	ready, err = store.Ready(ctx, time.Now().UTC(), 100)
	if err != nil {
		t.Fatal(err)
	}
	findCandidate(t, ready, reconcileEndpoint.ID, reconcileEvent.TenantID, reconcileEvent.PartitionKey, 1)
}

func applySchema(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	_, sourceFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate integration test source")
	}
	schemaPath := filepath.Join(filepath.Dir(sourceFile), "..", "..", "migrations", "001_initial.sql")
	schema, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		t.Fatal(err)
	}
}

func findCandidate(t *testing.T, candidates []Candidate, endpoint, tenant, key string, sequence int64) Candidate {
	t.Helper()
	for _, candidate := range candidates {
		if candidate.Endpoint.ID == endpoint && candidate.Delivery.TenantID == tenant &&
			candidate.Delivery.PartitionKey == key && candidate.Delivery.Sequence == sequence {
			return candidate
		}
	}
	t.Fatalf("candidate %s/%s/%s/%d not found in %#v", endpoint, tenant, key, sequence, candidates)
	return Candidate{}
}

func hasKey(candidates []Candidate, endpoint, tenant, key string) bool {
	for _, candidate := range candidates {
		if candidate.Endpoint.ID == endpoint && candidate.Delivery.TenantID == tenant && candidate.Delivery.PartitionKey == key {
			return true
		}
	}
	return false
}
