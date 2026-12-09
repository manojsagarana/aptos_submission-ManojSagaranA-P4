package storage

import (
	"testing"
	"time"

	"github.com/example/aptos-event-delivery/internal/delivery"
)

func TestMemoryStoreMovesOrderedSuffixAndReplaysIt(t *testing.T) {
	store := NewMemoryStore()
	endpoint := delivery.Endpoint{ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner"}
	base := time.Unix(100, 0)
	for i, typ := range []string{"paid", "shipped", "delivered"} {
		event := delivery.Event{ID: "event-" + typ, TenantID: "tenant-a", PartitionKey: "order-42", Sequence: int64(i + 1), Type: typ, Payload: []byte(`{"ok":true}`), AcceptedAt: base.Add(time.Duration(i) * time.Second)}
		if err := store.EnqueueFanout(event, []delivery.Endpoint{endpoint}); err != nil {
			t.Fatal(err)
		}
	}
	ready, _ := store.Ready(base)
	candidate := ready[0]
	lease, err := store.Claim(candidate, "lease-1", base, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MoveToDLQ(lease, "eight attempts exhausted"); err != nil {
		t.Fatal(err)
	}
	state := store.TenantState(time.Now().UTC())[endpoint.TenantID]
	if state.Blocked != 1 || state.Ready != 0 {
		t.Fatalf("tenant state = %#v", state)
	}
	if got := store.DLQLength(endpoint.ID, endpoint.TenantID, endpoint.ID); got != 0 {
		// This branch is intentionally unreachable; the key below is checked in
		// the assertion that follows and catches accidental stream-key changes.
		t.Fatalf("unexpected DLQ length for wrong key = %d", got)
	}
	if got := store.DLQLength(endpoint.ID, endpoint.TenantID, "order-42"); got != 3 {
		t.Fatalf("DLQ length = %d, want 3", got)
	}
	if _, err := store.Replay(endpoint.ID, endpoint.TenantID, "order-42"); err != nil {
		t.Fatal(err)
	}
	ready, _ = store.Ready(time.Now().UTC())
	if len(ready) != 1 || ready[0].Delivery.Sequence != 1 || ready[0].Delivery.Attempt != 0 {
		t.Fatalf("replay ready head = %#v", ready)
	}
}

func TestMemoryStoreLeaseIsFenced(t *testing.T) {
	store := NewMemoryStore()
	endpoint := delivery.Endpoint{ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner"}
	event := delivery.Event{ID: "event-1", TenantID: "tenant-a", PartitionKey: "order-42", Sequence: 1, Type: "paid", Payload: []byte(`{}`), AcceptedAt: time.Unix(100, 0)}
	_ = store.EnqueueFanout(event, []delivery.Endpoint{endpoint})
	ready, _ := store.Ready(time.Unix(100, 0))
	candidate := ready[0]
	lease, _ := store.Claim(candidate, "lease-1", time.Unix(100, 0), time.Minute)
	lease.Token = "stale"
	if err := store.Ack(lease); err != ErrLeaseMismatch {
		t.Fatalf("stale ack = %v", err)
	}
}

func TestExpiredLeaseCanBeTakenOverButOldWorkerCannotAck(t *testing.T) {
	store := NewMemoryStore()
	ep := delivery.Endpoint{ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner"}
	base := time.Unix(500, 0)
	event := delivery.Event{ID: "event-1", TenantID: "tenant-a", PartitionKey: "order-42", Sequence: 1, Type: "paid", Payload: []byte(`{}`), AcceptedAt: base}
	_ = store.EnqueueFanout(event, []delivery.Endpoint{ep})
	ready, _ := store.Ready(base)
	first, _ := store.Claim(ready[0], "lease-1", base, time.Second)
	second, err := store.Claim(ready[0], "lease-2", base.Add(2*time.Second), time.Second)
	if err != nil || second.Token != "lease-2" {
		t.Fatalf("takeover = %#v, %v", second, err)
	}
	if err := store.Ack(first); err != ErrLeaseMismatch {
		t.Fatalf("stale ack = %v", err)
	}
}

func TestMemoryStoreSharesEndpointRateBudget(t *testing.T) {
	store := NewMemoryStore()
	base := time.Unix(900, 0)
	ep := delivery.Endpoint{
		ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner",
		RatePerSecond: 1, Burst: 1,
	}
	if err := store.EnqueueFanout(delivery.Event{
		ID: "event-1", TenantID: ep.TenantID, PartitionKey: "order-42", Sequence: 1,
		Type: "paid", Payload: []byte(`{}`), AcceptedAt: base,
	}, []delivery.Endpoint{ep}); err != nil {
		t.Fatal(err)
	}
	if _, allowed, err := store.AllowEndpoint(ep.ID, base); err != nil || !allowed {
		t.Fatalf("first shared token = allowed %v, err %v", allowed, err)
	}
	if wait, allowed, err := store.AllowEndpoint(ep.ID, base); err != nil || allowed || wait <= 0 {
		t.Fatalf("second shared token = wait %s, allowed %v, err %v", wait, allowed, err)
	}
	if _, allowed, err := store.AllowEndpoint(ep.ID, base.Add(time.Second)); err != nil || !allowed {
		t.Fatalf("refilled shared token = allowed %v, err %v", allowed, err)
	}
}
