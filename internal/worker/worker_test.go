package worker

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/observability"
	"github.com/example/aptos-event-delivery/internal/ratelimit"
	"github.com/example/aptos-event-delivery/internal/retry"
	"github.com/example/aptos-event-delivery/internal/signing"
	"github.com/example/aptos-event-delivery/internal/storage"
	"github.com/example/aptos-event-delivery/internal/transport"
)

type fakeTransport struct {
	mu        sync.Mutex
	statuses  []int
	responses []delivery.Delivery
}

func (f *fakeTransport) Deliver(_ context.Context, _ delivery.Endpoint, event delivery.Delivery, _ map[string]string) (delivery.TransportResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.responses = append(f.responses, event)
	status := 200
	if len(f.statuses) > 0 {
		status = f.statuses[0]
		f.statuses = f.statuses[1:]
	}
	response := delivery.TransportResponse{StatusCode: status}
	if status == 500 || status == 429 {
		response.RetryAfter = time.Second
	}
	return response, nil
}

func testWorker(t *testing.T, store *storage.MemoryStore, transport *fakeTransport, config Config) *Worker {
	t.Helper()
	signer, err := signing.New(signing.Key{ID: "v1", Secret: []byte("secret")})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := New(store, transport, signer, config, observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func endpoint() delivery.Endpoint {
	return delivery.Endpoint{ID: "endpoint-a", TenantID: "tenant-a", URL: "http://partner"}
}

func event(tenant, key, id, typ string, seq int64, at time.Time) delivery.Event {
	return delivery.Event{ID: id, TenantID: tenant, PartitionKey: key, Sequence: seq, Type: typ, Payload: []byte(`{"id":"` + id + `"}`), AcceptedAt: at}
}

func config() Config {
	return Config{
		ID: "worker-1", MaxAttempts: 8, LeaseDuration: time.Minute,
		Retry:     retry.Policy{Base: time.Second, Max: time.Minute},
		RateLimit: ratelimit.Config{RatePerSecond: 1000, Burst: 100},
		Circuit:   breaker.Config{FailureThreshold: 5, FailureWindow: 10 * time.Second, OpenFor: 30 * time.Second},
	}
}

func TestWorkerKeepsOtherKeysMovingAndPreservesOrder(t *testing.T) {
	base := time.Unix(1000, 0)
	store := storage.NewMemoryStore()
	ep := endpoint()
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid-42", "paid", 1, base), []delivery.Endpoint{ep})
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "shipped-42", "shipped", 2, base.Add(time.Second)), []delivery.Endpoint{ep})
	_ = store.EnqueueFanout(event("tenant-a", "order-43", "paid-43", "paid", 1, base), []delivery.Endpoint{ep})
	transport := &fakeTransport{statuses: []int{500, 200, 200, 200}}
	worker := testWorker(t, store, transport, config())

	if ok, err := worker.DeliverOne(context.Background(), base); !ok || err != nil {
		t.Fatalf("first delivery = %v, %v", ok, err)
	}
	if ok, err := worker.DeliverOne(context.Background(), base.Add(500*time.Millisecond)); !ok || err != nil {
		t.Fatalf("unrelated key delivery = %v, %v", ok, err)
	}
	if ok, err := worker.DeliverOne(context.Background(), base.Add(10*time.Second)); !ok || err != nil {
		t.Fatalf("retry delivery = %v, %v", ok, err)
	}
	if ok, err := worker.DeliverOne(context.Background(), base.Add(10*time.Second)); !ok || err != nil {
		t.Fatalf("successor delivery = %v, %v", ok, err)
	}

	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.responses) != 4 || transport.responses[0].ID != "paid-42:endpoint-a" || transport.responses[1].ID != "paid-43:endpoint-a" || transport.responses[2].ID != "paid-42:endpoint-a" || transport.responses[3].ID != "shipped-42:endpoint-a" {
		t.Fatalf("delivery order = %#v", transport.responses)
	}
}

func TestWorkerMovesHeadAndSuffixToDLQAfterMaxAttempts(t *testing.T) {
	base := time.Unix(2000, 0)
	store := storage.NewMemoryStore()
	ep := endpoint()
	for i, typ := range []string{"paid", "shipped", "delivered"} {
		_ = store.EnqueueFanout(event("tenant-a", "order-42", typ, typ, int64(i+1), base), []delivery.Endpoint{ep})
	}
	transport := &fakeTransport{statuses: []int{500, 500}}
	cfg := config()
	cfg.MaxAttempts = 2
	worker := testWorker(t, store, transport, cfg)
	if _, err := worker.DeliverOne(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.DeliverOne(context.Background(), base.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := store.DLQLength(ep.ID, ep.TenantID, "order-42"); got != 3 {
		t.Fatalf("DLQ length = %d, want 3", got)
	}
	if _, err := store.Replay(ep.ID, ep.TenantID, "order-42"); err != nil {
		t.Fatal(err)
	}
	if ready, _ := store.Ready(time.Now().UTC()); len(ready) != 1 || ready[0].Delivery.Sequence != 1 {
		t.Fatalf("replay head = %#v", ready)
	}
}

func TestWorkerHonours429RetryAfterWithoutCallingEarly(t *testing.T) {
	base := time.Unix(3000, 0)
	store := storage.NewMemoryStore()
	ep := endpoint()
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid", "paid", 1, base), []delivery.Endpoint{ep})
	transport := &fakeTransport{statuses: []int{429, 200}}
	worker := testWorker(t, store, transport, config())
	// The fake's 429 uses one second; the production HTTP transport maps the
	// partner's Retry-After header into this same response field.
	if ok, _ := worker.DeliverOne(context.Background(), base); !ok {
		t.Fatal("429 should be claimed")
	}
	if ok, _ := worker.DeliverOne(context.Background(), base.Add(500*time.Millisecond)); ok {
		t.Fatal("delivery was attempted before Retry-After")
	}
	if ok, _ := worker.DeliverOne(context.Background(), base.Add(2*time.Second)); !ok {
		t.Fatal("delivery should resume after Retry-After")
	}
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.responses) != 2 {
		t.Fatalf("partner calls = %d, want 2", len(transport.responses))
	}
}

func TestWorkersShareEndpointRateBudget(t *testing.T) {
	base := time.Unix(3500, 0)
	store := storage.NewMemoryStore()
	ep := endpoint()
	ep.RatePerSecond = 1
	ep.Burst = 1
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid-42", "paid", 1, base), []delivery.Endpoint{ep})
	_ = store.EnqueueFanout(event("tenant-a", "order-43", "paid-43", "paid", 1, base), []delivery.Endpoint{ep})
	transport := &fakeTransport{}
	first := testWorker(t, store, transport, config())
	second := testWorker(t, store, transport, config())
	if ok, err := first.DeliverOne(context.Background(), base); !ok || err != nil {
		t.Fatalf("first worker delivery = %v, %v", ok, err)
	}
	if ok, err := second.DeliverOne(context.Background(), base); !ok || err != nil {
		t.Fatalf("second worker rate-limited claim = %v, %v", ok, err)
	}
	transport.mu.Lock()
	firstCallCount := len(transport.responses)
	transport.mu.Unlock()
	if firstCallCount != 1 {
		t.Fatalf("calls before refill = %d, want 1", firstCallCount)
	}
	if ok, err := second.DeliverOne(context.Background(), base.Add(time.Second)); !ok || err != nil {
		t.Fatalf("second worker after refill = %v, %v", ok, err)
	}
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.responses) != 2 {
		t.Fatalf("calls after refill = %d, want 2", len(transport.responses))
	}
}

func TestWorkerFairlyServesTenantsAcrossFreshReadySnapshots(t *testing.T) {
	base := time.Unix(3600, 0)
	store := storage.NewMemoryStore()
	epA := endpoint()
	epB := delivery.Endpoint{ID: "endpoint-b", TenantID: "tenant-b", URL: "http://partner-b"}
	for i := 1; i <= 100; i++ {
		if err := store.EnqueueFanout(event("tenant-a", "order-a", fmt.Sprintf("a-%d", i), "update", int64(i), base), []delivery.Endpoint{epA}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 10; i++ {
		if err := store.EnqueueFanout(event("tenant-b", "order-b", fmt.Sprintf("b-%d", i), "update", int64(i), base), []delivery.Endpoint{epB}); err != nil {
			t.Fatal(err)
		}
	}
	transport := &fakeTransport{}
	cfg := config()
	cfg.TenantWeights = map[string]int{"tenant-a": 1, "tenant-b": 1}
	worker := testWorker(t, store, transport, cfg)
	for i := 0; i < 10; i++ {
		if ok, err := worker.DeliverOne(context.Background(), base); !ok || err != nil {
			t.Fatalf("delivery %d = %v, %v", i, ok, err)
		}
	}
	transport.mu.Lock()
	defer transport.mu.Unlock()
	firstB := -1
	for i, delivered := range transport.responses {
		if delivered.TenantID == "tenant-b" {
			firstB = i
			break
		}
	}
	if firstB < 0 || firstB > 1 {
		t.Fatalf("tenant B was starved through scheduling round: first index %d, deliveries=%#v", firstB, transport.responses)
	}
}

type blockingTransport struct {
	started chan struct{}
	finish  chan struct{}
}

func (f *blockingTransport) Deliver(ctx context.Context, _ delivery.Endpoint, _ delivery.Delivery, _ map[string]string) (delivery.TransportResponse, error) {
	close(f.started)
	select {
	case <-f.finish:
		return delivery.TransportResponse{StatusCode: 200}, nil
	case <-ctx.Done():
		return delivery.TransportResponse{}, ctx.Err()
	}
}

func TestStopDrainsInFlightDelivery(t *testing.T) {
	store := storage.NewMemoryStore()
	ep := endpoint()
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid", "paid", 1, time.Now().UTC()), []delivery.Endpoint{ep})
	transport := &blockingTransport{started: make(chan struct{}), finish: make(chan struct{})}
	signer, _ := signing.New(signing.Key{ID: "v1", Secret: []byte("secret")})
	worker, err := New(store, transport, signer, config(), observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- worker.Run(context.Background()) }()
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start delivery")
	}
	worker.Stop()
	if worker.Ready() {
		t.Fatal("worker remained ready after Stop")
	}
	close(transport.finish)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not drain")
	}
	if ready, _ := store.Ready(time.Now().UTC()); len(ready) != 0 {
		t.Fatalf("delivery was not acknowledged: %#v", ready)
	}
}

type takeoverTransport struct {
	mu      sync.Mutex
	calls   []string
	started chan struct{}
}

func (f *takeoverTransport) Deliver(ctx context.Context, _ delivery.Endpoint, event delivery.Delivery, _ map[string]string) (delivery.TransportResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, event.ID)
	callNumber := len(f.calls)
	f.mu.Unlock()
	if callNumber == 1 {
		close(f.started)
		<-ctx.Done()
		return delivery.TransportResponse{}, ctx.Err()
	}
	return delivery.TransportResponse{StatusCode: http.StatusNoContent}, nil
}

func TestSecondWorkerTakesOverReleasedLeaseWithSameDeliveryID(t *testing.T) {
	store := storage.NewMemoryStore()
	ep := endpoint()
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid", "paid", 1, time.Now().UTC()), []delivery.Endpoint{ep})
	signer, _ := signing.New(signing.Key{ID: "v1", Secret: []byte("secret")})
	transport := &takeoverTransport{started: make(chan struct{})}
	first, err := New(store, transport, signer, config(), observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	firstContext, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Run(firstContext) }()
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("first worker did not start")
	}
	cancelFirst()
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("first worker did not release its lease")
	}

	second, err := New(store, transport, signer, config(), observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	secondContext, cancelSecond := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.Run(secondContext) }()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		transport.mu.Lock()
		calls := len(transport.calls)
		transport.mu.Unlock()
		if calls >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancelSecond()
	<-secondDone
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.calls) != 2 || transport.calls[0] != transport.calls[1] {
		t.Fatalf("takeover calls = %v", transport.calls)
	}
}

type parallelTransport struct {
	mu      sync.Mutex
	active  int
	maximum int
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *parallelTransport) Deliver(_ context.Context, _ delivery.Endpoint, _ delivery.Delivery, _ map[string]string) (delivery.TransportResponse, error) {
	f.mu.Lock()
	f.active++
	if f.active > f.maximum {
		f.maximum = f.active
	}
	if f.active >= 2 {
		f.once.Do(func() { close(f.started) })
	}
	f.mu.Unlock()
	<-f.release
	f.mu.Lock()
	f.active--
	f.mu.Unlock()
	return delivery.TransportResponse{StatusCode: http.StatusNoContent}, nil
}

func TestDifferentPartitionKeysDeliverInParallel(t *testing.T) {
	store := storage.NewMemoryStore()
	ep := endpoint()
	now := time.Now().UTC()
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid-42", "paid", 1, now), []delivery.Endpoint{ep})
	_ = store.EnqueueFanout(event("tenant-a", "order-43", "paid-43", "paid", 1, now), []delivery.Endpoint{ep})
	transport := &parallelTransport{started: make(chan struct{}), release: make(chan struct{})}
	signer, _ := signing.New(signing.Key{ID: "v1", Secret: []byte("secret")})
	cfg := config()
	cfg.Concurrency = 2
	worker, err := New(store, transport, signer, cfg, observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("different keys did not overlap")
	}
	worker.Stop()
	close(transport.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		cancel()
		t.Fatal("worker did not drain parallel calls")
	}
	transport.mu.Lock()
	maximum := transport.maximum
	transport.mu.Unlock()
	if maximum < 2 {
		t.Fatalf("maximum concurrent deliveries = %d", maximum)
	}
}

type rollingTransport struct {
	mu      sync.Mutex
	calls   []delivery.Delivery
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *rollingTransport) Deliver(_ context.Context, _ delivery.Endpoint, event delivery.Delivery, _ map[string]string) (delivery.TransportResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, event)
	callNumber := len(f.calls)
	f.mu.Unlock()
	if callNumber == 1 {
		f.once.Do(func() { close(f.started) })
		<-f.release
	}
	return delivery.TransportResponse{StatusCode: http.StatusNoContent}, nil
}

func TestRollingDeployDeliversTwentyEventsWithoutLossOrReordering(t *testing.T) {
	store := storage.NewMemoryStore()
	ep := endpoint()
	acceptedAt := time.Now().UTC()
	for keyNumber := 0; keyNumber < 4; keyNumber++ {
		key := fmt.Sprintf("order-%d", keyNumber)
		for sequence := 1; sequence <= 5; sequence++ {
			id := fmt.Sprintf("%s-event-%d", key, sequence)
			if err := store.EnqueueFanout(event("tenant-a", key, id, "order.updated", int64(sequence), acceptedAt), []delivery.Endpoint{ep}); err != nil {
				t.Fatal(err)
			}
		}
	}
	signer, _ := signing.New(signing.Key{ID: "v1", Secret: []byte("secret")})
	transport := &rollingTransport{started: make(chan struct{}), release: make(chan struct{})}
	cfg := config()
	cfg.Concurrency = 4
	first, err := New(store, transport, signer, cfg, observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Run(context.Background()) }()
	select {
	case <-transport.started:
	case <-time.After(time.Second):
		t.Fatal("first worker did not receive traffic")
	}
	first.Stop()

	second, err := New(store, transport, signer, cfg, observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	secondDone := make(chan error, 1)
	secondContext, cancelSecond := context.WithCancel(context.Background())
	defer cancelSecond()
	go func() { secondDone <- second.Run(secondContext) }()
	close(transport.release)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first worker did not drain")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ready, _ := store.Ready(time.Now().UTC())
		if len(ready) == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	second.Stop()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("second worker did not drain")
	}

	transport.mu.Lock()
	calls := append([]delivery.Delivery(nil), transport.calls...)
	transport.mu.Unlock()
	if len(calls) != 20 {
		t.Fatalf("delivered %d events, want 20", len(calls))
	}
	seen := make(map[string]bool, len(calls))
	lastSequence := make(map[string]int64)
	for _, call := range calls {
		if seen[call.ID] {
			t.Fatalf("duplicate delivery ID %q in graceful rollout", call.ID)
		}
		seen[call.ID] = true
		if call.Sequence != lastSequence[call.PartitionKey]+1 {
			t.Fatalf("partition %s sequence %d after %d", call.PartitionKey, call.Sequence, lastSequence[call.PartitionKey])
		}
		lastSequence[call.PartitionKey] = call.Sequence
	}
}

func TestWorkerSendsDualHMACSignaturesDuringRotation(t *testing.T) {
	base := time.Now().UTC()
	store := storage.NewMemoryStore()
	var signature string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signature = r.Header.Get("X-Signature")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	ep := endpoint()
	ep.URL = server.URL
	_ = store.EnqueueFanout(event("tenant-a", "order-42", "paid", "paid", 1, base), []delivery.Endpoint{ep})
	signer, err := signing.New(signing.Key{ID: "v1", Secret: []byte("old")}, signing.Key{ID: "v2", Secret: []byte("new")})
	if err != nil {
		t.Fatal(err)
	}
	worker, err := New(store, transport.NewHTTP(server.Client()), signer, config(), observability.NewMetrics())
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := worker.DeliverOne(context.Background(), base); !ok || err != nil {
		t.Fatalf("delivery = %v, %v", ok, err)
	}
	if !strings.HasPrefix(signature, "v1=") || !strings.Contains(signature, ", v2=") {
		t.Fatalf("signature = %q", signature)
	}
}
