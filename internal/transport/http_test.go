package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/example/aptos-event-delivery/internal/delivery"
)

func TestHTTPTransportPreservesDeliveryHeadersAndRetryAfter(t *testing.T) {
	var got delivery.Delivery
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = delivery.Delivery{ID: r.Header.Get("X-Delivery-ID"), EventID: r.Header.Get("X-Event-ID"), PartitionKey: r.Header.Get("X-Partition-Key"), Type: r.Header.Get("X-Event-Type")}
		if r.Header.Get("X-Signature") != "v1=abc, v2=def" {
			t.Errorf("signature header = %q", r.Header.Get("X-Signature"))
		}
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	client := NewHTTP(server.Client())
	response, err := client.Deliver(context.Background(), delivery.Endpoint{URL: server.URL}, delivery.Delivery{ID: "d-1", EventID: "e-1", PartitionKey: "order-42", Type: "order.paid", Payload: []byte(`{"ok":true}`)}, map[string]string{"X-Signature": "v1=abc, v2=def"})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusTooManyRequests || response.RetryAfter != 30*time.Second {
		t.Fatalf("response = %#v", response)
	}
	if got.ID != "d-1" || got.EventID != "e-1" || got.PartitionKey != "order-42" || got.Type != "order.paid" {
		t.Fatalf("headers = %#v", got)
	}
}

func TestParseRetryAfterDate(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	wait := parseRetryAfter("Tue, 08 Dec 2026 10:00:30 GMT", now)
	if wait != 30*time.Second {
		t.Fatalf("wait = %s", wait)
	}
}
