package delivery

import (
	"context"
	"encoding/json"
	"time"
)

// Event is immutable after acceptance. Sequence is monotonic within a
// tenant/partition-key stream and is the ordering cursor for that stream.
type Event struct {
	ID           string
	TenantID     string
	PartitionKey string
	Sequence     int64
	Type         string
	Payload      []byte
	AcceptedAt   time.Time
}

// Delivery is the endpoint-specific view of an event. A single event may have
// many deliveries, each with an independent retry and acknowledgement state.
type Delivery struct {
	ID           string
	EventID      string
	TenantID     string
	EndpointID   string
	PartitionKey string
	Sequence     int64
	Type         string
	Payload      []byte
	Attempt      int
	CreatedAt    time.Time
}

type Endpoint struct {
	ID            string  `json:"id"`
	TenantID      string  `json:"tenant_id"`
	URL           string  `json:"url"`
	RatePerSecond float64 `json:"rate_per_second,omitempty"`
	Burst         int     `json:"burst,omitempty"`
}

type TransportResponse struct {
	StatusCode  int
	RetryAfter  time.Duration
	BodySnippet string
}

type Transport interface {
	Deliver(ctx context.Context, endpoint Endpoint, delivery Delivery, headers map[string]string) (TransportResponse, error)
}

// CanonicalMessage is the stable HMAC input. Payload is embedded as raw JSON,
// so the signed bytes match the event accepted by the API and do not depend on
// map iteration order or HTTP header ordering.
func (d Delivery) CanonicalMessage() ([]byte, error) {
	return json.Marshal(struct {
		DeliveryID   string          `json:"delivery_id"`
		EventID      string          `json:"event_id"`
		TenantID     string          `json:"tenant_id"`
		EndpointID   string          `json:"endpoint_id"`
		PartitionKey string          `json:"partition_key"`
		Sequence     int64           `json:"sequence"`
		Type         string          `json:"type"`
		Payload      json.RawMessage `json:"payload"`
	}{
		DeliveryID: d.ID, EventID: d.EventID, TenantID: d.TenantID,
		EndpointID: d.EndpointID, PartitionKey: d.PartitionKey,
		Sequence: d.Sequence, Type: d.Type, Payload: json.RawMessage(d.Payload),
	})
}
