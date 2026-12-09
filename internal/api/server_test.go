package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/ingest"
)

func TestAcceptAssignsPerKeySequence(t *testing.T) {
	server := New(ingest.NewStore(), nil)
	requestBody := func(key string) *bytes.Reader {
		body, _ := json.Marshal(map[string]any{
			"tenant_id": "tenant-a", "partition_key": key, "type": "order.paid", "payload": map[string]any{"ok": true},
		})
		return bytes.NewReader(body)
	}

	first := httptest.NewRequest(http.MethodPost, "/v1/events", requestBody("order-42"))
	firstResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(firstResponse, first)
	second := httptest.NewRequest(http.MethodPost, "/v1/events", requestBody("order-42"))
	secondResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(secondResponse, second)

	var firstJSON, secondJSON eventResponse
	_ = json.NewDecoder(firstResponse.Body).Decode(&firstJSON)
	_ = json.NewDecoder(secondResponse.Body).Decode(&secondJSON)
	if firstResponse.Code != http.StatusAccepted || secondResponse.Code != http.StatusAccepted {
		t.Fatalf("statuses = %d, %d", firstResponse.Code, secondResponse.Code)
	}
	if firstJSON.Sequence != 1 || secondJSON.Sequence != 2 {
		t.Fatalf("sequences = %d, %d", firstJSON.Sequence, secondJSON.Sequence)
	}
}

func TestAcceptRejectsIncompleteEvent(t *testing.T) {
	server := New(ingest.NewStore(), nil)
	request := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader([]byte(`{"tenant_id":"tenant-a","partition_key":"order-42","payload":{}}`)))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("invalid event status = %d, want %d", response.Code, http.StatusBadRequest)
	}
}

func TestAcceptedEventFansOutToRegisteredEndpoints(t *testing.T) {
	server := New(ingest.NewStore(), nil)
	var gotTenant string
	var gotCount int
	server.SetFanout(func(event delivery.Event, endpoints []delivery.Endpoint) error {
		gotTenant = event.TenantID
		gotCount = len(endpoints)
		return nil
	})
	endpointRequest := httptest.NewRequest(http.MethodPost, "/v1/tenants/tenant-a/endpoints", bytes.NewReader([]byte(`{"id":"endpoint-a","url":"http://partner"}`)))
	endpointResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(endpointResponse, endpointRequest)
	if endpointResponse.Code != http.StatusCreated {
		t.Fatalf("endpoint status = %d", endpointResponse.Code)
	}
	body := []byte(`{"tenant_id":"tenant-a","partition_key":"order-42","type":"order.paid","payload":{"id":"order-42"}}`)
	eventRequest := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewReader(body))
	eventResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(eventResponse, eventRequest)
	if eventResponse.Code != http.StatusAccepted || gotTenant != "tenant-a" || gotCount != 1 {
		t.Fatalf("event status=%d tenant=%q endpoints=%d", eventResponse.Code, gotTenant, gotCount)
	}
}
