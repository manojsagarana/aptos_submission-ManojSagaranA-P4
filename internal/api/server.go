package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/ingest"
	"github.com/example/aptos-event-delivery/internal/observability"
)

type EventStore interface {
	AppendWithIdempotency(tenant, key, eventType string, payload []byte, id, idempotencyKey string) (delivery.Event, error)
	Len() int
}

type Server struct {
	store            EventStore
	logger           *slog.Logger
	accepted         atomic.Uint64
	mu               sync.RWMutex
	endpoints        map[string]map[string]delivery.Endpoint
	fanout           func(delivery.Event, []delivery.Endpoint) error
	replay           func(string, string, string) (int, error)
	registerEndpoint func(delivery.Endpoint) error
	removeEndpointFn func(string, string) error
	listEndpoints    func(string) ([]delivery.Endpoint, error)
	ready            func() bool
	metricCollector  *observability.Metrics
}

func New(store EventStore, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{store: store, logger: logger, endpoints: make(map[string]map[string]delivery.Endpoint), ready: func() bool { return true }}
}

func (s *Server) SetFanout(fanout func(delivery.Event, []delivery.Endpoint) error) { s.fanout = fanout }

func (s *Server) SetDLQReplay(replay func(string, string, string) (int, error)) { s.replay = replay }

func (s *Server) SetEndpointPersistence(register func(delivery.Endpoint) error, remove func(string, string) error, list func(string) ([]delivery.Endpoint, error)) {
	s.registerEndpoint = register
	s.removeEndpointFn = remove
	s.listEndpoints = list
}

func (s *Server) SetReady(ready func() bool) {
	if ready != nil {
		s.ready = ready
	}
}

func (s *Server) SetMetrics(metrics *observability.Metrics) { s.metricCollector = metrics }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /v1/tenants/{tenant_id}/metrics", s.tenantMetrics)
	mux.HandleFunc("POST /v1/events", s.acceptEvent)
	mux.HandleFunc("POST /v1/tenants/{tenant_id}/endpoints", s.addEndpoint)
	mux.HandleFunc("DELETE /v1/tenants/{tenant_id}/endpoints/{endpoint_id}", s.removeEndpoint)
	mux.HandleFunc("POST /v1/tenants/{tenant_id}/endpoints/{endpoint_id}/keys/{partition_key}/dlq/replay", s.replayDLQ)
	return requestLog(s.logger, mux)
}

type eventRequest struct {
	TenantID     string          `json:"tenant_id"`
	PartitionKey string          `json:"partition_key"`
	Type         string          `json:"type"`
	Payload      json.RawMessage `json:"payload"`
}

type eventResponse struct {
	EventID      string    `json:"event_id"`
	TenantID     string    `json:"tenant_id"`
	PartitionKey string    `json:"partition_key"`
	Sequence     int64     `json:"sequence"`
	AcceptedAt   time.Time `json:"accepted_at"`
}

func (s *Server) acceptEvent(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Content-Type") == "" {
		// JSON is still accepted without a media type for convenient local use.
	}
	var request eventRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := decoder.Decode(&request); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if request.TenantID == "" || request.PartitionKey == "" || request.Type == "" || len(request.Payload) == 0 {
		writeError(w, http.StatusBadRequest, "tenant_id, partition_key, type, and payload are required")
		return
	}
	event, err := s.store.AppendWithIdempotency(request.TenantID, request.PartitionKey, request.Type, request.Payload, newID(), r.Header.Get("Idempotency-Key"))
	if err != nil {
		status := http.StatusServiceUnavailable
		if errors.Is(err, ingest.ErrInvalidEvent) {
			status = http.StatusBadRequest
		}
		writeError(w, status, err.Error())
		return
	}
	s.accepted.Add(1)
	if s.metricCollector != nil {
		s.metricCollector.Accepted(request.TenantID)
	}
	if s.fanout != nil {
		endpoints, err := s.subscriptions(request.TenantID)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "event accepted but subscriptions are temporarily unavailable")
			return
		}
		if err := s.fanout(event, endpoints); err != nil {
			writeError(w, http.StatusServiceUnavailable, "event accepted but fanout is temporarily unavailable")
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(eventResponse{
		EventID: event.ID, TenantID: event.TenantID, PartitionKey: event.PartitionKey,
		Sequence: event.Sequence, AcceptedAt: event.AcceptedAt,
	})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *Server) readyz(w http.ResponseWriter, _ *http.Request) {
	if !s.ready() {
		writeError(w, http.StatusServiceUnavailable, "draining")
		return
	}
	s.health(w, nil)
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "delivery_events_accepted_total %d\n", s.accepted.Load())
	fmt.Fprintf(w, "delivery_events_stored %d\n", s.store.Len())
	if s.metricCollector != nil {
		_, _ = w.Write([]byte(s.metricCollector.Prometheus()))
	}
}

func (s *Server) tenantMetrics(w http.ResponseWriter, r *http.Request) {
	if s.metricCollector == nil {
		writeError(w, http.StatusNotImplemented, "metrics are not configured")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.metricCollector.Snapshot(r.PathValue("tenant_id")))
}

type endpointRequest struct {
	ID            string  `json:"id"`
	URL           string  `json:"url"`
	RatePerSecond float64 `json:"rate_per_second"`
	Burst         int     `json:"burst"`
}

func (s *Server) addEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID := r.PathValue("tenant_id")
	var request endpointRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&request); err != nil || request.ID == "" || request.URL == "" {
		writeError(w, http.StatusBadRequest, "id and url are required")
		return
	}
	endpoint := delivery.Endpoint{ID: request.ID, TenantID: tenantID, URL: request.URL, RatePerSecond: request.RatePerSecond, Burst: request.Burst}
	if s.registerEndpoint != nil {
		if err := s.registerEndpoint(endpoint); err != nil {
			writeError(w, http.StatusServiceUnavailable, "endpoint persistence is temporarily unavailable")
			return
		}
	}
	s.mu.Lock()
	if s.endpoints[tenantID] == nil {
		s.endpoints[tenantID] = make(map[string]delivery.Endpoint)
	}
	s.endpoints[tenantID][endpoint.ID] = endpoint
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(endpoint)
}

func (s *Server) removeEndpoint(w http.ResponseWriter, r *http.Request) {
	tenantID := r.PathValue("tenant_id")
	endpointID := r.PathValue("endpoint_id")
	if s.removeEndpointFn != nil {
		if err := s.removeEndpointFn(tenantID, endpointID); err != nil {
			writeError(w, http.StatusServiceUnavailable, "endpoint persistence is temporarily unavailable")
			return
		}
	}
	s.mu.Lock()
	if endpoints := s.endpoints[tenantID]; endpoints != nil {
		delete(endpoints, endpointID)
	}
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) replayDLQ(w http.ResponseWriter, r *http.Request) {
	if s.replay == nil {
		writeError(w, http.StatusNotImplemented, "DLQ replay is not configured")
		return
	}
	count, err := s.replay(r.PathValue("endpoint_id"), r.PathValue("tenant_id"), r.PathValue("partition_key"))
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]int{"replayed": count})
}

func (s *Server) subscriptions(tenantID string) ([]delivery.Endpoint, error) {
	if s.listEndpoints != nil {
		return s.listEndpoints(tenantID)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	endpoints := s.endpoints[tenantID]
	result := make([]delivery.Endpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		result = append(result, endpoint)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

func newID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("evt-%d", time.Now().UnixNano())
	}
	return "evt-" + hex.EncodeToString(raw[:])
}

func requestLog(logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		next.ServeHTTP(w, r)
		logger.Info("http request", "method", r.Method, "path", r.URL.Path, "duration", time.Since(started))
	})
}
