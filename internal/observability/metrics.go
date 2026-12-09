package observability

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type tenantStats struct {
	accepted         atomic.Uint64
	delivered        atomic.Uint64
	retried          atomic.Uint64
	deadLettered     atomic.Uint64
	ready            atomic.Int64
	blocked          atomic.Int64
	latency          [8]atomic.Uint64
	schedulerWait    [8]atomic.Uint64
	oldestAgeSeconds atomic.Int64
}

type endpointStats struct {
	requests     atomic.Uint64
	responses429 atomic.Uint64
	latency      [8]atomic.Uint64
	breakerState atomic.Value
}

type TenantSnapshot struct {
	TenantID     string        `json:"tenant_id"`
	Accepted     uint64        `json:"accepted"`
	Delivered    uint64        `json:"delivered"`
	Retried      uint64        `json:"retried"`
	DeadLettered uint64        `json:"dead_lettered"`
	Ready        int64         `json:"ready"`
	BlockedKeys  int64         `json:"blocked_keys"`
	P50Latency   time.Duration `json:"p50_latency"`
	P95Latency   time.Duration `json:"p95_latency"`
	SchedulerP50 time.Duration `json:"scheduler_p50"`
	SchedulerP95 time.Duration `json:"scheduler_p95"`
	OldestAge    time.Duration `json:"oldest_age"`
}

var latencyBoundaries = [...]time.Duration{time.Millisecond, 10 * time.Millisecond, 100 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second, 30 * time.Second}

type Metrics struct {
	accepted     atomic.Uint64
	attempts     atomic.Uint64
	delivered    atomic.Uint64
	retried      atomic.Uint64
	deadLettered atomic.Uint64
	rateLimited  atomic.Uint64
	breakerOpen  atomic.Uint64
	responses429 atomic.Uint64
	inFlight     atomic.Int64
	mu           sync.Mutex
	tenants      map[string]*tenantStats
	endpoints    map[string]*endpointStats
}

func NewMetrics() *Metrics {
	return &Metrics{tenants: make(map[string]*tenantStats), endpoints: make(map[string]*endpointStats)}
}

func (m *Metrics) tenant(id string) *tenantStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	stats := m.tenants[id]
	if stats == nil {
		stats = &tenantStats{}
		m.tenants[id] = stats
	}
	return stats
}

func (m *Metrics) Accepted(tenant string) {
	m.accepted.Add(1)
	m.tenant(tenant).accepted.Add(1)
}

func (m *Metrics) Attempt(tenant string) {
	m.attempts.Add(1)
	m.inFlight.Add(1)
	_ = tenant
}

func (m *Metrics) Finished(tenant string) { m.inFlight.Add(-1); _ = tenant }

func (m *Metrics) Delivered(tenant string) {
	m.DeliveredAt(tenant, time.Time{}, time.Time{})
}

func (m *Metrics) DeliveredAt(tenant string, acceptedAt, deliveredAt time.Time) {
	m.delivered.Add(1)
	stats := m.tenant(tenant)
	stats.delivered.Add(1)
	if acceptedAt.IsZero() || deliveredAt.IsZero() {
		return
	}
	latency := deliveredAt.Sub(acceptedAt)
	index := len(latencyBoundaries)
	for i, boundary := range latencyBoundaries {
		if latency <= boundary {
			index = i
			break
		}
	}
	stats.latency[index].Add(1)
}

func (m *Metrics) Retried(tenant string) {
	m.retried.Add(1)
	m.tenant(tenant).retried.Add(1)
}

func (m *Metrics) DeadLettered(tenant string) {
	m.deadLettered.Add(1)
	m.tenant(tenant).deadLettered.Add(1)
}

func (m *Metrics) RateLimited()                                { m.rateLimited.Add(1) }
func (m *Metrics) BreakerOpened()                              { m.breakerOpen.Add(1) }
func (m *Metrics) Response429()                                { m.responses429.Add(1) }
func (m *Metrics) SetTenantReady(tenant string, value int64)   { m.tenant(tenant).ready.Store(value) }
func (m *Metrics) SetTenantBlocked(tenant string, value int64) { m.tenant(tenant).blocked.Store(value) }

// ResetTenantQueueState clears gauges before the next source snapshot. A
// tenant can disappear from a SQL ready query after its backlog drains, so
// leaving the previous value in place would make the dashboard report stale
// work indefinitely.
func (m *Metrics) ResetTenantQueueState() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, stats := range m.tenants {
		stats.ready.Store(0)
		stats.blocked.Store(0)
		stats.oldestAgeSeconds.Store(0)
	}
}

func (m *Metrics) SchedulerWait(tenant string, wait time.Duration) {
	stats := m.tenant(tenant)
	index := len(latencyBoundaries)
	for i, boundary := range latencyBoundaries {
		if wait <= boundary {
			index = i
			break
		}
	}
	stats.schedulerWait[index].Add(1)
}

func (m *Metrics) SetTenantOldestAge(tenant string, age time.Duration) {
	if age < 0 {
		age = 0
	}
	m.tenant(tenant).oldestAgeSeconds.Store(int64(age / time.Second))
}

func (m *Metrics) SetEndpointBreaker(endpoint, state string) {
	m.mu.Lock()
	stats := m.endpoints[endpoint]
	if stats == nil {
		stats = &endpointStats{}
		m.endpoints[endpoint] = stats
	}
	m.mu.Unlock()
	stats.breakerState.Store(state)
}

func (m *Metrics) EndpointResult(endpoint string, status int, latency time.Duration) {
	m.mu.Lock()
	stats := m.endpoints[endpoint]
	if stats == nil {
		stats = &endpointStats{}
		m.endpoints[endpoint] = stats
	}
	m.mu.Unlock()
	stats.requests.Add(1)
	if status == 429 {
		stats.responses429.Add(1)
	}
	index := len(latencyBoundaries)
	for i, boundary := range latencyBoundaries {
		if latency <= boundary {
			index = i
			break
		}
	}
	stats.latency[index].Add(1)
}

func (m *Metrics) Snapshot(tenant string) TenantSnapshot {
	m.mu.Lock()
	stats := m.tenants[tenant]
	m.mu.Unlock()
	if stats == nil {
		return TenantSnapshot{TenantID: tenant}
	}
	return snapshotFromStats(tenant, stats)
}

func snapshotFromStats(tenant string, stats *tenantStats) TenantSnapshot {
	snapshot := TenantSnapshot{
		TenantID: tenant, Accepted: stats.accepted.Load(), Delivered: stats.delivered.Load(),
		Retried: stats.retried.Load(), DeadLettered: stats.deadLettered.Load(),
		Ready: stats.ready.Load(), BlockedKeys: stats.blocked.Load(),
	}
	total := snapshot.Delivered
	if total > 0 {
		snapshot.P50Latency = histogramQuantile(stats, total, 0.50)
		snapshot.P95Latency = histogramQuantile(stats, total, 0.95)
	}
	waitTotal := bucketTotal(&stats.schedulerWait)
	snapshot.SchedulerP50 = quantileBuckets(&stats.schedulerWait, waitTotal, 0.50)
	snapshot.SchedulerP95 = quantileBuckets(&stats.schedulerWait, waitTotal, 0.95)
	snapshot.OldestAge = time.Duration(stats.oldestAgeSeconds.Load()) * time.Second
	return snapshot
}

func histogramQuantile(stats *tenantStats, total uint64, quantile float64) time.Duration {
	return quantileBuckets(&stats.latency, total, quantile)
}

func quantileBuckets(buckets *[8]atomic.Uint64, total uint64, quantile float64) time.Duration {
	target := uint64(float64(total) * quantile)
	if target < 1 {
		target = 1
	}
	var seen uint64
	for i := range buckets {
		seen += buckets[i].Load()
		if seen >= target {
			if i >= len(latencyBoundaries) {
				return latencyBoundaries[len(latencyBoundaries)-1]
			}
			return latencyBoundaries[i]
		}
	}
	return 0
}

func bucketTotal(buckets *[8]atomic.Uint64) uint64 {
	var total uint64
	for i := range buckets {
		total += buckets[i].Load()
	}
	return total
}

func (m *Metrics) Prometheus() string {
	lines := []string{
		fmt.Sprintf("delivery_events_accepted_total %d", m.accepted.Load()),
		fmt.Sprintf("delivery_attempts_total %d", m.attempts.Load()),
		fmt.Sprintf("delivery_delivered_total %d", m.delivered.Load()),
		fmt.Sprintf("delivery_retried_total %d", m.retried.Load()),
		fmt.Sprintf("delivery_dlq_total %d", m.deadLettered.Load()),
		fmt.Sprintf("delivery_rate_limited_total %d", m.rateLimited.Load()),
		fmt.Sprintf("delivery_breaker_open_total %d", m.breakerOpen.Load()),
		fmt.Sprintf("delivery_http_429_total %d", m.responses429.Load()),
		fmt.Sprintf("delivery_in_flight %d", m.inFlight.Load()),
	}
	m.mu.Lock()
	tenants := make([]string, 0, len(m.tenants))
	statsByTenant := make(map[string]*tenantStats, len(m.tenants))
	for tenant := range m.tenants {
		tenants = append(tenants, tenant)
		statsByTenant[tenant] = m.tenants[tenant]
	}
	endpoints := make([]string, 0, len(m.endpoints))
	endpointStatsByID := make(map[string]*endpointStats, len(m.endpoints))
	for endpoint, stats := range m.endpoints {
		endpoints = append(endpoints, endpoint)
		endpointStatsByID[endpoint] = stats
	}
	sort.Strings(tenants)
	sort.Strings(endpoints)
	m.mu.Unlock()
	for _, tenant := range tenants {
		stats := statsByTenant[tenant]
		snapshot := snapshotFromStats(tenant, stats)
		lines = append(lines,
			fmt.Sprintf("delivery_tenant_accepted_total{tenant=%q} %d", tenant, stats.accepted.Load()),
			fmt.Sprintf("delivery_tenant_delivered_total{tenant=%q} %d", tenant, stats.delivered.Load()),
			fmt.Sprintf("delivery_tenant_retried_total{tenant=%q} %d", tenant, stats.retried.Load()),
			fmt.Sprintf("delivery_tenant_dlq_total{tenant=%q} %d", tenant, stats.deadLettered.Load()),
			fmt.Sprintf("delivery_tenant_ready{tenant=%q} %d", tenant, stats.ready.Load()),
			fmt.Sprintf("delivery_tenant_blocked_keys{tenant=%q} %d", tenant, stats.blocked.Load()),
			fmt.Sprintf("delivery_tenant_latency_p50_ms{tenant=%q} %d", tenant, snapshot.P50Latency.Milliseconds()),
			fmt.Sprintf("delivery_tenant_latency_p95_ms{tenant=%q} %d", tenant, snapshot.P95Latency.Milliseconds()),
			fmt.Sprintf("delivery_tenant_scheduler_wait_p50_ms{tenant=%q} %d", tenant, quantileBuckets(&stats.schedulerWait, bucketTotal(&stats.schedulerWait), 0.50).Milliseconds()),
			fmt.Sprintf("delivery_tenant_scheduler_wait_p95_ms{tenant=%q} %d", tenant, quantileBuckets(&stats.schedulerWait, bucketTotal(&stats.schedulerWait), 0.95).Milliseconds()),
			fmt.Sprintf("delivery_tenant_oldest_event_age_seconds{tenant=%q} %d", tenant, stats.oldestAgeSeconds.Load()),
		)
	}
	for _, endpoint := range endpoints {
		stats := endpointStatsByID[endpoint]
		requests := stats.requests.Load()
		lines = append(lines,
			fmt.Sprintf("delivery_endpoint_requests_total{endpoint=%q} %d", endpoint, requests),
			fmt.Sprintf("delivery_endpoint_http_429_total{endpoint=%q} %d", endpoint, stats.responses429.Load()),
			fmt.Sprintf("delivery_endpoint_latency_p95_ms{endpoint=%q} %d", endpoint, quantileBuckets(&stats.latency, requests, 0.95).Milliseconds()),
		)
		state := "unknown"
		if value := stats.breakerState.Load(); value != nil {
			state, _ = value.(string)
		}
		for _, possible := range []string{"closed", "open", "half-open", "unknown"} {
			value := 0
			if state == possible {
				value = 1
			}
			lines = append(lines, fmt.Sprintf("delivery_endpoint_breaker_state{endpoint=%q,state=%q} %d", endpoint, possible, value))
		}
	}
	result := ""
	for _, line := range lines {
		result += line + "\n"
	}
	return result
}
