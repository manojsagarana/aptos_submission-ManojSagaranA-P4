package observability

import (
	"strings"
	"testing"
	"time"
)

func TestMetricsExposeTenantBreakdown(t *testing.T) {
	m := NewMetrics()
	m.Accepted("tenant-b")
	m.Delivered("tenant-b")
	m.SetTenantReady("tenant-b", 9)
	m.SchedulerWait("tenant-b", 2*time.Second)
	m.SetTenantOldestAge("tenant-b", 7*time.Second)
	output := m.Prometheus()
	for _, wanted := range []string{"delivery_events_accepted_total 1", "delivery_tenant_accepted_total{tenant=\"tenant-b\"} 1", "delivery_tenant_ready{tenant=\"tenant-b\"} 9", "delivery_tenant_oldest_event_age_seconds{tenant=\"tenant-b\"} 7"} {
		if !strings.Contains(output, wanted) {
			t.Fatalf("metrics missing %q:\n%s", wanted, output)
		}
	}
}

func TestMetricsResetTenantQueueState(t *testing.T) {
	m := NewMetrics()
	m.SetTenantReady("tenant-a", 4)
	m.SetTenantBlocked("tenant-a", 2)
	m.SetTenantOldestAge("tenant-a", time.Minute)
	m.ResetTenantQueueState()
	if snapshot := m.Snapshot("tenant-a"); snapshot.Ready != 0 || snapshot.BlockedKeys != 0 || snapshot.OldestAge != 0 {
		t.Fatalf("reset snapshot = %#v", snapshot)
	}
}

func TestMetricsSnapshotIncludesLatencyQuantiles(t *testing.T) {
	m := NewMetrics()
	accepted := time.Unix(100, 0)
	for i := 0; i < 20; i++ {
		m.DeliveredAt("tenant-a", accepted, accepted.Add(time.Duration(i+1)*time.Second))
	}
	snapshot := m.Snapshot("tenant-a")
	if snapshot.Delivered != 20 || snapshot.P50Latency == 0 || snapshot.P95Latency == 0 {
		t.Fatalf("snapshot = %#v", snapshot)
	}
}

func TestMetricsExposeEndpointLatencyAnd429s(t *testing.T) {
	m := NewMetrics()
	m.EndpointResult("endpoint-a", 429, 30*time.Second)
	m.SetEndpointBreaker("endpoint-a", "open")
	output := m.Prometheus()
	for _, wanted := range []string{
		`delivery_endpoint_requests_total{endpoint="endpoint-a"} 1`,
		`delivery_endpoint_http_429_total{endpoint="endpoint-a"} 1`,
		`delivery_endpoint_latency_p95_ms{endpoint="endpoint-a"}`,
		`delivery_endpoint_breaker_state{endpoint="endpoint-a",state="open"} 1`,
	} {
		if !strings.Contains(output, wanted) {
			t.Fatalf("metrics missing %q:\n%s", wanted, output)
		}
	}
}
