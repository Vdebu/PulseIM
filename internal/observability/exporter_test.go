package observability

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain") || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("unexpected scrape response: %d %v", w.Code, w.Header())
	}
	return w.Body.String()
}

func contains(t *testing.T, body, sample string) {
	t.Helper()
	if !strings.Contains(body, sample) {
		t.Fatalf("missing metric sample %q", sample)
	}
}

func TestGatewayRouteMetricsBoundedLabels(t *testing.T) {
	app := chat.NewServer(chat.NewMemoryStore())
	g := NewGateway(app, nil, nil, nil, nil)
	h := app.HandlerWithMiddleware(g.Middleware)
	// Different room IDs, methods and query parameters map to one registered
	// handler template, not one time series per request.
	for _, path := range []string{"/api/rooms/121212/messages?client_id=secret-one", "/api/rooms/929292/messages?token=secret-two", "/api/ws", "/api/unknown-secret-path"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if path != "/api/unknown-secret-path" && w.Code != 401 {
			t.Fatalf("unexpected auth response: %d", w.Code)
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/health", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	body := scrape(t, g.Handler())
	contains(t, body, `pulseim_http_requests_total{code="401",route="GET /api/rooms/{id}/messages"} 2`)
	contains(t, body, `pulseim_http_request_duration_seconds_count{route="GET /api/rooms/{id}/messages"} 2`)
	contains(t, body, `pulseim_http_requests_total{code="200",route="GET /api/health"} 1`)
	contains(t, body, `pulseim_http_in_flight{route="GET /api/rooms/{id}/messages"} 0`)
	contains(t, body, `pulseim_ws_connections 0`)
	for _, forbidden := range []string{"route=\"GET /api/rooms/121212", "route=\"GET /api/rooms/929292", "secret-one", "secret-two", "unknown-secret-path", "GET /api/ws", "pulseim_db_connections_max", "pulseim_outbox_pending", "pulseim_rpc_circuit_state"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("unexpected label or disabled metric %q", forbidden)
		}
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{{"POST", "/metrics", 405}, {"GET", "/api/health", 404}} {
		w := httptest.NewRecorder()
		g.Handler().ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.status {
			t.Fatal(w.Code)
		}
	}
}

func TestMetricsSnapshotsAndUnits(t *testing.T) {
	r := prometheus.NewRegistry()
	registerDB(r, func() chat.BenchmarkDBStats {
		return chat.BenchmarkDBStats{MaxOpen: 4, Open: 3, Idle: 1, InUse: 2, WaitCount: 7, WaitNanos: 250000000}
	})
	registerRPC(r, func() rpcguard.Snapshot {
		return rpcguard.Snapshot{State: rpcguard.Open, Admitted: 3, Completed: 3, DependencyFailures: 3, DependencyTimeouts: 1, ElapsedNS: 1500000000, Opened: 1}
	})
	registerDelivery(r, func() chat.DeliveryCounters {
		return chat.DeliveryCounters{PublishConfirmed: 4, PublishElapsedNS: 750000000, AckSent: 3}
	})
	registerCluster(r, func() cluster.Stats { return cluster.Stats{Subscribed: true, Received: 3} })
	body := scrape(t, scrapeHandler(r))
	for _, line := range []string{`pulseim_db_connections_max 4`, `pulseim_db_wait_total 7`, `pulseim_db_wait_seconds_total 0.25`, `pulseim_rpc_circuit_state{state="open"} 1`, `pulseim_rpc_circuit_state{state="closed"} 0`, `pulseim_rpc_circuit_state{state="half_open"} 0`, `pulseim_rpc_client_elapsed_seconds_total 1.5`, `pulseim_rpc_client_dependency_timeouts_total 1`, `pulseim_mq_publish_confirmed_total 4`, `pulseim_mq_publish_seconds_total 0.75`, `pulseim_mq_ack_sent_total 3`, `pulseim_redis_subscribed 1`} {
		contains(t, body, line)
	}
}

func TestOutboxSamplerFailureOmissionAndRecovery(t *testing.T) {
	calls := 0
	fail := false
	s := &backlogSampler{query: func(ctx context.Context) (chat.OutboxBacklog, error) {
		calls++
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > sampleTimeout {
			t.Fatal("query missing bounded deadline")
		}
		if fail {
			return chat.OutboxBacklog{}, errors.New("synthetic unavailable")
		}
		return chat.OutboxBacklog{Pending: 3, Ready: 2, Delayed: 1, OldestPendingMS: 2500}, nil
	}}
	r := prometheus.NewRegistry()
	r.MustRegister(newBacklogCollector(s))
	h := scrapeHandler(r)
	body := scrape(t, h)
	contains(t, body, "pulseim_outbox_sample_success 0")
	if strings.Contains(body, "pulseim_outbox_pending ") || calls != 0 {
		t.Fatal("scrape queried DB or invented initial backlog")
	}
	s.sample(context.Background())
	body = scrape(t, h)
	contains(t, body, "pulseim_outbox_pending 3")
	contains(t, body, "pulseim_outbox_oldest_pending_seconds 2.5")
	contains(t, body, "pulseim_outbox_sample_success 1")
	last := s.snapshot().lastSuccess
	fail = true
	s.sample(context.Background())
	body = scrape(t, h)
	contains(t, body, "pulseim_outbox_sample_success 0")
	contains(t, body, "pulseim_outbox_sample_errors_total 1")
	if strings.Contains(body, "pulseim_outbox_pending ") || s.snapshot().lastSuccess != last {
		t.Fatal("stale backlog advertised as fresh")
	}
	fail = false
	s.sample(context.Background())
	body = scrape(t, h)
	contains(t, body, "pulseim_outbox_pending 3")
	contains(t, body, "pulseim_outbox_sample_success 1")
	if calls != 3 {
		t.Fatal("scrapes must never invoke query")
	}
}

func TestRPCServerMetricsAndConcurrentScrapes(t *testing.T) {
	m := NewMessage(nil, 2)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = m.Interceptor(context.Background(), nil, nil, func(context.Context, any) (any, error) {
				return nil, status.Error(codes.ResourceExhausted, "synthetic")
			})
		}()
	}
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.registry.Gather()
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	_, _ = m.Interceptor(context.Background(), nil, nil, func(context.Context, any) (any, error) { return nil, nil })
	body := scrape(t, m.Handler())
	contains(t, body, `pulseim_rpc_server_requests_total{code="ResourceExhausted"} 20`)
	contains(t, body, `pulseim_rpc_server_requests_total{code="OK"} 1`)
	contains(t, body, "pulseim_rpc_server_duration_seconds_count 21")
	contains(t, body, "pulseim_rpc_server_in_flight 0")
	contains(t, body, "pulseim_rpc_server_max_admitted 2")
}

func TestMetricsListenerConfiguration(t *testing.T) {
	for _, addr := range []string{"", "127.0.0.1:0", "127.0.0.1:19090", "[::1]:0"} {
		if err := ValidateAddress(addr); err != nil {
			t.Fatal(err)
		}
	}
	for _, addr := range []string{"localhost:9090", "0.0.0.0:9090", "[::]:9090", "192.168.0.1:9090", "127.0.0.1:09090", "127.0.0.1:65536", "127.0.0.1:-1"} {
		if ValidateAddress(addr) == nil {
			t.Fatalf("accepted unsafe address %s", addr)
		}
	}
}
