package observability

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newRegistry() *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return r
}

var latencyBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10}

type Gateway struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	inFlight *prometheus.GaugeVec
	backlog  *backlogSampler
}

// Optional sources are nil when the corresponding dependency is disabled.
func NewGateway(app *chat.Server, db *chat.PostgresStore, delivery *chat.DeliveryMetrics, rpc func() rpcguard.Snapshot, redis func() cluster.Stats) *Gateway {
	r := newRegistry()
	g := &Gateway{registry: r,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pulseim_http_requests_total", Help: "Completed registered REST API requests by route and HTTP code."}, []string{"route", "code"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "pulseim_http_request_duration_seconds", Help: "Registered REST API handler duration in seconds, including authentication; excludes WebSockets.", Buckets: latencyBuckets}, []string{"route"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "pulseim_http_in_flight", Help: "Registered REST API requests currently in flight."}, []string{"route"}),
	}
	r.MustRegister(g.requests, g.duration, g.inFlight)
	registerConnections(r, app.ConnectionSnapshot)
	if db != nil {
		registerDB(r, db.DatabaseSnapshot)
	}
	if delivery != nil && db != nil {
		registerDelivery(r, delivery.Snapshot)
		g.backlog = &backlogSampler{query: db.OutboxBacklog}
		r.MustRegister(newBacklogCollector(g.backlog))
	}
	if rpc != nil {
		registerRPC(r, rpc)
	}
	if redis != nil {
		registerCluster(r, redis)
	}
	return g
}

// The only route label accepted here comes from the fixed chat route
// registration. Neither actual path segments nor request data are labels.
func (g *Gateway) Middleware(pattern string, next http.Handler) http.Handler {
	labels := prometheus.Labels{"route": pattern}
	counted := promhttp.InstrumentHandlerCounter(g.requests.MustCurryWith(labels), next)
	timed := promhttp.InstrumentHandlerDuration(g.duration.MustCurryWith(labels), counted)
	return promhttp.InstrumentHandlerInFlight(g.inFlight.WithLabelValues(pattern), timed)
}

func (g *Gateway) Run(ctx context.Context) {
	if g.backlog != nil {
		g.backlog.Run(ctx)
	}
}
func (g *Gateway) Handler() http.Handler { return scrapeHandler(g.registry) }

type Message struct {
	registry *prometheus.Registry
	requests *prometheus.CounterVec
	duration prometheus.Histogram
	inFlight prometheus.Gauge
}

func NewMessage(db *chat.PostgresStore, limit int) *Message {
	r := newRegistry()
	m := &Message{registry: r,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "pulseim_rpc_server_requests_total", Help: "Completed message RPC server calls by gRPC status code, including auth and admission rejection."}, []string{"code"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "pulseim_rpc_server_duration_seconds", Help: "Duration of unary message RPC processing in seconds.", Buckets: latencyBuckets}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{Name: "pulseim_rpc_server_in_flight", Help: "Unary RPC handlers currently active, including admission checks."}),
	}
	r.MustRegister(m.requests, m.duration, m.inFlight, prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "pulseim_rpc_server_max_admitted", Help: "Configured message service admission limit."}, func() float64 { return float64(limit) }))
	if db != nil {
		registerDB(r, db.DatabaseSnapshot)
	}
	return m
}

func (m *Message) Interceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	m.inFlight.Inc()
	defer m.inFlight.Dec()
	start := time.Now()
	res, err := next(ctx, req)
	code := status.Code(err)
	if code > codes.Unauthenticated {
		code = codes.Unknown
	}
	m.requests.WithLabelValues(code.String()).Inc()
	m.duration.Observe(time.Since(start).Seconds())
	return res, err
}

func (m *Message) Handler() http.Handler { return scrapeHandler(m.registry) }

func scrapeHandler(reg *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{MaxRequestsInFlight: 2, Timeout: 3 * time.Second}))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

// Empty disables metrics. Explicit listeners accept only literal loopback
// addresses (including port 0 for OS allocation); no wildcard or DNS binding.
func ValidateAddress(addr string) error {
	if addr == "" {
		return nil
	}
	host, port, err := net.SplitHostPort(addr)
	n, numErr := strconv.Atoi(port)
	if err != nil || (host != "127.0.0.1" && host != "::1") || numErr != nil || n < 0 || n > 65535 || strconv.Itoa(n) != port {
		return errors.New("PULSE_METRICS_ADDR must be literal loopback host and port (0 allowed)")
	}
	return nil
}

type Listener struct {
	Addr   string
	server *http.Server
	done   chan struct{}
}

func Listen(addr string, handler http.Handler) (*Listener, error) {
	if err := ValidateAddress(addr); err != nil {
		return nil, err
	}
	if addr == "" {
		return nil, errors.New("metrics listener disabled")
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, errors.New("cannot bind local metrics listener")
	}
	s := &Listener{Addr: l.Addr().String(), server: &http.Server{Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8 << 10}, done: make(chan struct{})}
	go func() {
		defer close(s.done)
		if err := s.server.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("metrics listener stopped")
		}
	}()
	return s, nil
}

func (s *Listener) Close() { _ = s.server.Close(); <-s.done }
