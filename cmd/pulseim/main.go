package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/messagerpc"
	"github.com/Vdebu/PulseIM/internal/mq"
	"github.com/Vdebu/PulseIM/internal/observability"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/Vdebu/PulseIM/internal/web"
)

func main() {
	metricsAddr := os.Getenv("PULSE_METRICS_ADDR")
	if err := observability.ValidateAddress(metricsAddr); err != nil {
		slog.Error("invalid metrics configuration", "error", err)
		os.Exit(1)
	}
	addr := os.Getenv("PULSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	dsn := os.Getenv("DATABASE_URL")
	mqConfig := mq.Config{URL: os.Getenv("PULSE_AMQP_URL"), Queue: os.Getenv("PULSE_MQ_QUEUE")}
	queued := mqConfig.URL != ""
	var deliveryWorkers mq.Workers
	if queued {
		var err error
		deliveryWorkers, err = mq.ParseWorkers(os.Getenv("PULSE_MQ_RELAY_WORKERS"), os.Getenv("PULSE_MQ_CONSUMER_WORKERS"))
		if err != nil {
			slog.Error("invalid MQ worker configuration", "error", err)
			os.Exit(1)
		}
		if dsn == "" {
			slog.Error("RabbitMQ requires PostgreSQL")
			os.Exit(1)
		}
		if err := mqConfig.Validate(); err != nil {
			slog.Error("invalid RabbitMQ configuration", "error", err)
			os.Exit(1)
		}
	} else if mqConfig.Queue != "" {
		slog.Error("PULSE_MQ_QUEUE requires PULSE_AMQP_URL")
		os.Exit(1)
	}
	targetedMode := os.Getenv("PULSE_CLUSTER_TARGETED")
	if targetedMode != "" && targetedMode != "0" && targetedMode != "1" {
		slog.Error("PULSE_CLUSTER_TARGETED must be 0 or 1")
		os.Exit(1)
	}
	redisConfig := cluster.Config{URL: os.Getenv("PULSE_REDIS_URL"), Namespace: os.Getenv("PULSE_REDIS_NAMESPACE"), Targeted: targetedMode == "1"}
	clustered := redisConfig.URL != ""
	clusterDiagnostics := os.Getenv("PULSE_CLUSTER_DIAGNOSTICS") == "1"
	if (clustered && (!queued || benchmarkEnabled())) || (!clustered && (redisConfig.Namespace != "" || redisConfig.Targeted)) {
		slog.Error("Redis routing requires RabbitMQ/outbox and is not supported by the single-node benchmark")
		os.Exit(1)
	}
	if clusterDiagnostics && (!clustered || !isLoopbackListener(addr)) {
		slog.Error("cluster diagnostics require Redis routing and a literal loopback listener")
		os.Exit(1)
	}
	var bus *cluster.Bus
	var presence *cluster.Presence
	if clustered {
		var err error
		bus, err = cluster.New(redisConfig)
		if err != nil {
			slog.Error("invalid Redis routing configuration", "error", err)
			os.Exit(1)
		}
		defer bus.Close()
		presence, err = bus.NewPresence()
		if err != nil {
			slog.Error("cannot initialize gateway presence", "error", err)
			os.Exit(1)
		}
	}
	diagnostics := os.Getenv("PULSE_MQ_DIAGNOSTICS") == "1"
	if diagnostics && (!queued || !isLoopbackListener(addr)) {
		slog.Error("MQ diagnostics require queued mode and a literal loopback listener")
		os.Exit(1)
	}
	if benchmarkEnabled() {
		if queued {
			if err := validateMQBenchmark(mqConfig.URL, os.Getenv("TEST_AMQP_URL"), mqConfig.Queue); err != nil {
				slog.Error("unsafe MQ benchmark configuration", "error", err)
				os.Exit(1)
			}
		}
		if err := validateBenchmark(addr, dsn, os.Getenv("TEST_DATABASE_URL")); err != nil {
			slog.Error("unsafe benchmark configuration", "error", err)
			os.Exit(1)
		}
	}
	messageAddr, messageToken := os.Getenv("PULSE_MESSAGE_RPC_ADDR"), os.Getenv("PULSE_MESSAGE_RPC_TOKEN")
	rpcDiagnostics := os.Getenv("PULSE_RPC_DIAGNOSTICS") == "1"
	if rpcDiagnostics && (messageAddr == "" || !isLoopbackListener(addr)) {
		slog.Error("RPC diagnostics require RPC mode and a literal loopback listener")
		os.Exit(1)
	}
	var messagePolicy rpcguard.Policy
	var rpcSnapshot func() rpcguard.Snapshot
	if messageAddr != "" {
		if !queued || benchmarkEnabled() {
			slog.Error("external message RPC requires PostgreSQL outbox and RabbitMQ; benchmark mode is unsupported")
			os.Exit(1)
		}
		if err := messagerpc.ValidateConfig(messageAddr, messageToken, false); err != nil {
			slog.Error("invalid message RPC configuration", "error", err)
			os.Exit(1)
		}
		var err error
		messagePolicy, err = messagerpc.ParseClientPolicy(os.Getenv("PULSE_RPC_CLIENT_MAX_INFLIGHT"), os.Getenv("PULSE_RPC_FAILURE_THRESHOLD"), os.Getenv("PULSE_RPC_COOLDOWN_MS"))
		if err != nil {
			slog.Error("invalid message RPC policy", "error", err)
			os.Exit(1)
		}
	} else if messageToken != "" {
		slog.Error("PULSE_MESSAGE_RPC_TOKEN requires PULSE_MESSAGE_RPC_ADDR in the gateway")
		os.Exit(1)
	}
	var store chat.Store
	var pg *chat.PostgresStore
	if dsn != "" {
		pool, err := chat.ParsePostgresPoolConfig(os.Getenv("PULSE_DB_MAX_OPEN_CONNS"), os.Getenv("PULSE_DB_MAX_IDLE_CONNS"))
		if err != nil {
			slog.Error("invalid PostgreSQL connection budget", "error", err)
			os.Exit(1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		db, err := chat.OpenPostgresConfigured(ctx, dsn, queued, pool)
		cancel()
		if err != nil {
			slog.Error("postgres unavailable", "error", err)
			os.Exit(1)
		}
		defer db.Close()
		store = db
		pg = db
		slog.Info("using PostgreSQL", "db_max_open", pool.MaxOpen, "db_max_idle", pool.MaxIdle)
	} else {
		store = chat.NewMemoryStore()
		slog.Warn("demo memory mode; data is lost on restart")
	}
	mux := http.NewServeMux()
	app := chat.NewServer(store)
	if clustered {
		var err error
		app, err = chat.NewClusterServer(pg, bus, presence)
		if err != nil {
			slog.Error("cluster setup failed", "error", err)
			os.Exit(1)
		}
		if clusterDiagnostics {
			mux.HandleFunc("GET /internal/cluster", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				_ = json.NewEncoder(w).Encode(struct {
					cluster.Stats
					Presence cluster.PresenceStats `json:"presence"`
				}{Stats: bus.Snapshot(), Presence: presence.Snapshot()})
			})
		}
	}
	if messageAddr != "" {
		client, err := messagerpc.DialWithPolicy(messageAddr, messageToken, messagePolicy)
		if err != nil {
			slog.Error("invalid message RPC configuration", "error", err)
			os.Exit(1)
		}
		defer client.Close()
		rpcSnapshot = client.Snapshot
		if err := app.UseMessageWriter(client); err != nil {
			slog.Error("message RPC setup failed", "error", err)
			os.Exit(1)
		}
		if rpcDiagnostics {
			mux.Handle("/internal/rpc", client.DiagnosticsHandler())
		}
		slog.Info("external message write service enabled", "address", messageAddr, "max_in_flight", messagePolicy.MaxInFlight)
	}
	metrics := &chat.DeliveryMetrics{}
	var exporter *observability.Gateway
	if metricsAddr != "" {
		var delivery *chat.DeliveryMetrics
		if queued {
			delivery = metrics
		}
		var redisSnapshot func() cluster.Stats
		if bus != nil {
			redisSnapshot = bus.Snapshot
		}
		exporter = observability.NewGateway(app, pg, delivery, rpcSnapshot, redisSnapshot)
		metricsListener, err := observability.Listen(metricsAddr, exporter.Handler())
		if err != nil {
			slog.Error("metrics listener failed", "error", err)
			os.Exit(1)
		}
		defer metricsListener.Close()
		slog.Info("metrics listening", "address", metricsListener.Addr)
		mux.Handle("/api/", app.HandlerWithMiddleware(exporter.Middleware))
	} else {
		mux.Handle("/api/", app.Handler())
	}
	if benchmarkEnabled() {
		mux.Handle("/internal/benchmark", app.DiagnosticsHandler(metrics))
		slog.Info("benchmark diagnostics enabled on loopback")
	}
	if diagnostics {
		mux.Handle("/internal/mq", app.DiagnosticsHandler(metrics))
		slog.Info("aggregate MQ diagnostics enabled on loopback")
	}
	mux.Handle("/", web.Handler())
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		slog.Error("HTTP listener failed", "error", err)
		os.Exit(1)
	}
	defer listener.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var workers sync.WaitGroup
	if exporter != nil {
		workers.Add(1)
		go func() { defer workers.Done(); exporter.Run(ctx) }()
	}
	if clustered {
		workers.Add(2)
		go func() {
			defer workers.Done()
			bus.Run(ctx, app.HandleClusterNotice, app.ClusterResync)
		}()
		go func() {
			defer workers.Done()
			presence.Run(ctx, app.LocalOnlineUsers)
		}()
		slog.Info("Redis cross-gateway notification routing enabled")
	}
	if queued {
		// Connection to RabbitMQ is asynchronous: a broker outage does not
		// prevent SQL commits or history recovery. No direct-send fallback.
		workers.Add(1)
		go func() {
			defer workers.Done()
			if err := mq.RunDelivery(ctx, mqConfig, deliveryWorkers, pg, app.HandleOutbox, metrics); err != nil {
				slog.Error("MQ worker pool configuration rejected", "error", err)
			}
		}()
		slog.Info("message outbox and RabbitMQ delivery enabled", "relays", deliveryWorkers.Relays, "consumers", deliveryWorkers.Consumers)
	}
	defer func() { stop(); workers.Wait() }()
	go app.CleanupSessions(ctx)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("PulseIM listening", "address", listener.Addr().String())
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}
