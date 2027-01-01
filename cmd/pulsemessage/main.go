package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/messagerpc"
	"github.com/Vdebu/PulseIM/internal/observability"
	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		slog.Error("message service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	metricsAddr := os.Getenv("PULSE_METRICS_ADDR")
	if err := observability.ValidateAddress(metricsAddr); err != nil {
		return err
	}
	addr := os.Getenv("PULSE_MESSAGE_LISTEN")
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	token := os.Getenv("PULSE_MESSAGE_RPC_TOKEN")
	if err := messagerpc.ValidateConfig(addr, token, true); err != nil {
		return err
	}
	limit, err := messagerpc.ParseServerLimit(os.Getenv("PULSE_RPC_SERVER_MAX_INFLIGHT"))
	if err != nil {
		return err
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("message service requires DATABASE_URL with transactional outbox")
	}
	pool, err := chat.ParsePostgresPoolConfig(os.Getenv("PULSE_DB_MAX_OPEN_CONNS"), os.Getenv("PULSE_DB_MAX_IDLE_CONNS"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	store, err := chat.OpenPostgresConfigured(startup, dsn, true, pool)
	cancel()
	if err != nil {
		return errors.New("cannot initialize message service PostgreSQL")
	}
	defer store.Close()
	var observe grpc.UnaryServerInterceptor
	if metricsAddr != "" {
		exporter := observability.NewMessage(store, limit)
		metricsListener, err := observability.Listen(metricsAddr, exporter.Handler())
		if err != nil {
			return err
		}
		defer metricsListener.Close()
		slog.Info("metrics listening", "address", metricsListener.Addr)
		observe = exporter.Interceptor
	}
	server, err := messagerpc.NewServerWithObserver(store, token, limit, observe)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return errors.New("cannot bind local message RPC listener")
	}
	defer listener.Close()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			stopped := make(chan struct{})
			go func() { server.GracefulStop(); close(stopped) }()
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			select {
			case <-stopped:
			case <-timer.C:
				server.Stop()
			}
		case <-done:
		}
	}()
	slog.Info("message RPC listening", "address", listener.Addr().String(), "max_in_flight", limit, "db_max_open", pool.MaxOpen, "db_max_idle", pool.MaxIdle)
	if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return errors.New("message RPC listener failed")
	}
	return nil
}
