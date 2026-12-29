package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/web"
)

func main() {
	addr := os.Getenv("PULSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	dsn := os.Getenv("DATABASE_URL")
	if benchmarkEnabled() {
		if err := validateBenchmark(addr, dsn, os.Getenv("TEST_DATABASE_URL")); err != nil {
			slog.Error("unsafe benchmark configuration", "error", err)
			os.Exit(1)
		}
	}
	var store chat.Store
	if dsn != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		db, err := chat.OpenPostgres(ctx, dsn)
		cancel()
		if err != nil {
			slog.Error("postgres unavailable", "error", err)
			os.Exit(1)
		}
		defer db.Close()
		store = db
		slog.Info("using PostgreSQL")
	} else {
		store = chat.NewMemoryStore()
		slog.Warn("demo memory mode; data is lost on restart")
	}
	mux := http.NewServeMux()
	app := chat.NewServer(store)
	mux.Handle("/api/", app.Handler())
	if benchmarkEnabled() {
		mux.Handle("/internal/benchmark", app.BenchmarkHandler())
		slog.Info("benchmark diagnostics enabled on loopback")
	}
	mux.Handle("/", web.Handler())
	server := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 90 * time.Second, MaxHeaderBytes: 16 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go app.CleanupSessions(ctx)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("PulseIM listening", "address", addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server failed", "error", err)
		os.Exit(1)
	}
}
