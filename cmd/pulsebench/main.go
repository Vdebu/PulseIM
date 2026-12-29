package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/Vdebu/PulseIM/internal/loadtest"
)

func main() {
	var c loadtest.Config
	flag.StringVar(&c.URL, "url", "http://127.0.0.1:8080", "dedicated loopback benchmark server")
	flag.IntVar(&c.Clients, "clients", 20, "authenticated WebSocket clients")
	flag.IntVar(&c.Writers, "writers", 4, "concurrent HTTP senders")
	flag.IntVar(&c.Rooms, "rooms", 1, "public rooms to distribute writes over")
	flag.IntVar(&c.Messages, "messages", 100, "total messages (no retry)")
	flag.IntVar(&c.SetupWorkers, "setup-workers", 8, "max parallel registration and handshake workers")
	flag.DurationVar(&c.Drain, "drain", 5*time.Second, "maximum delivery drain after HTTP writers complete")
	timeout := flag.Duration("timeout", 3*time.Minute, "whole experiment timeout, including setup")
	flag.Parse()
	if *timeout < time.Second || *timeout > 15*time.Minute {
		fmt.Fprintln(os.Stderr, "timeout must be 1s–15m")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	report, err := loadtest.Run(ctx, c)
	if err != nil {
		report.Failure = err.Error()
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if e := encoder.Encode(report); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
	if err != nil {
		os.Exit(1)
	}
}
