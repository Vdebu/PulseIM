package main

import (
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
)

// Benchmark diagnostics are never mounted on a normal server. Reject
// wildcard/public interfaces and non-test databases before opening storage.
func validateBenchmark(addr, dsn, testDSN string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("benchmark mode requires a literal loopback PULSE_ADDR")
	}
	if dsn == "" {
		return nil
	}
	if dsn != testDSN {
		return errors.New("benchmark mode requires DATABASE_URL equal to TEST_DATABASE_URL")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || !strings.HasSuffix(strings.TrimPrefix(u.Path, "/"), "_test") {
		return errors.New("benchmark mode requires a dedicated PostgreSQL database ending in _test")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return errors.New("benchmark mode requires a loopback PostgreSQL host")
	}
	// lib/pq URL parameters can override connection options. Prevent an
	// apparent test URL from silently targeting another database or host.
	params, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return errors.New("invalid benchmark DSN query")
	}
	for key, values := range params {
		if len(values) != 1 {
			return errors.New("duplicate benchmark DSN query parameter")
		}
		switch key {
		case "sslmode", "connect_timeout":
		default:
			return errors.New("unsupported benchmark DSN query parameter")
		}
	}
	// Avoid lib/pq environment defaults silently filling connection options.
	if u.User == nil || u.User.Username() == "" || u.Port() == "" {
		return errors.New("benchmark DSN must specify username and port")
	}
	return nil
}

func benchmarkEnabled() bool { return os.Getenv("PULSE_BENCHMARK") == "1" }
