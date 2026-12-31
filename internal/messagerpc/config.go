// Package messagerpc implements the first, deliberately local-only, internal
// RPC boundary. It is not an internet-facing transport or service mesh.
package messagerpc

import (
	"encoding/hex"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/Vdebu/PulseIM/internal/rpcguard"
)

const (
	DefaultTimeout     = 3 * time.Second
	maxMessageSize     = 16 << 10
	tokenHeader        = "pulse-service-token"
	defaultServerLimit = 16
)

// ParseClientPolicy accepts only bounded decimal configuration values.
func ParseClientPolicy(maxInFlight, threshold, cooldownMS string) (rpcguard.Policy, error) {
	p := rpcguard.DefaultPolicy()
	var err error
	if p.MaxInFlight, err = boundedSetting(maxInFlight, p.MaxInFlight, 1, 64, "PULSE_RPC_CLIENT_MAX_INFLIGHT"); err != nil {
		return rpcguard.Policy{}, err
	}
	if p.FailureThreshold, err = boundedSetting(threshold, p.FailureThreshold, 1, 20, "PULSE_RPC_FAILURE_THRESHOLD"); err != nil {
		return rpcguard.Policy{}, err
	}
	ms, err := boundedSetting(cooldownMS, int(p.OpenFor.Milliseconds()), 100, 30000, "PULSE_RPC_COOLDOWN_MS")
	if err != nil {
		return rpcguard.Policy{}, err
	}
	p.OpenFor = time.Duration(ms) * time.Millisecond
	return p, p.Validate()
}

func ParseServerLimit(raw string) (int, error) {
	return boundedSetting(raw, defaultServerLimit, 1, 64, "PULSE_RPC_SERVER_MAX_INFLIGHT")
}

func boundedSetting(raw string, fallback, lo, hi int, name string) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < lo || n > hi || strconv.Itoa(n) != raw {
		return 0, errors.New("invalid " + name)
	}
	return n, nil
}

func validateToken(token string) error {
	if len(token) != 64 {
		return errors.New("message RPC token must contain 64 hex characters")
	}
	if _, err := hex.DecodeString(token); err != nil {
		return errors.New("message RPC token must contain 64 hex characters")
	}
	return nil
}

// ValidateConfig validates both settings before opening a database or binding.
func ValidateConfig(addr, token string, listen bool) error {
	if err := ValidateAddress(addr, listen); err != nil {
		return err
	}
	return validateToken(token)
}

// ValidateAddress rejects DNS names, wildcard addresses, Unix sockets, and
// arbitrary gRPC resolver schemes. Port zero is allowed only for listeners.
func ValidateAddress(addr string, listen bool) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || (host != "127.0.0.1" && host != "::1") {
		return errors.New("message RPC address must be literal 127.0.0.1 or [::1]:port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 || (n == 0 && !listen) || strconv.Itoa(n) != port {
		return errors.New("invalid message RPC port")
	}
	return nil
}
