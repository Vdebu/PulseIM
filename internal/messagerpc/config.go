// Package messagerpc implements the first, deliberately local-only, internal
// RPC boundary. It is not an internet-facing transport or service mesh.
package messagerpc

import (
	"encoding/hex"
	"errors"
	"net"
	"strconv"
	"time"
)

const (
	DefaultTimeout = 3 * time.Second
	maxMessageSize = 16 << 10
	tokenHeader    = "pulse-service-token"
)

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
