// Package loadtest drives a dedicated loopback PulseIM benchmark server. It
// measures the existing network paths, not direct calls to the store.
package loadtest

import (
	"errors"
	"net"
	"net/url"
	"strings"
	"time"
)

type Config struct {
	URL          string        `json:"-"`
	Clients      int           `json:"clients"`
	Writers      int           `json:"writers"`
	Rooms        int           `json:"rooms"`
	Messages     int           `json:"messages"`
	SetupWorkers int           `json:"setup_workers"`
	Drain        time.Duration `json:"drain_ns"`
}

func (c Config) Validate() error {
	u, err := url.Parse(c.URL)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Port() == "" || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return errors.New("url must be http://<literal loopback IP>:<port>")
	}
	if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() {
		return errors.New("only literal loopback targets are allowed")
	}
	if c.Clients < 1 || c.Clients > 1000 || c.Writers < 1 || c.Writers > c.Clients || c.Rooms < 1 || c.Rooms > c.Writers || c.Messages < c.Rooms || c.Messages > 100000 || int64(c.Clients)*int64(c.Messages) > 2000000 {
		return errors.New("require 1–1000 clients, 1–clients writers, 1–writers rooms, rooms–100000 messages, at most 2 million deliveries")
	}
	if c.SetupWorkers < 1 || c.SetupWorkers > 32 || c.Drain < time.Second || c.Drain > time.Minute {
		return errors.New("setup workers must be 1–32 and drain 1s–1m")
	}
	return nil
}

func (c Config) base() string { return strings.TrimRight(c.URL, "/") }
