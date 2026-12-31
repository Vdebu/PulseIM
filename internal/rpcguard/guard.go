// Package rpcguard bounds process-local dependency calls without queuing them.
// It owns no transport, background goroutines, or retry logic.
package rpcguard

import (
	"context"
	"errors"
	"sync"
	"time"
)

type Policy struct {
	MaxInFlight      int
	FailureThreshold int
	OpenFor          time.Duration
}

func DefaultPolicy() Policy {
	return Policy{MaxInFlight: 16, FailureThreshold: 3, OpenFor: 2 * time.Second}
}

func (p Policy) Validate() error {
	if p.MaxInFlight < 1 || p.MaxInFlight > 64 || p.FailureThreshold < 1 || p.FailureThreshold > 20 ||
		p.OpenFor < 100*time.Millisecond || p.OpenFor > 30*time.Second {
		return errors.New("invalid RPC guard policy")
	}
	return nil
}

type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half_open"
)

type Rejection string

const (
	Accepted        Rejection = ""
	RejectCircuit   Rejection = "circuit"
	RejectCapacity  Rejection = "capacity"
	RejectAbandoned Rejection = "caller_abandoned"
)

type Outcome uint8

const (
	Success Outcome = iota + 1
	BusinessRejection
	DependencyFailure
	DependencyTimeout
	RemoteOverload
	CallerAbandoned
)

// Snapshot contains only aggregate process-local measurements. Timeout is a
// subset of DependencyFailures. No request keys or identity data are retained.
type Snapshot struct {
	State               State  `json:"state"`
	ProbeEligible       bool   `json:"probe_eligible"`
	MaxInFlight         int    `json:"max_in_flight"`
	FailureThreshold    int    `json:"failure_threshold"`
	OpenForMS           int64  `json:"open_for_ms"`
	InFlight            int    `json:"in_flight"`
	PeakInFlight        int    `json:"peak_in_flight"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	Admitted            uint64 `json:"admitted"`
	Completed           uint64 `json:"completed"`
	Succeeded           uint64 `json:"succeeded"`
	BusinessRejections  uint64 `json:"business_rejections"`
	DependencyFailures  uint64 `json:"dependency_failures"`
	DependencyTimeouts  uint64 `json:"dependency_timeouts"`
	RemoteOverloads     uint64 `json:"remote_overloads"`
	CallerAbandoned     uint64 `json:"caller_abandoned"`
	RejectedCircuit     uint64 `json:"rejected_circuit"`
	RejectedCapacity    uint64 `json:"rejected_capacity"`
	RejectedAbandoned   uint64 `json:"rejected_abandoned"`
	Opened              uint64 `json:"opened"`
	HalfOpened          uint64 `json:"half_opened"`
	Recovered           uint64 `json:"recovered"`
	ElapsedNS           uint64 `json:"elapsed_ns"`
}

type Guard struct {
	mu         sync.Mutex
	policy     Policy
	now        func() time.Time
	generation uint64
	openUntil  time.Time
	stats      Snapshot
}

func New(policy Policy) (*Guard, error) {
	return newGuard(policy, time.Now)
}

func newGuard(policy Policy, now func() time.Time) (*Guard, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &Guard{
		policy: policy, now: now,
		stats: Snapshot{State: Closed, MaxInFlight: policy.MaxInFlight,
			FailureThreshold: policy.FailureThreshold, OpenForMS: policy.OpenFor.Milliseconds()},
	}, nil
}

// Permit is single-use and always releases a local slot exactly once. The
// generation prevents late completions from a previous state altering the
// current circuit (they still contribute to measurement counters).
// Call Finish once after all transport/response validation; defer it.
type Permit struct {
	guard      *Guard
	generation uint64
	started    time.Time
	once       sync.Once
}

// Acquire never queues. A cooldown merely makes a probe eligible; the next
// admitted application request becomes the sole half-open probe.
func (g *Guard) Acquire(ctx context.Context) (*Permit, Rejection) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ctx.Err() != nil {
		g.stats.RejectedAbandoned++
		return nil, RejectAbandoned
	}
	now := g.now()
	if g.stats.State == HalfOpen || (g.stats.State == Open && now.Before(g.openUntil)) {
		g.stats.RejectedCircuit++
		return nil, RejectCircuit
	}
	if g.stats.InFlight >= g.policy.MaxInFlight {
		g.stats.RejectedCapacity++
		return nil, RejectCapacity
	}
	if g.stats.State == Open {
		g.stats.State = HalfOpen
		g.stats.HalfOpened++
		g.generation++
	}
	g.stats.Admitted++
	g.stats.InFlight++
	g.stats.PeakInFlight = max(g.stats.PeakInFlight, g.stats.InFlight)
	return &Permit{guard: g, generation: g.generation, started: now}, Accepted
}

func (p *Permit) Finish(outcome Outcome) {
	p.once.Do(func() { p.guard.finish(p, outcome) })
}

func (g *Guard) open(now time.Time) {
	g.stats.State = Open
	g.stats.Opened++
	g.openUntil = now.Add(g.policy.OpenFor)
	g.generation++
}

func (g *Guard) finish(p *Permit, outcome Outcome) {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	g.stats.InFlight--
	g.stats.Completed++
	if elapsed := now.Sub(p.started); elapsed > 0 {
		g.stats.ElapsedNS += uint64(elapsed)
	}
	switch outcome {
	case Success:
		g.stats.Succeeded++
	case BusinessRejection:
		g.stats.BusinessRejections++
	case DependencyTimeout:
		g.stats.DependencyTimeouts++
		g.stats.DependencyFailures++
	case RemoteOverload:
		g.stats.RemoteOverloads++
	case CallerAbandoned:
		g.stats.CallerAbandoned++
	default:
		g.stats.DependencyFailures++
	}
	if p.generation != g.generation {
		return
	}
	healthy := outcome == Success || outcome == BusinessRejection
	neutral := outcome == RemoteOverload || outcome == CallerAbandoned
	if g.stats.State == HalfOpen {
		if healthy {
			g.stats.State = Closed
			g.stats.Recovered++
			g.stats.ConsecutiveFailures = 0
			g.generation++
		} else {
			// A neutral probe does not establish recovery. Release it and
			// allow a later probe after cooldown, never get stuck half-open.
			g.open(now)
		}
		return
	}
	if g.stats.State != Closed || neutral {
		return
	}
	if healthy {
		g.stats.ConsecutiveFailures = 0
		return
	}
	g.stats.ConsecutiveFailures++
	if g.stats.ConsecutiveFailures >= g.policy.FailureThreshold {
		g.open(now)
	}
}

func (g *Guard) Snapshot() Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.ProbeEligible = s.State == Open && !g.now().Before(g.openUntil) && s.InFlight < g.policy.MaxInFlight
	return s
}
