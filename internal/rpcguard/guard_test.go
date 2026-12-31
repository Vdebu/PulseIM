package rpcguard

import (
	"context"
	"sync"
	"testing"
	"time"
)

func testGuard(t *testing.T, policy Policy, clock func() time.Time) *Guard {
	t.Helper()
	g, err := newGuard(policy, clock)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func mustAcquire(t *testing.T, g *Guard) *Permit {
	t.Helper()
	p, result := g.Acquire(context.Background())
	if result != Accepted || p == nil {
		t.Fatalf("unexpected rejection: %s", result)
	}
	return p
}

func mustReject(t *testing.T, g *Guard, want Rejection) {
	t.Helper()
	p, got := g.Acquire(context.Background())
	if p != nil || got != want {
		t.Fatalf("want %q; got %q", want, got)
	}
}

func TestCircuitSingleProbeAndStaleCompletion(t *testing.T) {
	now := time.Unix(100, 0)
	g := testGuard(t, Policy{MaxInFlight: 4, FailureThreshold: 2, OpenFor: time.Second}, func() time.Time { return now })
	stale := mustAcquire(t, g)
	mustAcquire(t, g).Finish(DependencyTimeout)
	mustAcquire(t, g).Finish(DependencyFailure)
	if s := g.Snapshot(); s.State != Open || s.Opened != 1 || s.ConsecutiveFailures != 2 || s.ProbeEligible {
		t.Fatalf("circuit failed to open: %+v", s)
	}
	mustReject(t, g, RejectCircuit)
	now = now.Add(time.Second)
	if s := g.Snapshot(); !s.ProbeEligible || s.State != Open {
		t.Fatalf("read-only snapshot must not claim the probe: %+v", s)
	}
	probe := mustAcquire(t, g)
	mustReject(t, g, RejectCircuit)
	stale.Finish(Success)
	if s := g.Snapshot(); s.State != HalfOpen || s.Recovered != 0 {
		t.Fatalf("late success changed newer state: %+v", s)
	}
	probe.Finish(CallerAbandoned)
	if g.Snapshot().State != Open {
		t.Fatal("neutral probe stuck half-open")
	}
	mustReject(t, g, RejectCircuit)
	now = now.Add(time.Second)
	failedProbe := mustAcquire(t, g)
	failedProbe.Finish(DependencyFailure)
	mustReject(t, g, RejectCircuit)
	now = now.Add(time.Second)
	healthyProbe := mustAcquire(t, g)
	healthyProbe.Finish(BusinessRejection)
	healthyProbe.Finish(DependencyFailure)
	s := g.Snapshot()
	if s.State != Closed || s.Opened != 3 || s.HalfOpened != 3 || s.Recovered != 1 ||
		s.ConsecutiveFailures != 0 || s.DependencyFailures != 3 || s.DependencyTimeouts != 1 ||
		s.CallerAbandoned != 1 || s.InFlight != 0 || s.Admitted != 6 || s.Completed != s.Admitted {
		t.Fatalf("unexpected final counters: %+v", s)
	}
}

func TestCapacityConcurrentAccounting(t *testing.T) {
	const calls, slots = 64, 8
	g := testGuard(t, Policy{MaxInFlight: slots, FailureThreshold: 3, OpenFor: time.Second}, time.Now)
	type result struct {
		permit *Permit
		reject Rejection
	}
	start, release := make(chan struct{}), make(chan struct{})
	results := make(chan result, calls)
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p, r := g.Acquire(context.Background())
			results <- result{p, r}
			if p != nil {
				<-release
				p.Finish(Success)
				p.Finish(DependencyFailure)
			}
		}()
	}
	close(start)
	var accepted, rejected int
	for i := 0; i < calls; i++ {
		r := <-results
		if r.reject == Accepted && r.permit != nil {
			accepted++
		} else if r.reject == RejectCapacity && r.permit == nil {
			rejected++
		}
	}
	during := g.Snapshot()
	close(release)
	wg.Wait()
	after := g.Snapshot()
	if accepted != slots || rejected != calls-slots || during.InFlight != slots ||
		after.InFlight != 0 || after.PeakInFlight != slots || after.Admitted != slots ||
		after.Completed != slots || after.Succeeded != slots || after.RejectedCapacity != calls-slots ||
		after.DependencyFailures != 0 || after.State != Closed {
		t.Fatalf("capacity/accounting: admitted=%d rejected=%d during=%+v after=%+v", accepted, rejected, during, after)
	}
}

func TestCallerOrOverloadDoesNotTripCircuit(t *testing.T) {
	g := testGuard(t, DefaultPolicy(), time.Now)
	mustAcquire(t, g).Finish(DependencyFailure)
	for i := 0; i < 10; i++ {
		mustAcquire(t, g).Finish(RemoteOverload)
		mustAcquire(t, g).Finish(CallerAbandoned)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p, r := g.Acquire(ctx); p != nil || r != RejectAbandoned {
		t.Fatal("canceled request admitted")
	}
	if s := g.Snapshot(); s.State != Closed || s.ConsecutiveFailures != 1 || s.RemoteOverloads != 10 ||
		s.CallerAbandoned != 10 || s.RejectedAbandoned != 1 {
		t.Fatalf("neutral outcome altered breaker: %+v", s)
	}
	mustAcquire(t, g).Finish(BusinessRejection)
	if s := g.Snapshot(); s.ConsecutiveFailures != 0 || s.State != Closed {
		t.Fatalf("business response did not establish liveness: %+v", s)
	}
}

func TestHalfOpenAdmitsExactlyOneConcurrentProbe(t *testing.T) {
	now := time.Unix(100, 0)
	g := testGuard(t, Policy{MaxInFlight: 16, FailureThreshold: 1, OpenFor: time.Second}, func() time.Time { return now })
	mustAcquire(t, g).Finish(DependencyFailure)
	now = now.Add(time.Second)
	const requests = 32
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make(chan *Permit, requests)
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			p, _ := g.Acquire(context.Background())
			results <- p
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var permits []*Permit
	for p := range results {
		if p != nil {
			permits = append(permits, p)
		}
	}
	if len(permits) != 1 || g.Snapshot().RejectedCircuit != requests-1 || g.Snapshot().State != HalfOpen {
		t.Fatalf("expected one half-open probe, got %d; %+v", len(permits), g.Snapshot())
	}
	permits[0].Finish(Success)
	if g.Snapshot().State != Closed || g.Snapshot().InFlight != 0 {
		t.Fatalf("probe did not release: %+v", g.Snapshot())
	}
}

func TestInvalidPolicy(t *testing.T) {
	for _, policy := range []Policy{
		{}, {MaxInFlight: 65, FailureThreshold: 3, OpenFor: time.Second},
		{MaxInFlight: 4, FailureThreshold: 21, OpenFor: time.Second},
		{MaxInFlight: 4, FailureThreshold: 3, OpenFor: time.Nanosecond},
	} {
		if _, err := New(policy); err == nil {
			t.Fatalf("accepted invalid policy: %+v", policy)
		}
	}
}
