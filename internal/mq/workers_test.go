package mq

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
)

func TestWorkerLimits(t *testing.T) {
	for _, v := range []struct {
		relay, consumer string
		ok              bool
		w               Workers
	}{
		{"", "", true, Workers{4, 4}},
		{"1", "8", true, Workers{1, 8}},
		{"0", "4", false, Workers{}},
		{"4", "9", false, Workers{}},
		{"abc", "4", false, Workers{}},
		{"4", "-1", false, Workers{}},
	} {
		got, err := ParseWorkers(v.relay, v.consumer)
		if (err == nil) != v.ok || (v.ok && got != v.w) {
			t.Fatal(v, got, err)
		}
	}
}

func TestEventTrackerFailureAndCancellation(t *testing.T) {
	tracker := newEventTracker(2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner, err := tracker.acquire(ctx, "a")
	if err != nil || owner == nil {
		t.Fatal(err)
	}
	short, stop := context.WithCancel(ctx)
	stop()
	if f, err := tracker.acquire(short, "a"); f != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(f, err)
	}
	waiter := make(chan *flight, 1)
	go func() { f, _ := tracker.acquire(ctx, "a"); waiter <- f }()
	tracker.finish("a", owner, false)
	select {
	case f := <-waiter:
		if f == nil || f == owner {
			t.Fatal("failed owner incorrectly cached")
		}
		tracker.finish("a", f, true)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if f, err := tracker.acquire(ctx, "a"); err != nil || f != nil {
		t.Fatal("completed event not deduplicated", err)
	}
}

// Real RabbitMQ, two consumers. Hold the first handler until the other
// consumer has received the duplicate, proving neither early ACK nor
// concurrent fanout occurs. On failure the reservation is reusable.
func TestParallelConsumersDeduplicateInflight(t *testing.T) {
	for _, failFirst := range []bool{false, true} {
		name := "success"
		if failFirst {
			name = "owner_retry"
		}
		t.Run(name, func(t *testing.T) {
			c := rabbitConfig(t)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			m := &chat.DeliveryMetrics{}
			run, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			release := make(chan struct{})
			var calls atomic.Int32
			id := strings.Repeat("d", 32)
			go func() {
				defer close(done)
				runConsumerPool(run, c, 2, func(ctx context.Context, got string) error {
					if got != id {
						return chat.ErrNotFound
					}
					if calls.Add(1) == 1 {
						select {
						case <-release:
						case <-ctx.Done():
							return ctx.Err()
						}
						if failFirst {
							return errors.New("injected handler failure")
						}
					}
					return nil
				}, m)
			}()
			defer func() { stop(); <-done }()
			await := func(label string, f func() bool) {
				t.Helper()
				for !f() {
					if !pause(ctx, 10*time.Millisecond) {
						t.Fatal(label, ctx.Err(), m.Snapshot())
					}
				}
			}
			await("both subscribers ready", func() bool { return m.Snapshot().ActiveConsumers == 2 })
			p := NewPublisher(c)
			defer p.Close()
			for range 2 {
				if err := p.Publish(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			await("both deliveries and first owner", func() bool { return m.Snapshot().Received == 2 && calls.Load() >= 1 })
			if calls.Load() != 1 || m.Snapshot().AckSent != 0 {
				t.Fatal("early ACK or parallel duplicate fanout", m.Snapshot(), calls.Load())
			}
			close(release)
			await("settled", func() bool { return m.Snapshot().AckSent == 2 && (!failFirst || m.Snapshot().RequeueSent == 1) })
			s := m.Snapshot()
			wantCalls := int32(1)
			wantReceived := uint64(2)
			wantFailure := uint64(0)
			if failFirst {
				wantCalls = 2
				wantReceived = 3
				wantFailure = 1
			}
			if calls.Load() != wantCalls || s.Received != wantReceived || s.HandlerSuccess != 1 || s.HandlerFailure != wantFailure ||
				s.Deduplicated != 1 || s.RequeueSent != wantFailure || s.AckErrors != 0 || s.DeadLetterRequested != 0 {
				t.Fatal(s, calls.Load())
			}
		})
	}
}
