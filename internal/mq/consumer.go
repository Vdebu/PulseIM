package mq

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	amqp "github.com/rabbitmq/amqp091-go"
)

// This is a bounded, process-local optimization, not a durable exactly-once
// claim. Browser history is authoritative and idempotent even after restart.
type recentEvents struct {
	seen map[string]struct{}
	ring []string
	next int
}

func newRecentEvents(size int) *recentEvents {
	return &recentEvents{seen: make(map[string]struct{}, size), ring: make([]string, size)}
}
func (r *recentEvents) has(id string) bool { _, ok := r.seen[id]; return ok }
func (r *recentEvents) add(id string) {
	if r.has(id) {
		return
	}
	delete(r.seen, r.ring[r.next])
	r.ring[r.next] = id
	r.seen[id] = struct{}{}
	r.next = (r.next + 1) % len(r.ring)
}

// A process-local reservation prevents two consumer workers from performing
// the same fanout concurrently. Waiters observe the owner's outcome before
// ACK or retry. Completed IDs are bounded; in-flight IDs are bounded by the
// worker count (prefetch=1 per worker). No mutex spans IO or waiting.
type flight struct {
	done    chan struct{}
	success bool
}

type eventTracker struct {
	mu       sync.Mutex
	recent   *recentEvents
	inflight map[string]*flight
}

func newEventTracker(size int) *eventTracker {
	return &eventTracker{recent: newRecentEvents(size), inflight: make(map[string]*flight)}
}

// A nil reservation with no error means a successful prior handler. A failed
// owner releases the reservation without caching it, so a waiter can retry.
func (t *eventTracker) acquire(ctx context.Context, id string) (*flight, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		t.mu.Lock()
		if t.recent.has(id) {
			t.mu.Unlock()
			return nil, nil
		}
		f := t.inflight[id]
		if f == nil {
			f = &flight{done: make(chan struct{})}
			t.inflight[id] = f
			t.mu.Unlock()
			return f, nil
		}
		t.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-f.done:
			// The close synchronizes this read, even if the completed ID
			// has since been evicted from the bounded ring.
			if f.success {
				return nil, nil
			}
		}
	}
}

func (t *eventTracker) finish(id string, f *flight, success bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if success {
		t.recent.add(id)
	}
	f.success = success
	delete(t.inflight, id)
	close(f.done)
}

type Handler func(context.Context, string) error

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func RunConsumer(ctx context.Context, c Config, handle Handler) {
	RunConsumerObserved(ctx, c, handle, nil)
}

func RunConsumerObserved(ctx context.Context, c Config, handle Handler, metrics *chat.DeliveryMetrics) {
	runConsumerPool(ctx, c, 1, handle, metrics)
}

func runConsumerPool(ctx context.Context, c Config, count int, handle Handler, metrics *chat.DeliveryMetrics) {
	tracker := newEventTracker(4096)
	var wg sync.WaitGroup
	wg.Add(count)
	for range count {
		go func() {
			defer wg.Done()
			runConsumerWorker(ctx, c, handle, tracker, metrics)
		}()
	}
	wg.Wait()
}

func runConsumerWorker(ctx context.Context, c Config, handle Handler, tracker *eventTracker, metrics *chat.DeliveryMetrics) {
	for ctx.Err() == nil {
		if err := consumeSession(ctx, c, handle, tracker, metrics); err != nil && ctx.Err() == nil {
			metrics.ConsumerDisconnected()
			slog.Warn("message consumer disconnected; reconnecting")
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func consumeSession(ctx context.Context, c Config, handle Handler, tracker *eventTracker, metrics *chat.DeliveryMetrics) error {
	setup, cancel := context.WithTimeout(ctx, 5*time.Second)
	s, err := open(setup, c)
	if err != nil {
		cancel()
		return err
	}
	defer s.close()
	stop := s.guard(setup)
	if err = s.ch.Qos(1, 0, false); err != nil {
		stop()
		cancel()
		return err
	}
	deliveries, err := s.ch.Consume(c.Queue, "", false, false, false, false, nil)
	stop()
	cancel()
	if err != nil {
		return err
	}
	done := s.guard(ctx)
	defer done()
	metrics.ConsumerStarted()
	defer metrics.ConsumerEnded()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("AMQP delivery stream closed")
			}
			if err = processDelivery(ctx, s, d, handle, tracker, metrics); err != nil {
				return err
			}
		}
	}
}

func processDelivery(ctx context.Context, s *session, d amqp.Delivery, handle Handler, tracker *eventTracker, metrics *chat.DeliveryMetrics) error {
	metrics.DeliveryReceived(d.Redelivered)
	id, valid := decodeEvent(d.Body)
	var action string
	switch {
	case !valid || (d.MessageId != "" && d.MessageId != id):
		action = "dead"
	default:
		reservation, err := tracker.acquire(ctx, id)
		if err != nil {
			return err
		}
		if reservation == nil {
			metrics.Duplicate()
			action = "ack"
			break
		}
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		started := time.Now()
		err = handle(work, id)
		metrics.HandlerResult(time.Since(started), err)
		cancel()
		tracker.finish(id, reservation, err == nil) // only cache successful fanout
		switch {
		case err == nil:
			action = "ack"
		case errors.Is(err, chat.ErrNotFound):
			action = "dead"
		default:
			// Keep prefetch=1 and wait before requeue, preventing a tight
			// poison/requeue loop during a transient database outage.
			if !pause(ctx, time.Second) {
				return ctx.Err()
			}
			action = "retry"
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	ackCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stop := s.guard(ackCtx)
	defer stop()
	var err error
	switch action {
	case "ack":
		err = d.Ack(false)
	case "dead":
		err = d.Nack(false, false)
	default:
		err = d.Nack(false, true)
	}
	metrics.DeliverySettled(action, err)
	return err
}
