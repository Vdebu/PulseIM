package mq

import (
	"context"
	"errors"
	"log/slog"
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
	recent := newRecentEvents(4096)
	for ctx.Err() == nil {
		if err := consumeSession(ctx, c, handle, recent); err != nil && ctx.Err() == nil {
			slog.Warn("message consumer disconnected; reconnecting")
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
}

func consumeSession(ctx context.Context, c Config, handle Handler, recent *recentEvents) error {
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
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("AMQP delivery stream closed")
			}
			if err = processDelivery(ctx, s, d, handle, recent); err != nil {
				return err
			}
		}
	}
}

func processDelivery(ctx context.Context, s *session, d amqp.Delivery, handle Handler, recent *recentEvents) error {
	id, valid := decodeEvent(d.Body)
	var action string
	switch {
	case !valid || (d.MessageId != "" && d.MessageId != id):
		action = "dead"
	case recent.has(id):
		action = "ack"
	default:
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := handle(work, id)
		cancel()
		switch {
		case err == nil:
			recent.add(id) // after fanout attempt, before ACK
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
	switch action {
	case "ack":
		return d.Ack(false)
	case "dead":
		return d.Nack(false, false)
	default:
		return d.Nack(false, true)
	}
}
