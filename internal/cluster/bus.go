// Package cluster transports best-effort gateway notifications with Redis
// Pub/Sub. It is not a durable message store or a replacement for RabbitMQ.
package cluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/redis/go-redis/v9"
)

var namespacePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)
var ErrNoSubscribers = errors.New("no gateway subscribers")

type Config struct {
	URL       string
	Namespace string
	Targeted  bool
}

func (c Config) options() (*redis.Options, error) {
	u, err := url.Parse(c.URL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "redis" && u.Scheme != "rediss") || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("invalid Redis URL (redis/rediss, without query options)")
	}
	if !namespacePattern.MatchString(c.Namespace) {
		return nil, errors.New("invalid Redis namespace (1-64 safe characters)")
	}
	opt, err := redis.ParseURL(c.URL)
	if err != nil {
		return nil, errors.New("invalid Redis URL")
	}
	opt.DialTimeout = 2 * time.Second
	opt.ReadTimeout = 2 * time.Second
	opt.WriteTimeout = 2 * time.Second
	opt.PoolTimeout = 2 * time.Second
	opt.PoolSize = 8
	opt.MaxActiveConns = 8
	opt.MaxRetries = -1 // ambiguous publishes may be repeated by the broker
	opt.ContextTimeoutEnabled = true
	return opt, nil
}

type Stats struct {
	Subscribed           bool   `json:"subscribed"`
	Sessions             uint64 `json:"sessions"`
	Published            uint64 `json:"published"`
	PublishErrors        uint64 `json:"publish_errors"`
	Received             uint64 `json:"received"`
	Invalid              uint64 `json:"invalid"`
	HandlerErrors        uint64 `json:"handler_errors"`
	TargetedEnabled      bool   `json:"targeted_enabled"`
	Targeted             uint64 `json:"targeted"`
	Broadcast            uint64 `json:"broadcast"`
	TargetedRecipients   uint64 `json:"targeted_recipients"`
	BroadcastRecipients  uint64 `json:"broadcast_recipients"`
	FallbackMissing      uint64 `json:"fallback_missing"`
	FallbackBound        uint64 `json:"fallback_bound"`
	FallbackUnsubscribed uint64 `json:"fallback_unsubscribed"`
	FallbackError        uint64 `json:"fallback_error"`
}

type Bus struct {
	client               *redis.Client
	channel              string
	namespace            string
	owner                string
	privatePrefix        string
	targeted             bool
	subscribed           atomic.Bool
	sessions             atomic.Uint64
	published            atomic.Uint64
	publishErrors        atomic.Uint64
	received             atomic.Uint64
	invalid              atomic.Uint64
	handlerErrors        atomic.Uint64
	targetedCount        atomic.Uint64
	broadcastCount       atomic.Uint64
	targetedRecipients   atomic.Uint64
	broadcastRecipients  atomic.Uint64
	fallbackMissing      atomic.Uint64
	fallbackBound        atomic.Uint64
	fallbackUnsubscribed atomic.Uint64
	fallbackError        atomic.Uint64
}

func New(c Config) (*Bus, error) {
	opt, err := c.options()
	if err != nil {
		return nil, err
	}
	id, err := incarnationID()
	if err != nil {
		return nil, err
	}
	return &Bus{
		client: redis.NewClient(opt), channel: "pulseim:" + c.Namespace + ":notices:v1", namespace: c.Namespace,
		owner: id, privatePrefix: "pulseim:" + c.Namespace + ":gateway:v1:", targeted: c.Targeted,
	}, nil
}

func incarnationID() (string, error) {
	id := make([]byte, 16)
	if _, err := rand.Read(id); err != nil {
		return "", err
	}
	return hex.EncodeToString(id), nil
}

func (b *Bus) privateChannel() string { return b.privatePrefix + b.owner }
func (b *Bus) TargetedRouting() bool  { return b.targeted }

func (b *Bus) Close() error { return b.client.Close() }

func (b *Bus) Snapshot() Stats {
	return Stats{
		Subscribed: b.subscribed.Load(), Sessions: b.sessions.Load(),
		Published: b.published.Load(), PublishErrors: b.publishErrors.Load(),
		Received: b.received.Load(), Invalid: b.invalid.Load(), HandlerErrors: b.handlerErrors.Load(),
		TargetedEnabled: b.targeted, Targeted: b.targetedCount.Load(), Broadcast: b.broadcastCount.Load(),
		TargetedRecipients: b.targetedRecipients.Load(), BroadcastRecipients: b.broadcastRecipients.Load(),
		FallbackMissing: b.fallbackMissing.Load(), FallbackBound: b.fallbackBound.Load(),
		FallbackUnsubscribed: b.fallbackUnsubscribed.Load(), FallbackError: b.fallbackError.Load(),
	}
}

func (b *Bus) Publish(ctx context.Context, n chat.ClusterNotice) error {
	if err := n.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(n)
	if err != nil {
		return err
	}
	work, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return b.broadcast(work, data)
}

func (b *Bus) broadcast(work context.Context, data []byte) error {
	count, err := b.client.Publish(work, b.channel, data).Result()
	if err == nil && count == 0 {
		err = ErrNoSubscribers
	}
	if err != nil {
		b.publishErrors.Add(1)
		return err
	}
	b.broadcastRecipients.Add(uint64(count))
	b.broadcastCount.Add(1)
	b.published.Add(1)
	return nil
}

func decodeNotice(payload string) (chat.ClusterNotice, error) {
	var n chat.ClusterNotice
	if len(payload) > 512 {
		return n, errors.New("cluster notice too large")
	}
	dec := json.NewDecoder(strings.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&n); err != nil {
		return n, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return n, errors.New("trailing cluster notice data")
	}
	return n, n.Validate()
}

// Run owns one connection with two subscriptions per gateway until cancellation. A fresh
// subscription acknowledgement triggers resync. No unbounded goroutines,
// no Channel() buffer that can silently drop messages on overflow.
func (b *Bus) Run(ctx context.Context, handle func(context.Context, chat.ClusterNotice) error, resync func()) {
	for ctx.Err() == nil {
		err := b.session(ctx, handle, resync)
		b.subscribed.Store(false)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("Redis gateway subscription interrupted; reconnecting")
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (b *Bus) session(ctx context.Context, handle func(context.Context, chat.ClusterNotice) error, resync func()) error {
	setup, cancel := context.WithTimeout(ctx, 3*time.Second)
	sub := b.client.Subscribe(setup, b.channel, b.privateChannel())
	defer sub.Close()
	stop := context.AfterFunc(ctx, func() { _ = sub.Close() })
	defer stop()
	// Require both ACKs and do not advertise readiness on a half-subscribed
	// connection. A notice arriving between ACKs may be lost; resync closes
	// existing sockets before the gateway becomes ready.
	expected := map[string]bool{b.channel: true, b.privateChannel(): true}
	for len(expected) > 0 {
		first, err := sub.ReceiveTimeout(setup, 3*time.Second)
		if err != nil {
			cancel()
			return err
		}
		switch frame := first.(type) {
		case *redis.Subscription:
			if frame.Kind != "subscribe" || !expected[frame.Channel] || frame.Count != 3-len(expected) {
				cancel()
				return errors.New("unexpected Redis subscription acknowledgement")
			}
			delete(expected, frame.Channel)
		case *redis.Message:
			// No active socket can rely on this early hint.
		default:
			cancel()
			return errors.New("unexpected Redis subscription setup frame")
		}
	}
	cancel()
	resync()
	b.sessions.Add(1)
	b.subscribed.Store(true)
	defer b.subscribed.Store(false)
	pingPending := false
	for ctx.Err() == nil {
		raw, err := sub.ReceiveTimeout(ctx, 5*time.Second)
		if err != nil {
			// An idle receive timeout is not a disconnect. Send one ping
			// and require a subsequent response within the next window.
			var timeout net.Error
			if errors.As(err, &timeout) && timeout.Timeout() && !pingPending && ctx.Err() == nil {
				if err = sub.Ping(ctx); err != nil {
					return err
				}
				pingPending = true
				continue
			}
			return err
		}
		if _, ok := raw.(*redis.Pong); ok {
			pingPending = false
			continue
		}
		// A re-subscribe frame may be emitted by the library following
		// an internal reconnect. Reconcile, do not silently continue.
		if _, ok := raw.(*redis.Subscription); ok {
			return errors.New("subscription changed")
		}
		msg, ok := raw.(*redis.Message)
		if !ok || (msg.Channel != b.channel && msg.Channel != b.privateChannel()) {
			b.invalid.Add(1)
			continue
		}
		b.received.Add(1)
		notice, err := decodeNotice(msg.Payload)
		if err != nil {
			b.invalid.Add(1)
			continue
		}
		work, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = handle(work, notice)
		cancel()
		if err != nil {
			b.handlerErrors.Add(1)
			// No replay: HTTP polling and reconnect reconcile missed hints.
			slog.Warn("Redis gateway notice handling failed")
		}
	}
	return ctx.Err()
}
