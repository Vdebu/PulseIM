package cluster

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/redis/go-redis/v9"
)

func TestRedisDirectRoutingFanoutAndFallback(t *testing.T) {
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_REDIS_TESTS") == "1" {
			t.Fatal("TEST_REDIS_URL required")
		}
		t.Skip("dedicated Redis test service required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	ns := fmt.Sprintf("routing.test.%x", time.Now().UnixNano())
	type gateway struct {
		bus  *Bus
		p    *Presence
		stop func()
	}
	create := func() gateway {
		t.Helper()
		bus, err := New(Config{URL: raw, Namespace: ns, Targeted: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { bus.Close() })
		p, err := bus.NewPresence()
		if err != nil {
			t.Fatal(err)
		}
		// Real Redis lease, extended for this isolated deterministic
		// experiment. No production heartbeat is changed.
		p.lease = 30 * time.Second
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			bus.Run(run, func(context.Context, chat.ClusterNotice) error { return nil }, func() {})
		}()
		var once sync.Once
		cleanup := func() { once.Do(func() { stop(); <-done }) }
		t.Cleanup(cleanup)
		return gateway{bus, p, cleanup}
	}
	a, b, c, d := create(), create(), create(), create()
	all := []gateway{a, b, c, d}
	await := func(label string, f func() bool) {
		t.Helper()
		for !f() {
			select {
			case <-ctx.Done():
				t.Fatal(label, ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	await("four dual-channel subscriptions", func() bool {
		for _, g := range all {
			if !g.bus.Snapshot().Subscribed {
				return false
			}
		}
		return true
	})
	refresh := func(g gateway, users map[int64]bool) {
		t.Helper()
		if err := g.p.refresh(ctx, users); err != nil {
			t.Fatal(err)
		}
	}
	refresh(a, map[int64]bool{1: true, math.MaxInt64: true})
	refresh(b, map[int64]bool{math.MaxInt64: true})
	refresh(c, nil)
	refresh(d, nil)
	n := chat.ClusterNotice{Version: 1, Kind: "message", EventID: strings.Repeat("a", 32)}
	members := []int64{1, math.MaxInt64}
	publish := func(direct bool, ids []int64) {
		t.Helper()
		var err error
		if direct {
			err = a.bus.PublishDirect(ctx, n, ids)
		} else {
			err = a.bus.Publish(ctx, n)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	// Identical payload and subscribers, only the routing strategy changes.
	// Receipt counts are verified, not estimated from theoretical fanout.
	const messages = 200
	start := time.Now()
	for i := 0; i < messages; i++ {
		publish(false, nil)
	}
	await("broadcast fanout", func() bool {
		for _, g := range all {
			if g.bus.Snapshot().Received < messages {
				return false
			}
		}
		return true
	})
	broadcastElapsed := time.Since(start)
	start = time.Now()
	for i := 0; i < messages; i++ {
		publish(true, members)
	}
	await("targeted fanout", func() bool {
		return a.bus.Snapshot().Received >= 2*messages && b.bus.Snapshot().Received >= 2*messages
	})
	targetedElapsed := time.Since(start)
	// A sentinel on the common channel follows all previous publishes.
	publish(false, nil)
	await("common-channel sentinel", func() bool {
		return a.bus.Snapshot().Received >= 2*messages+1 && b.bus.Snapshot().Received >= 2*messages+1 &&
			c.bus.Snapshot().Received >= messages+1 && d.bus.Snapshot().Received >= messages+1
	})
	s := a.bus.Snapshot()
	if s.Targeted != messages || s.TargetedRecipients != 2*messages || s.BroadcastRecipients != 4*(messages+1) ||
		a.bus.Snapshot().Received != 2*messages+1 || b.bus.Snapshot().Received != 2*messages+1 ||
		c.bus.Snapshot().Received != messages+1 || d.bus.Snapshot().Received != messages+1 {
		t.Fatal("incorrect fanout, duplicate or unexpected gateway", s)
	}
	t.Logf("ROUTE_COMPARE gateways=4 messages_per_mode=%d broadcast_receipts=%d targeted_receipts=%d broadcast_ms=%.3f targeted_ms=%.3f", messages, 4*messages, 2*messages, float64(broadcastElapsed.Microseconds())/1000, float64(targetedElapsed.Microseconds())/1000)

	// A still-connected device on C may not be reflected in the lease.
	// An expired member must not widen the route, even if the key exists.
	if err := a.bus.client.ZAdd(ctx, a.p.userKey(math.MaxInt64), redis.Z{Score: 1, Member: c.bus.owner}).Err(); err != nil {
		t.Fatal(err)
	}
	publish(true, members)
	if a.bus.Snapshot().TargetedRecipients != 2*messages+2 {
		t.Fatal("expired member routed")
	}
	// The next lease refresh includes the new device; A, B and C are
	// selected even when one gateway has both room members.
	refresh(c, map[int64]bool{math.MaxInt64: true})
	publish(true, members)
	if a.bus.Snapshot().TargetedRecipients != 2*messages+5 {
		t.Fatal("relocated device missing")
	}

	publish(true, []int64{1, 3})
	if a.bus.Snapshot().FallbackMissing != 1 {
		t.Fatal("missing membership did not fall back")
	}

	now, err := a.bus.client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	many := make([]redis.Z, maxRouteGateways+1)
	for i := range many {
		many[i] = redis.Z{Score: float64(now.Add(time.Minute).UnixMilli()), Member: fmt.Sprintf("%032x", i+1)}
	}
	if err := a.bus.client.ZAdd(ctx, a.p.userKey(4), many...).Err(); err != nil {
		t.Fatal(err)
	}
	if err := a.bus.client.Expire(ctx, a.p.userKey(4), time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	publish(true, []int64{1, 4})
	if a.bus.Snapshot().FallbackBound != 1 {
		t.Fatal("oversized route did not fall back")
	}

	if err := a.bus.client.Set(ctx, a.p.userKey(5), "wrong type", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	publish(true, []int64{1, 5})
	if a.bus.Snapshot().FallbackError != 1 {
		t.Fatal("failed lookup did not fall back")
	}

	// Stop C's subscription without releasing its lease. A receives a
	// targeted hint and a broadcast retry; B and D get the broadcast.
	refresh(c, map[int64]bool{6: true})
	c.stop()
	await("C connection removed by Redis", func() bool {
		got, err := a.bus.client.PubSubNumSub(ctx, c.bus.privateChannel()).Result()
		return err == nil && got[c.bus.privateChannel()] == 0
	})
	before := a.bus.Snapshot()
	publish(true, []int64{1, 6})
	after := a.bus.Snapshot()
	if after.FallbackUnsubscribed-before.FallbackUnsubscribed != 1 ||
		after.TargetedRecipients-before.TargetedRecipients != 1 ||
		after.BroadcastRecipients-before.BroadcastRecipients != 3 {
		t.Fatal("partial targeted publish did not fall back", before, after)
	}
	// No subscriber should still cause a RabbitMQ retry, never success.
	a.stop()
	b.stop()
	d.stop()
	await("all common subscriptions removed", func() bool {
		got, err := a.bus.client.PubSubNumSub(ctx, a.bus.channel).Result()
		return err == nil && got[a.bus.channel] == 0
	})
	if err := a.bus.PublishDirect(ctx, n, members); !errors.Is(err, ErrNoSubscribers) {
		t.Fatal("zero recipients accepted", err)
	}
	t.Log("ROUTE_FALLBACK_OK stale score, new device, missing, oversized, lookup error, partial publish, zero subscribers")
}
