package cluster

import (
	"context"
	"fmt"
	"math"
	"os"
	"reflect"
	"testing"
	"time"
)

func TestEncodePresence(t *testing.T) {
	body, count, err := encodePresence(map[int64]bool{math.MaxInt64: true, 2: true, 3: false})
	if err != nil || count != 2 || string(body) != `["2","9223372036854775807"]` {
		t.Fatal("lossy or invalid snapshot", string(body), count, err)
	}
	body, count, err = encodePresence(nil)
	if err != nil || count != 0 || string(body) != "[]" {
		t.Fatal("invalid empty snapshot")
	}
	if _, _, err := encodePresence(map[int64]bool{-1: true}); err == nil {
		t.Fatal("accepted invalid ID")
	}
	large := make(map[int64]bool)
	for i := int64(1); i <= maxPresenceUsers+1; i++ {
		large[i] = true
	}
	if _, _, err := encodePresence(large); err == nil {
		t.Fatal("accepted oversized snapshot")
	}
}

func TestRedisPresenceLeases(t *testing.T) {
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_REDIS_TESTS") == "1" {
			t.Fatal("TEST_REDIS_URL required")
		}
		t.Skip("dedicated Redis test service required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("presence.test.%x", time.Now().UnixNano())
	bus, err := New(Config{URL: raw, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer bus.Close()
	other, err := New(Config{URL: raw, Namespace: namespace + ".other"})
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	create := func(b *Bus) *Presence {
		t.Helper()
		p, err := b.newPresence(100*time.Millisecond, 1600*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b, c, isolated := create(bus), create(bus), create(bus), create(other)
	// Give C a longer lease in this bounded test so we can observe B's
	// expired score still physically present without C pruning it first.
	c.lease = 5 * time.Second
	if a.owner == b.owner || b.owner == c.owner || a.owner == c.owner {
		t.Fatal("gateway incarnations not unique")
	}
	refresh := func(p *Presence, users map[int64]bool) {
		t.Helper()
		if err := p.refresh(ctx, users); err != nil {
			t.Fatal(err)
		}
	}
	release := func(p *Presence) {
		t.Helper()
		if err := p.release(ctx); err != nil {
			t.Fatal(err)
		}
	}
	counts := func(p *Presence, wants ...int64) {
		t.Helper()
		got, err := p.counts(ctx, []int64{42, math.MaxInt64})
		if err != nil || !reflect.DeepEqual(got, wants) {
			t.Fatalf("counts: got %v, want %v, error %v", got, wants, err)
		}
	}
	refresh(a, map[int64]bool{42: true})
	refresh(b, map[int64]bool{42: true, math.MaxInt64: true})
	refresh(c, map[int64]bool{42: true})
	refresh(isolated, nil)
	counts(c, 3, 1)
	counts(isolated, 0, 0)
	ids := make([]int64, 257)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	ids[256] = math.MaxInt64
	online, err := c.Lookup(ctx, ids)
	if err != nil || len(online) != len(ids) || !online[42] || !online[math.MaxInt64] || online[41] {
		t.Fatal("bounded lookup or exact IDs failed", err)
	}
	refresh(a, nil)
	counts(c, 2, 1)
	release(a)
	counts(c, 2, 1)
	// Simulate the B heartbeat stopping without release. C remains
	// live and the shared key persists; B must still expire independently.
	expiryStart := time.Now()
	for {
		got, err := c.counts(ctx, []int64{42, math.MaxInt64})
		if err != nil {
			t.Fatal(err)
		}
		if reflect.DeepEqual(got, []int64{1, 0}) {
			break
		}
		if time.Since(expiryStart) > 5*time.Second {
			t.Fatalf("stale member did not expire: %v", got)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if members, err := bus.client.ZCard(ctx, c.userKey(42)).Result(); err != nil || members != 2 {
		t.Fatal("expired member should remain physically present until pruning", members, err)
	}
	refresh(c, map[int64]bool{42: true})
	if members, err := bus.client.ZCard(ctx, c.userKey(42)).Result(); err != nil || members != 1 {
		t.Fatal("renewal must prune expired scores", members, err)
	}
	release(a) // prior incarnation cannot remove C
	counts(c, 1, 0)
	release(c)
	observer := create(bus)
	refresh(observer, nil)
	counts(observer, 0, 0)
	release(observer)
	release(isolated)
	t.Log("PRESENCE_OK multi-gateway membership, exact int64 IDs, bounded lookup, namespace isolation, renewal, release, expired score")
}
