package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
)

func TestConfigAndNoticeValidation(t *testing.T) {
	for _, config := range []Config{
		{URL: "http://localhost:6379", Namespace: "valid"},
		{URL: "redis://localhost:6379/0", Namespace: ""},
		{URL: "redis://localhost:6379/0", Namespace: "bad:*"},
		{URL: "redis://localhost:6379/0?dial_timeout=0", Namespace: "valid"},
	} {
		if b, err := New(config); err == nil {
			b.Close()
			t.Fatal("accepted invalid config")
		}
	}
	b, err := New(Config{URL: "redis://127.0.0.1:6379/0", Namespace: "test.valid"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for _, payload := range []string{
		`{"version":2,"kind":"revoke","session_id":1}`,
		`{"version":1,"kind":"revoke","session_id":0}`,
		`{"version":1,"kind":"revoke","session_id":1,"room_id":2}`,
		`{"version":1,"kind":"message","event_id":"x"}`,
		`{"version":1,"kind":"room","room_id":1,"user_id":2,"content":"secret"}`,
		`{"version":1,"kind":"room","room_id":1,"user_id":2} {}`,
		strings.Repeat(" ", 513),
	} {
		if _, err := decodeNotice(payload); err == nil {
			t.Fatal("accepted invalid envelope")
		}
	}
	if _, err := decodeNotice(`{"version":1,"kind":"message","event_id":"` + strings.Repeat("a", 32) + `"}`); err != nil {
		t.Fatal(err)
	}
}

func TestRedisBroadcastAndNamespaceIsolation(t *testing.T) {
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_REDIS_TESTS") == "1" {
			t.Fatal("TEST_REDIS_URL required")
		}
		t.Skip("dedicated Redis test service required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	namespace := fmt.Sprintf("test.%x", time.Now().UnixNano())
	a, err := New(Config{URL: raw, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := New(Config{URL: raw, Namespace: namespace})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	isolated, err := New(Config{URL: raw, Namespace: namespace + ".other"})
	if err != nil {
		t.Fatal(err)
	}
	defer isolated.Close()
	n := chat.ClusterNotice{Version: 1, Kind: "message", EventID: strings.Repeat("a", 32)}
	if err := a.Publish(ctx, n); !errors.Is(err, ErrNoSubscribers) {
		t.Fatal("expected zero subscribers", err)
	}
	run, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { stop(); workers.Wait() }()
	for _, bus := range []*Bus{a, b, isolated} {
		workers.Add(1)
		go func() {
			defer workers.Done()
			bus.Run(run, func(context.Context, chat.ClusterNotice) error { return nil }, func() {})
		}()
	}
	await := func(f func() bool) {
		t.Helper()
		for !f() {
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	await(func() bool {
		return a.Snapshot().Subscribed && b.Snapshot().Subscribed && isolated.Snapshot().Subscribed
	})
	if err := a.Publish(ctx, n); err != nil {
		t.Fatal(err)
	}
	await(func() bool { return a.Snapshot().Received == 1 && b.Snapshot().Received == 1 })
	// Inject an invalid frame on the private test channel.
	if err := a.client.Publish(ctx, a.channel, `{"version":9}`).Err(); err != nil {
		t.Fatal(err)
	}
	await(func() bool { return a.Snapshot().Invalid == 1 && b.Snapshot().Invalid == 1 })
	if isolated.Snapshot().Received != 0 {
		t.Fatal("namespace isolation violated")
	}
	stop()
	await(func() bool {
		return !a.Snapshot().Subscribed && !b.Snapshot().Subscribed && !isolated.Snapshot().Subscribed
	})
}
