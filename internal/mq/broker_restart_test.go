//go:build mqfault

package mq

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/testsupport"
)

// Deliberately excluded from ordinary go test. Only the explicitly named,
// isolated CI service can be stopped; no discovery of local containers.
func TestRabbitMQBrokerRestart(t *testing.T) {
	container := os.Getenv("PULSE_CI_RABBIT_CONTAINER")
	if os.Getenv("GITHUB_ACTIONS") != "true" || !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(container) {
		t.Fatal("requires the dedicated GitHub Actions RabbitMQ service ID")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	docker := func(ctx context.Context, args ...string) string {
		t.Helper()
		b, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s failed: %v", args[0], err)
		}
		return strings.TrimSpace(string(b))
	}
	if got := docker(ctx, "inspect", "--format", "{{.Config.Image}}", container); got != "rabbitmq:4.1-management" {
		t.Fatal("unexpected CI container image")
	}
	c := rabbitConfig(t)
	dsn := testsupport.SchemaDSN(t)
	store, err := chat.OpenPostgresWithOutbox(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metrics := &chat.DeliveryMetrics{}
	app := chat.NewServer(store)
	server := httptest.NewServer(app.Handler())
	defer server.Close()
	a, b := newBrowser(), newBrowser()
	a.request(t, server.URL, "POST", "/register", map[string]string{"username": "fault_alice", "password": "synthetic_password"}, 200, nil)
	b.request(t, server.URL, "POST", "/register", map[string]string{"username": "fault_bob", "password": "synthetic_password"}, 200, nil)
	ws := b.socket(t, server.URL)
	defer ws.Close()
	received := make(chan chat.Message, 32)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer close(received)
		for {
			var e chat.Event
			if ws.ReadJSON(&e) != nil {
				return
			}
			if e.Type == "message" && e.Message != nil {
				select {
				case received <- *e.Message:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	defer func() { ws.Close(); <-readDone }()
	run, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := RunDelivery(run, c, Workers{Relays: 4, Consumers: 4}, store, app.NotifyOutboxMessage, metrics); err != nil {
			t.Error(err)
		}
	}()
	defer func() { stop(); wg.Wait() }()
	await := func(label string, f func() bool) {
		t.Helper()
		for !f() {
			if !pause(ctx, 50*time.Millisecond) {
				t.Fatal("timeout: " + label)
			}
		}
	}
	send := func(i int) chat.Message {
		var m chat.Message
		a.request(t, server.URL, "POST", "/rooms/1/messages", map[string]string{"client_id": fmt.Sprintf("fault_msg_%d", i), "content": fmt.Sprintf("synthetic %d", i)}, 201, &m)
		return m
	}
	read := func() chat.Message {
		t.Helper()
		select {
		case m, ok := <-received:
			if !ok {
				t.Fatal("socket closed")
			}
			return m
		case <-ctx.Done():
			t.Fatal("socket receive timeout")
			return chat.Message{}
		}
	}
	await("consumer active", func() bool { return metrics.Snapshot().ActiveConsumers == 4 })
	first := send(0)
	if got := read(); got.ID != first.ID {
		t.Fatal(got)
	}
	await("initial publish and ACK", func() bool { c := metrics.Snapshot(); return c.MarkedPublished == 1 && c.AckSent == 1 })

	// Register restoration before stopping, even on Fatal / timeout.
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := exec.CommandContext(cleanup, "docker", "start", container).Run(); err != nil {
			t.Error("restore dedicated CI RabbitMQ", err)
		}
	})
	docker(ctx, "stop", "--time", "5", container)
	if docker(ctx, "inspect", "--format", "{{.State.Running}}", container) != "false" {
		t.Fatal("broker did not stop")
	}
	downStarted := time.Now()
	const n = 6
	want := map[int64]bool{}
	for i := 1; i <= n; i++ {
		m := send(i)
		want[m.ID] = true
	}
	var history []chat.Message
	b.request(t, server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
	if len(history) != n+1 {
		t.Fatal("history unavailable during outage", len(history))
	}
	var down chat.OutboxBacklog
	await("pending during outage and failed publish", func() bool {
		down, err = store.OutboxBacklog(ctx)
		return err == nil && down.Pending == n && down.OldestPendingMS > 0 && metrics.Snapshot().PublishFailures > 0
	})
	before := metrics.Snapshot()
	if before.MarkedPublished != 1 || before.AckSent != 1 {
		t.Fatal("false confirmed delivery during outage", before)
	}
	select {
	case m := <-received:
		t.Fatal("delivery unexpectedly arrived with broker stopped", m)
	case <-time.After(150 * time.Millisecond):
	}
	t.Logf("BROKER_DOWN pending=%d oldest_ms=%d publish_failures=%d HTTP_committed=%d", down.Pending, down.OldestPendingMS, before.PublishFailures, n)

	restarted := time.Now()
	docker(ctx, "start", container)
	for range n {
		m := read()
		if !want[m.ID] {
			t.Fatal("duplicate or unrelated recovered delivery", m)
		}
		delete(want, m.ID)
	}
	await("backlog drained and all ACKs sent", func() bool {
		backlog, e := store.OutboxBacklog(ctx)
		c := metrics.Snapshot()
		return e == nil && backlog.Pending == 0 && c.MarkedPublished == n+1 && c.AckSent >= n+1 && c.HandlerSuccess == n+1 && c.ActiveConsumers == 4
	})
	last := send(n + 1)
	if got := read(); got.ID != last.ID {
		t.Fatal("unexpected post-recovery delivery", got)
	}
	await("sentinel settled", func() bool {
		c := metrics.Snapshot()
		return c.MarkedPublished == n+2 && c.AckSent >= n+2 && c.HandlerSuccess == n+2
	})
	b.request(t, server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
	if len(history) != n+2 {
		t.Fatal("unexpected durable count", len(history))
	}
	for i, m := range history {
		if m.Seq != int64(i+1) {
			t.Fatal("history sequence gap")
		}
	}
	t.Logf("BROKER_RECOVERED outage_ms=%d recovery_ms=%d recovered=%d pending=0 confirmed=%d ack_sent=%d", restarted.Sub(downStarted).Milliseconds(), time.Since(restarted).Milliseconds(), n, metrics.Snapshot().PublishConfirmed, metrics.Snapshot().AckSent)
}
