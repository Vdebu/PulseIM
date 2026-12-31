package mq

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/testsupport"
)

// A small, same-workload end-to-end comparison, not a saturation benchmark.
// Three independent HTTP servers, DB pools, Hubs and Redis subscriptions,
// actual RabbitMQ and authenticated WebSockets. Only the routing mode differs.
func TestClusterThreeGatewayRoutingComparison(t *testing.T) {
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_REDIS_TESTS") == "1" {
			t.Fatal("TEST_REDIS_URL required")
		}
		t.Skip("dedicated Redis test service required")
	}
	for _, targeted := range []bool{false, true} {
		mode := "broadcast"
		if targeted {
			mode = "targeted"
		}
		t.Run(mode, func(t *testing.T) {
			config := rabbitConfig(t)
			dsn := testsupport.SchemaDSN(t)
			ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			type gateway struct {
				bus   *cluster.Bus
				p     *cluster.Presence
				store *chat.PostgresStore
				app   *chat.Server
				url   string
			}
			busConfig := cluster.Config{URL: raw, Namespace: fmt.Sprintf("route.compare.%x", time.Now().UnixNano()), Targeted: targeted}
			makeGateway := func() gateway {
				t.Helper()
				store, err := chat.OpenPostgresWithOutbox(ctx, dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { store.Close() })
				bus, err := cluster.New(busConfig)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { bus.Close() })
				p, err := bus.NewPresence()
				if err != nil {
					t.Fatal(err)
				}
				app, err := chat.NewClusterServer(store, bus, p)
				if err != nil {
					t.Fatal(err)
				}
				server := httptest.NewServer(app.Handler())
				t.Cleanup(server.Close)
				workers.Add(2)
				go func() { defer workers.Done(); bus.Run(ctx, app.HandleClusterNotice, app.ClusterResync) }()
				go func() { defer workers.Done(); p.Run(ctx, app.LocalOnlineUsers) }()
				return gateway{bus, p, store, app, server.URL}
			}
			a, b, c := makeGateway(), makeGateway(), makeGateway()
			metrics := &chat.DeliveryMetrics{}
			workers.Add(1)
			go func() {
				defer workers.Done()
				if err := RunDelivery(ctx, config, Workers{Relays: 1, Consumers: 1}, a.store, a.app.HandleOutbox, metrics); err != nil {
					t.Error(err)
				}
			}()
			await := func(label string, f func() bool) {
				t.Helper()
				for !f() {
					if !pause(ctx, 10*time.Millisecond) {
						t.Fatal(label, ctx.Err())
					}
				}
			}
			await("all gateways and consumer ready", func() bool {
				return a.bus.Snapshot().Subscribed && b.bus.Snapshot().Subscribed && c.bus.Snapshot().Subscribed && metrics.Snapshot().ActiveConsumers == 1
			})
			alice, bob, eve := newBrowser(), newBrowser(), newBrowser()
			var au, bu, eu chat.User
			register := func(br browser, g gateway, name string, dst *chat.User) {
				br.request(t, g.url, "POST", "/register", map[string]string{"username": name, "password": "synthetic_password"}, 200, dst)
			}
			register(alice, a, "compare_alice", &au)
			register(bob, b, "compare_bob", &bu)
			register(eve, c, "compare_eve", &eu)
			wa, wb, we := observeSocket(t, alice, a.url), observeSocket(t, bob, b.url), observeSocket(t, eve, c.url)
			await("all participants indexed", func() bool {
				online, err := a.p.Lookup(ctx, []int64{au.ID, bu.ID, eu.ID})
				return err == nil && online[au.ID] && online[bu.ID] && online[eu.ID]
			})
			var room chat.Room
			alice.request(t, a.url, "POST", "/direct", map[string]int64{"user_id": bu.ID}, 200, &room)
			expectNotice(t, wa, "rooms_changed", 0, 0)
			expectNotice(t, wb, "rooms_changed", 0, 0)
			await("room control broadcast drained", func() bool { return c.bus.Snapshot().Received == 1 })
			initial := []uint64{a.bus.Snapshot().Received, b.bus.Snapshot().Received, c.bus.Snapshot().Received}
			before := a.bus.Snapshot()
			const messages = 30
			latencies := make([]time.Duration, 0, messages)
			saved := make([]chat.Message, 0, messages)
			path := fmt.Sprintf("/rooms/%d/messages", room.ID)
			begin := time.Now()
			for i := 0; i < messages; i++ {
				start := time.Now()
				var msg chat.Message
				alice.request(t, a.url, "POST", path, map[string]string{
					"client_id": fmt.Sprintf("compare_msg_%03d", i), "content": fmt.Sprintf("synthetic compare %03d", i),
				}, 201, &msg)
				expectNotice(t, wa, "message_available", room.ID, 0)
				expectNotice(t, wb, "message_available", room.ID, 0)
				saved = append(saved, msg)
				latencies = append(latencies, time.Since(start))
			}
			elapsed := time.Since(begin)
			await("all private messages ACKed", func() bool { return metrics.Snapshot().AckSent == messages })
			// A public sentinel drains all earlier subscriber messages; the
			// outsider cannot receive private room identifiers or content.
			alice.request(t, a.url, "POST", "/rooms/1/messages", map[string]string{"client_id": "compare_sentinel", "content": "public sentinel"}, 201, nil)
			for _, socket := range []clusterSocket{wa, wb, we} {
				forbidden := int64(0)
				if socket == we {
					forbidden = room.ID
				}
				expectNotice(t, socket, "message_available", 1, forbidden)
			}
			await("sentinel ACKed", func() bool { return metrics.Snapshot().AckSent == messages+1 })
			after := a.bus.Snapshot()
			counts := []uint64{a.bus.Snapshot().Received - initial[0] - 1, b.bus.Snapshot().Received - initial[1] - 1, c.bus.Snapshot().Received - initial[2] - 1}
			wantC := uint64(messages)
			if targeted {
				wantC = 0
				if after.Targeted-before.Targeted != messages || after.TargetedRecipients-before.TargetedRecipients != 2*messages || after.Broadcast-before.Broadcast != 1 {
					t.Fatal("unexpected target routing, fallback or duplicate", before, after)
				}
			} else if after.Broadcast-before.Broadcast != messages+1 || after.Targeted-before.Targeted != 0 {
				t.Fatal("unexpected broadcast routing", before, after)
			}
			if counts[0] != messages || counts[1] != messages || counts[2] != wantC {
				t.Fatal("gateway receipt count mismatch", counts)
			}
			var history []chat.Message
			bob.request(t, b.url, "GET", path, nil, 200, &history)
			if len(history) != messages {
				t.Fatal("history length mismatch", len(history))
			}
			for i, msg := range history {
				if msg.ID != saved[i].ID || msg.Content != saved[i].Content || msg.Seq != int64(i+1) {
					t.Fatal("history mismatch", i)
				}
			}
			eve.request(t, c.url, "GET", path, nil, 404, nil)
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p95 := latencies[(95*messages+99)/100-1]
			t.Logf("ROUTE_STACK_COMPARE mode=%s gateways=3 messages=%d receipts=%d outsider_gateway_receipts=%d participants_hints=%d history=%d elapsed_ms=%.3f hint_p95_ms=%.3f",
				mode, messages, counts[0]+counts[1]+counts[2], counts[2], 2*messages, len(history), float64(elapsed.Microseconds())/1000, float64(p95.Microseconds())/1000)
		})
	}
}
