package mq

import (
	"context"
	"errors"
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
	"github.com/Vdebu/PulseIM/internal/cluster"
	"github.com/Vdebu/PulseIM/internal/testsupport"
)

type clusterSocket struct {
	events <-chan chat.Event
}

func observeSocket(t *testing.T, b browser, base string) clusterSocket {
	t.Helper()
	ws := b.socket(t, base)
	events := make(chan chat.Event, 128)
	done := make(chan struct{})
	stop := make(chan struct{})
	go func() {
		defer close(done)
		defer close(events)
		for {
			var e chat.Event
			if err := ws.ReadJSON(&e); err != nil {
				return
			}
			select {
			case events <- e:
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop); ws.Close(); <-done })
	return clusterSocket{events}
}

func expectNotice(t *testing.T, s clusterSocket, kind string, roomID int64, forbiddenRoom int64) {
	t.Helper()
	timer := time.NewTimer(8 * time.Second)
	defer timer.Stop()
	for {
		select {
		case e, ok := <-s.events:
			if !ok {
				t.Fatal("socket closed before expected notice")
			}
			if e.Message != nil {
				t.Fatal("cluster socket disclosed message content")
			}
			if forbiddenRoom > 0 && e.RoomID == forbiddenRoom {
				t.Fatal("private notice leaked to outsider")
			}
			if e.Type == kind && e.RoomID == roomID {
				return
			}
		case <-timer.C:
			t.Fatalf("missing %s room=%d", kind, roomID)
		}
	}
}

func expectClosed(t *testing.T, s clusterSocket) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-s.events:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("expected socket to close")
		}
	}
}

func TestClusterCrossGatewayAndRecovery(t *testing.T) {
	raw := os.Getenv("TEST_REDIS_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_REDIS_TESTS") == "1" {
			t.Fatal("TEST_REDIS_URL required")
		}
		t.Skip("dedicated Redis test service required")
	}
	c := rabbitConfig(t)
	dsn := testsupport.SchemaDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	busConfig := cluster.Config{URL: raw, Namespace: fmt.Sprintf("cluster.test.%x", time.Now().UnixNano()), Targeted: true}
	type gateway struct {
		bus      *cluster.Bus
		presence *cluster.Presence
		store    *chat.PostgresStore
		app      *chat.Server
		server   *httptest.Server
		metrics  *chat.DeliveryMetrics
	}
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
		presence, err := bus.NewPresence()
		if err != nil {
			t.Fatal(err)
		}
		app, err := chat.NewClusterServer(store, bus, presence)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(app.Handler())
		t.Cleanup(server.Close)
		return gateway{bus: bus, presence: presence, store: store, app: app, server: server, metrics: &chat.DeliveryMetrics{}}
	}
	a, b := makeGateway(), makeGateway()
	await := func(label string, f func() bool) {
		t.Helper()
		for !f() {
			if !pause(ctx, 10*time.Millisecond) {
				t.Fatal(label, ctx.Err())
			}
		}
	}
	start := func(g gateway) func() {
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); g.bus.Run(run, g.app.HandleClusterNotice, g.app.ClusterResync) }()
		var once sync.Once
		cleanup := func() { once.Do(func() { stop(); <-done }) }
		t.Cleanup(cleanup)
		await("subscription confirmed", func() bool { return g.bus.Snapshot().Subscribed })
		return cleanup
	}
	stopA, stopB := start(a), start(b)
	run, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	for _, g := range []gateway{a, b} {
		workers.Add(2)
		go func() {
			defer workers.Done()
			g.presence.Run(run, g.app.LocalOnlineUsers)
		}()
		go func() {
			defer workers.Done()
			if err := RunDelivery(run, c, Workers{Relays: 1, Consumers: 1}, g.store, g.app.HandleOutbox, g.metrics); err != nil {
				t.Error(err)
			}
		}()
	}
	defer func() { stop(); workers.Wait() }()
	await("both RabbitMQ consumers active", func() bool {
		return a.metrics.Snapshot().ActiveConsumers == 1 && b.metrics.Snapshot().ActiveConsumers == 1
	})
	await("both presence leases ready", func() bool {
		return a.presence.Snapshot().LeaseHealthy && b.presence.Snapshot().LeaseHealthy
	})

	alice, bob, bob2, eve := newBrowser(), newBrowser(), newBrowser(), newBrowser()
	var aliceUser, eveUser chat.User
	alice.request(t, a.server.URL, "POST", "/register", map[string]string{"username": "cluster_alice", "password": "synthetic_password"}, 200, &aliceUser)
	credentials := map[string]string{"username": "cluster_bob", "password": "synthetic_password"}
	var bobUser chat.User
	bob.request(t, b.server.URL, "POST", "/register", credentials, 200, &bobUser)
	bob2.request(t, a.server.URL, "POST", "/login", credentials, 200, nil)
	eve.request(t, b.server.URL, "POST", "/register", map[string]string{"username": "cluster_eve", "password": "synthetic_password"}, 200, &eveUser)
	wa := observeSocket(t, alice, a.server.URL)
	wb := observeSocket(t, bob, b.server.URL)
	wb2 := observeSocket(t, bob2, a.server.URL)
	we := observeSocket(t, eve, b.server.URL)
	presenceFrom := func(observer browser, base string, userID int64, online, known bool) {
		t.Helper()
		await("contact presence converges", func() bool {
			var contacts []struct {
				chat.User
				Online bool   `json:"online"`
				Known  bool   `json:"online_known"`
				Scope  string `json:"online_scope"`
			}
			observer.request(t, base, "GET", "/users", nil, 200, &contacts)
			for _, c := range contacts {
				if c.ID == userID {
					return c.Known == known && c.Online == online && c.Scope == "cluster"
				}
			}
			return false
		})
	}
	presenceFrom(alice, a.server.URL, eveUser.ID, true, true)
	presenceFrom(eve, b.server.URL, aliceUser.ID, true, true)
	presenceFrom(eve, b.server.URL, bobUser.ID, true, true)
	var dm chat.Room
	alice.request(t, a.server.URL, "POST", "/direct", map[string]int64{"user_id": bobUser.ID}, 200, &dm)
	for _, socket := range []clusterSocket{wa, wb, wb2} {
		expectNotice(t, socket, "rooms_changed", 0, 0)
	}
	send := func(roomID int64, key string) chat.Message {
		var msg chat.Message
		alice.request(t, a.server.URL, "POST", fmt.Sprintf("/rooms/%d/messages", roomID), map[string]string{"client_id": key, "content": "synthetic " + key}, 201, &msg)
		return msg
	}
	path := fmt.Sprintf("/rooms/%d/messages", dm.ID)
	private := send(dm.ID, "cluster_private_1")
	for _, socket := range []clusterSocket{wa, wb, wb2} {
		expectNotice(t, socket, "message_available", dm.ID, 0)
	}
	await("private outbox routed to both gateways", func() bool {
		return a.bus.Snapshot().Targeted+b.bus.Snapshot().Targeted == 1
	})
	if a.bus.Snapshot().TargetedRecipients+b.bus.Snapshot().TargetedRecipients != 2 {
		t.Fatal("private route must deduplicate Bob's two gateway memberships")
	}
	var history []chat.Message
	bob.request(t, b.server.URL, "GET", path, nil, 200, &history)
	if len(history) != 1 || history[0].ID != private.ID || history[0].Content != private.Content {
		t.Fatal("remote history mismatch")
	}
	eve.request(t, b.server.URL, "GET", path, nil, 404, nil)
	bob.request(t, b.server.URL, "PUT", fmt.Sprintf("/rooms/%d/read", dm.ID), map[string]int64{"read_seq": private.Seq}, 200, nil)
	for _, socket := range []clusterSocket{wa, wb, wb2} {
		expectNotice(t, socket, "read_changed", dm.ID, 0)
	}
	send(1, "cluster_public_1")
	for _, socket := range []clusterSocket{wa, wb, wb2, we} {
		expectNotice(t, socket, "message_available", 1, dm.ID)
	}

	var sessions []struct {
		chat.Session
		Current bool `json:"current"`
	}
	bob.request(t, b.server.URL, "GET", "/sessions", nil, 200, &sessions)
	var target int64
	for _, session := range sessions {
		if session.Current {
			target = session.ID
		}
	}
	if target == 0 {
		t.Fatal("missing remote session")
	}
	bob2.request(t, a.server.URL, "DELETE", fmt.Sprintf("/sessions/%d", target), nil, 200, nil)
	expectClosed(t, wb)
	bob.request(t, b.server.URL, "GET", "/me", nil, 401, nil)
	// Losing Bob's B session must not hide his still-active A session.
	await("B lease no longer snapshots Bob", func() bool {
		return !b.app.LocalOnlineUsers()[bobUser.ID]
	})
	presenceFrom(eve, b.server.URL, bobUser.ID, true, true)

	// One gateway loses its subscription: the other still gets notices,
	// while the disconnected subscriber recovers from durable history.
	stopB()
	missed := send(1, "cluster_missed_1")
	expectNotice(t, wa, "message_available", 1, 0)
	expectNotice(t, wb2, "message_available", 1, 0)
	select {
	case e := <-we.events:
		t.Fatal("disconnected subscription received a notice", e)
	case <-time.After(200 * time.Millisecond):
	}
	eve.request(t, b.server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
	if len(history) != 2 || history[1].ID != missed.ID {
		t.Fatal("history gap not recoverable", len(history))
	}
	stopA()
	if err := a.bus.Publish(ctx, chat.ClusterNotice{Version: 1, Kind: "room", RoomID: 1, UserID: bobUser.ID}); !errors.Is(err, cluster.ErrNoSubscribers) {
		t.Fatal("zero-subscriber publish not rejected", err)
	}
	pending := send(1, "cluster_pending_1")
	await("RabbitMQ requeue on zero subscribers", func() bool { return a.metrics.Snapshot().RequeueSent+b.metrics.Snapshot().RequeueSent > 0 })
	start(a)
	start(b)
	expectClosed(t, wa)
	expectClosed(t, wb2)
	expectClosed(t, we)
	// The replay can happen before sockets reconnect; HTTP history is the
	// recovery path. A subsequent sentinel proves the new subscriptions.
	await("all four messages processed", func() bool { return a.metrics.Snapshot().HandlerSuccess+b.metrics.Snapshot().HandlerSuccess == 4 })
	wa = observeSocket(t, alice, a.server.URL)
	wb2 = observeSocket(t, bob2, a.server.URL)
	we = observeSocket(t, eve, b.server.URL)
	last := send(1, "cluster_public_2")
	for _, socket := range []clusterSocket{wa, wb2, we} {
		expectNotice(t, socket, "message_available", 1, 0)
	}
	eve.request(t, b.server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
	if len(history) != 4 || history[2].ID != pending.ID || history[3].ID != last.ID {
		t.Fatal("durable public history mismatch", len(history))
	}
	for i, msg := range history {
		if msg.Seq != int64(i+1) {
			t.Fatal("non-contiguous history")
		}
	}
	t.Log("CLUSTER_OK two gateways, shared RabbitMQ queue, private isolation, remote revoke, subscription loss, zero-subscriber retry, reconnect and history recovery")
	// Explicit fault run only: never stop a user's local Redis instance.
	if container := os.Getenv("PULSE_CI_REDIS_CONTAINER"); container != "" {
		if os.Getenv("GITHUB_ACTIONS") != "true" || !regexp.MustCompile(`^[a-f0-9]{64}$`).MatchString(container) {
			t.Fatal("fault experiment requires the dedicated CI Redis service")
		}
		docker := func(args ...string) string {
			t.Helper()
			result, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
			if err != nil {
				t.Fatal("CI Redis container command failed", err)
			}
			return strings.TrimSpace(string(result))
		}
		if docker("inspect", "--format", "{{.Config.Image}}", container) != "redis:7.4-alpine" {
			t.Fatal("unexpected Redis test service image")
		}
		t.Cleanup(func() {
			c, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if err := exec.CommandContext(c, "docker", "start", container).Run(); err != nil {
				t.Error("restore dedicated CI Redis service", err)
			}
		})
		await("sentinel fully processed", func() bool { return a.metrics.Snapshot().AckSent+b.metrics.Snapshot().AckSent == 5 })
		failureBefore := a.metrics.Snapshot().HandlerFailure + b.metrics.Snapshot().HandlerFailure
		docker("stop", "--time", "5", container)
		if docker("inspect", "--format", "{{.State.Running}}", container) != "false" {
			t.Fatal("Redis container did not stop")
		}
		await("both gateways detect Redis outage", func() bool { return !a.bus.Snapshot().Subscribed && !b.bus.Snapshot().Subscribed })
		presenceFrom(alice, a.server.URL, eveUser.ID, false, false)
		presenceFrom(alice, a.server.URL, bobUser.ID, true, true)
		outage := send(1, "cluster_redis_down")
		await("handler fails and RabbitMQ retries", func() bool {
			return a.metrics.Snapshot().HandlerFailure+b.metrics.Snapshot().HandlerFailure > failureBefore
		})
		eve.request(t, b.server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
		if len(history) != 5 || history[4].ID != outage.ID {
			t.Fatal("Redis outage lost durable history")
		}
		t.Log("REDIS_DOWN durable message committed, both subscriptions disconnected, consumer retries")
		docker("start", container)
		await("both gateways resubscribed", func() bool { return a.bus.Snapshot().Subscribed && b.bus.Snapshot().Subscribed })
		expectClosed(t, wa)
		expectClosed(t, wb2)
		expectClosed(t, we)
		await("outage event reprocessed", func() bool { return a.metrics.Snapshot().HandlerSuccess+b.metrics.Snapshot().HandlerSuccess == 6 })
		wa = observeSocket(t, alice, a.server.URL)
		we = observeSocket(t, eve, b.server.URL)
		presenceFrom(alice, a.server.URL, eveUser.ID, true, true)
		recovered := send(1, "cluster_redis_recovered")
		for _, socket := range []clusterSocket{wa, we} {
			expectNotice(t, socket, "message_available", 1, 0)
		}
		eve.request(t, b.server.URL, "GET", "/rooms/1/messages", nil, 200, &history)
		if len(history) != 6 || history[5].ID != recovered.ID {
			t.Fatal("Redis recovery sentinel missing")
		}
		t.Log("REDIS_RECOVERED both subscriptions re-established, history and new cross-gateway notice verified")
	}
}
