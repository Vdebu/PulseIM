package mq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/testsupport"
	"github.com/gorilla/websocket"
	amqp "github.com/rabbitmq/amqp091-go"
)

func rabbitConfig(t *testing.T) Config {
	t.Helper()
	raw := os.Getenv("TEST_AMQP_URL")
	if raw == "" {
		if os.Getenv("PULSE_REQUIRE_MQ_TESTS") == "1" {
			t.Fatal("TEST_AMQP_URL required")
		}
		t.Skip("dedicated RabbitMQ test service required")
	}
	c := Config{URL: raw, Queue: fmt.Sprintf("pulseim.test.%x", time.Now().UnixNano())}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	s, err := open(ctx, c)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	s.close()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s, err := open(ctx, c)
		if err != nil {
			t.Error("cleanup connection", err)
			return
		}
		defer s.close()
		stop := s.guard(ctx)
		defer stop()
		for _, name := range []string{c.Queue, c.Queue + ".dead"} {
			if _, err := s.ch.QueueDelete(name, false, false, false); err != nil {
				t.Error("cleanup queue", err)
			}
		}
	})
	return c
}

func TestEventAndRecentCache(t *testing.T) {
	id := strings.Repeat("a", 32)
	if got, ok := decodeEvent([]byte(`{"version":1,"event_id":"` + id + `"}`)); !ok || got != id {
		t.Fatal(got, ok)
	}
	if _, ok := decodeEvent([]byte(`{"version":2}`)); ok {
		t.Fatal("invalid event accepted")
	}
	r := newRecentEvents(2)
	r.add("a")
	r.add("b")
	r.add("a")
	r.add("c")
	if r.has("a") || !r.has("b") || !r.has("c") {
		t.Fatal(r)
	}
}

func TestRabbitMQConfirmReturnRetryAndDeadLetter(t *testing.T) {
	c := rabbitConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := NewPublisher(c)
	defer p.Close()
	if err := p.connect(ctx); err != nil {
		t.Fatal(err)
	}
	// A mandatory unroutable publish receives a return even if RabbitMQ
	// confirms it. Delete the test-only queue after publisher declaration.
	if _, err := p.s.ch.QueueDelete(c.Queue, false, false, false); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("b", 32)
	if err := p.Publish(ctx, id); err == nil {
		t.Fatal("unroutable message considered published")
	}
	if err := p.Publish(ctx, id); err != nil {
		t.Fatal("redeclare and confirm", err)
	}
	if err := p.Publish(ctx, id); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	metrics := &chat.DeliveryMetrics{}
	handled := make(chan struct{}, 1)
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunConsumerObserved(run, c, func(_ context.Context, got string) error {
			if got != id {
				return chat.ErrNotFound
			}
			if calls.Add(1) == 1 {
				return errors.New("injected transient failure")
			}
			select {
			case handled <- struct{}{}:
			default:
			}
			return nil
		}, metrics)
	}()
	defer func() { stop(); <-done }()
	select {
	case <-handled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	s, err := open(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	if err = s.ch.PublishWithContext(ctx, "", c.Queue, true, false, amqp.Publishing{Body: []byte("invalid event")}); err != nil {
		t.Fatal(err)
	}
	for {
		q, err := s.ch.QueueInspect(c.Queue + ".dead")
		if err != nil {
			t.Fatal(err)
		}
		main, err := s.ch.QueueInspect(c.Queue)
		if err != nil {
			t.Fatal(err)
		}
		if q.Messages == 1 && main.Messages == 0 && metrics.Snapshot().DeadLetterRequested == 1 {
			break
		}
		if !pause(ctx, 20*time.Millisecond) {
			t.Fatal("expected dead letter and empty main queue")
		}
	}
	if n := calls.Load(); n != 2 {
		t.Fatal("dedup/retry mismatch", n)
	}
	m := metrics.Snapshot()
	if m.Received != 4 || m.HandlerSuccess != 1 || m.HandlerFailure != 1 || m.Deduplicated != 1 || m.RequeueSent != 1 || m.AckSent != 2 || m.DeadLetterRequested != 1 || m.AckErrors != 0 {
		t.Fatal(m)
	}
}

type browser struct{ http *http.Client }

func newBrowser() browser {
	jar, _ := cookiejar.New(nil)
	return browser{&http.Client{Jar: jar, Timeout: 5 * time.Second}}
}
func (b browser) request(t *testing.T, base, method, path string, payload any, want int, dst any) {
	t.Helper()
	data, _ := json.Marshal(payload)
	req, err := http.NewRequest(method, base+"/api"+path, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := b.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != want {
		t.Fatalf("%s %s HTTP %d want %d", method, path, res.StatusCode, want)
	}
	if dst != nil {
		if err = json.NewDecoder(res.Body).Decode(dst); err != nil {
			t.Fatal(err)
		}
	}
}
func (b browser) socket(t *testing.T, base string) *websocket.Conn {
	t.Helper()
	u, _ := url.Parse(base)
	headers := http.Header{}
	for _, c := range b.http.Jar.Cookies(u) {
		headers.Add("Cookie", c.String())
	}
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(base, "http")+"/api/ws", headers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	return ws
}
func nextMessage(t *testing.T, ws *websocket.Conn) chat.Message {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(8 * time.Second))
	for {
		var e chat.Event
		if err := ws.ReadJSON(&e); err != nil {
			t.Fatal(err)
		}
		if e.Type == "message" && e.Message != nil {
			return *e.Message
		}
	}
}

func TestRabbitMQOutboxRecoveryAndPrivateFanout(t *testing.T) {
	c := rabbitConfig(t)
	dsn := testsupport.SchemaDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	store, err := chat.OpenPostgresWithOutbox(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	first := httptest.NewServer(chat.NewServer(store).Handler())
	t.Cleanup(func() { first.Close(); store.Close() })
	a, b, eve := newBrowser(), newBrowser(), newBrowser()
	var bob chat.User
	for _, entry := range []struct {
		b    browser
		name string
		dst  *chat.User
	}{{a, "mq_alice", nil}, {b, "mq_bob", &bob}, {eve, "mq_eve", nil}} {
		var u chat.User
		entry.b.request(t, first.URL, "POST", "/register", map[string]string{"username": entry.name, "password": "synthetic_password"}, 200, &u)
		if entry.dst != nil {
			*entry.dst = u
		}
	}
	var dm chat.Room
	a.request(t, first.URL, "POST", "/direct", map[string]int64{"user_id": bob.ID}, 200, &dm)
	var original chat.Message
	path := fmt.Sprintf("/rooms/%d/messages", dm.ID)
	a.request(t, first.URL, "POST", path, map[string]string{"client_id": "mq_private_1", "content": "private message"}, 201, &original)
	// No relay or consumer running. Simulate process loss immediately
	// after the committed HTTP ACK by closing server and DB pool.
	first.Close()
	store.Close()
	reopened, err := chat.OpenPostgresWithOutbox(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	app := chat.NewServer(reopened)
	server := httptest.NewServer(app.Handler())
	defer server.Close()
	var history []chat.Message
	b.request(t, server.URL, "GET", path, nil, 200, &history)
	if len(history) != 1 || history[0].ID != original.ID {
		t.Fatal("committed history missing")
	}
	wa, wb, we := a.socket(t, server.URL), b.socket(t, server.URL), eve.socket(t, server.URL)
	// Reproduce confirmed publish followed by failed DB settlement: publish
	// the same pending event twice; only the winning lease marks it.
	claim, err := reopened.ClaimOutbox(ctx, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	pub := NewPublisher(c)
	defer pub.Close()
	for range 2 {
		if err = pub.Publish(ctx, claim.EventID); err != nil {
			t.Fatal(err)
		}
	}
	if err = reopened.MarkOutboxPublished(ctx, claim); err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); RunConsumer(run, c, app.NotifyOutboxMessage) }()
	relay := NewPublisher(c)
	go func() { defer wg.Done(); defer relay.Close(); chat.RunOutbox(run, reopened, relay) }()
	defer func() { stop(); wg.Wait() }()
	for _, ws := range []*websocket.Conn{wa, wb} {
		if m := nextMessage(t, ws); m.ID != original.ID {
			t.Fatal("wrong private delivery", m)
		}
	}
	var public chat.Message
	a.request(t, server.URL, "POST", "/rooms/1/messages", map[string]string{"client_id": "mq_public_1", "content": "public sentinel"}, 201, &public)
	// No duplicate private event and no private leak to outsider.
	for _, ws := range []*websocket.Conn{wa, wb, we} {
		if m := nextMessage(t, ws); m.ID != public.ID {
			t.Fatal("duplicate or private message leaked", m)
		}
	}
}
