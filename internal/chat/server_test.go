package chat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type testClient struct {
	*http.Client
	base string
}

func client(base string) *testClient {
	jar, _ := cookiejar.New(nil)
	return &testClient{&http.Client{Jar: jar, Timeout: 5 * time.Second}, base}
}
func (c *testClient) request(t *testing.T, method, path string, body any, want int, dst any) {
	t.Helper()
	var encoded []byte
	if body != nil {
		encoded, _ = json.Marshal(body)
	}
	req, err := http.NewRequest(method, c.base+"/api"+path, bytes.NewReader(encoded))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		var e any
		_ = json.NewDecoder(resp.Body).Decode(&e)
		t.Fatalf("%s %s: got %d want %d: %v", method, path, resp.StatusCode, want, e)
	}
	if dst != nil {
		if err = json.NewDecoder(resp.Body).Decode(dst); err != nil {
			t.Fatal(err)
		}
	}
}
func (c *testClient) ws(t *testing.T) *websocket.Conn {
	t.Helper()
	req, _ := http.NewRequest("GET", c.base, nil)
	headers := http.Header{}
	for _, cookie := range c.Jar.Cookies(req.URL) {
		headers.Add("Cookie", cookie.String())
	}
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(c.base, "http")+"/api/ws", headers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}
func registerUser(t *testing.T, c *testClient, name string) User {
	t.Helper()
	var u User
	c.request(t, "POST", "/register", credentials{name, "password_test"}, 200, &u)
	if u.ID < 1 || len(u.PasswordHash) > 0 {
		t.Fatalf("invalid user: %+v", u)
	}
	return u
}
func readEvent(t *testing.T, conn *websocket.Conn, typ string) Event {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		var e Event
		if err := conn.ReadJSON(&e); err != nil {
			t.Fatal(err)
		}
		if e.Type == typ {
			return e
		}
	}
}
func exerciseHTTP(t *testing.T, store Store, suffix string) {
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	a, b, c := client(server.URL), client(server.URL), client(server.URL)
	c.request(t, "GET", "/rooms", nil, 401, nil)
	alice := registerUser(t, a, "alice"+suffix)
	bob := registerUser(t, b, "bob"+suffix)
	registerUser(t, c, "eve"+suffix)
	var dm Room
	a.request(t, "POST", "/direct", map[string]any{"user_id": bob.ID}, 200, &dm)
	var same Room
	b.request(t, "POST", "/direct", map[string]any{"user_id": alice.ID}, 200, &same)
	if dm.ID != same.ID || dm.Name != bob.Username || same.Name != alice.Username {
		t.Fatalf("direct room incorrect: %+v %+v", dm, same)
	}
	path := fmt.Sprintf("/rooms/%d/messages", dm.ID)
	c.request(t, "GET", path, nil, 404, nil)
	c.request(t, "POST", path, map[string]string{"content": "intrusion", "client_id": "no_access_1"}, 404, nil)
	wa, wb, wc := a.ws(t), b.ws(t), c.ws(t)
	// Create a public channel after opening all sockets, proving subscription readiness.
	var channel Room
	a.request(t, "POST", "/rooms", map[string]string{"name": "test-" + suffix + "channel"}, 201, &channel)
	for _, ws := range []*websocket.Conn{wa, wb, wc} {
		readEvent(t, ws, "rooms_changed")
	}
	payload := map[string]string{"content": "hello Bob", "client_id": "message_first"}
	var original Message
	a.request(t, "POST", path, payload, 201, &original)
	for _, ws := range []*websocket.Conn{wa, wb} {
		event := readEvent(t, ws, "message")
		if event.Message == nil || event.Message.ID != original.ID {
			t.Fatalf("wrong message: %+v", event)
		}
	}
	var retried Message
	a.request(t, "POST", path, payload, 200, &retried)
	if retried.ID != original.ID {
		t.Fatal("retry was not idempotent")
	}
	a.request(t, "POST", path, map[string]string{"content": "different", "client_id": "message_first"}, 409, nil)
	var history []Message
	b.request(t, "GET", path, nil, 200, &history)
	if len(history) != 1 || history[0].ID != original.ID {
		t.Fatalf("unexpected history: %+v", history)
	}
	a.request(t, "POST", path, map[string]string{"content": "second", "client_id": "message_second"}, 201, nil)
	a.request(t, "GET", path+"?limit=1", nil, 200, &history)
	if len(history) != 1 || history[0].Content != "second" {
		t.Fatal("latest cursor incorrect")
	}
	a.request(t, "GET", fmt.Sprintf("%s?before=%d&limit=1", path, history[0].ID), nil, 200, &history)
	if len(history) != 1 || history[0].ID != original.ID {
		t.Fatal("older cursor incorrect")
	}
	// Eve must receive the public message as her next message, not Alice/Bob's DMs.
	var pub Message
	a.request(t, "POST", fmt.Sprintf("/rooms/%d/messages", channel.ID), map[string]string{"content": "public", "client_id": "message_public"}, 201, &pub)
	e := readEvent(t, wc, "message")
	if e.Message == nil || e.Message.ID != pub.ID {
		t.Fatalf("private message leaked: %+v", e)
	}
	a.request(t, "POST", "/logout", nil, 200, nil)
	a.request(t, "GET", "/me", nil, 401, nil)
	a.request(t, "POST", "/login", credentials{alice.Username, "password_test"}, 200, nil)
}
func TestHTTPAndWebSocket(t *testing.T) { exerciseHTTP(t, NewMemoryStore(), "") }
func TestPostgresIntegration(t *testing.T) {
	store := postgresTestStore(t)
	exerciseHTTP(t, store, fmt.Sprintf("%x", time.Now().UnixNano()))
}

func postgresTestStore(t *testing.T) *PostgresStore {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		if os.Getenv("PULSE_REQUIRE_POSTGRES_TESTS") == "1" {
			t.Fatal("TEST_DATABASE_URL is required for this CI run")
		}
		t.Skip("set TEST_DATABASE_URL to a dedicated disposable test database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	store, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// This test deliberately uses several concurrent database connections, rather
// than a mutex in the in-memory implementation, to exercise SQL constraints.
func TestPostgresConcurrentMessageAndDirectRoom(t *testing.T) {
	s := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	alice, err := s.CreateUser(ctx, "pga"+suffix, []byte("test-hash"))
	if err != nil {
		t.Fatal(err)
	}
	bob, err := s.CreateUser(ctx, "pgb"+suffix, []byte("test-hash"))
	if err != nil {
		t.Fatal(err)
	}
	const workers = 12
	type roomResult struct {
		room Room
		err  error
	}
	rooms := make(chan roomResult, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			a, b := alice.ID, bob.ID
			if i%2 != 0 {
				a, b = b, a
			}
			room, err := s.OpenDM(ctx, a, b)
			rooms <- roomResult{room, err}
		}(i)
	}
	wg.Wait()
	close(rooms)
	var roomID int64
	for result := range rooms {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if roomID == 0 {
			roomID = result.room.ID
		}
		if result.room.ID != roomID || len(result.room.Members) != 2 {
			t.Fatalf("inconsistent direct room: %+v, expected room %d", result.room, roomID)
		}
	}
	if roomID == 0 {
		t.Fatal("no direct room created")
	}
	type messageResult struct {
		msg     Message
		created bool
		err     error
	}
	messages := make(chan messageResult, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msg, created, err := s.SaveMessage(ctx, roomID, alice, "same_concurrent_request", "one message")
			messages <- messageResult{msg, created, err}
		}()
	}
	wg.Wait()
	close(messages)
	var messageID int64
	newWrites := 0
	for result := range messages {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if messageID == 0 {
			messageID = result.msg.ID
		}
		if result.msg.ID != messageID {
			t.Fatalf("duplicate message ID: %d, expected %d", result.msg.ID, messageID)
		}
		if result.created {
			newWrites++
		}
	}
	if newWrites != 1 || messageID == 0 {
		t.Fatalf("expected one new message, got %d writes (id %d)", newWrites, messageID)
	}
	history, err := s.History(ctx, roomID, 0, 100)
	if err != nil || len(history) != 1 || history[0].ID != messageID {
		t.Fatalf("history after concurrent write: %+v, err=%v", history, err)
	}
}
func TestConcurrentIdempotence(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	u, _ := s.CreateUser(ctx, "runner", nil)
	var wg sync.WaitGroup
	ids := make(chan int64, 30)
	for i := 0; i < cap(ids); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, _, err := s.SaveMessage(ctx, 1, u, "same_client", "same content")
			if err != nil {
				t.Error(err)
				return
			}
			ids <- m.ID
		}()
	}
	wg.Wait()
	close(ids)
	for id := range ids {
		if id != 1 {
			t.Errorf("duplicate id %d", id)
		}
	}
	msgs, _ := s.History(ctx, 1, 0, 100)
	if len(msgs) != 1 {
		t.Fatalf("stored %d messages", len(msgs))
	}
}
func TestSlowSubscriberDoesNotBlock(t *testing.T) {
	h := NewHub()
	slow := h.subscribe(1, "s")
	fast := h.subscribe(2, "f")
	room := Room{Kind: "channel"}
	for i := 0; i < 65; i++ {
		h.publish(Event{Type: "message"}, room)
		<-fast.queue
	}
	for i := 0; i < 64; i++ {
		<-slow.queue
	}
	if _, ok := <-slow.queue; ok {
		t.Fatal("slow queue should be closed")
	}
	h.remove(slow)
	h.remove(fast)
}

// Real HTTP + WebSocket integration: two separate authenticated sessions for
// one account. A single connection closing must not mark the account offline.
func exercisePresence(t *testing.T, store Store, suffix string) {
	t.Helper()
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	observer, a, b := client(server.URL), client(server.URL), client(server.URL)
	registerUser(t, observer, "watch"+suffix)
	user := registerUser(t, a, "present"+suffix)
	b.request(t, "POST", "/login", credentials{user.Username, "password_test"}, 200, nil)
	waitOnline := func(want bool) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var contacts []struct {
				ID     int64 `json:"id"`
				Online *bool `json:"online"`
			}
			observer.request(t, "GET", "/users", nil, 200, &contacts)
			var found bool
			for _, contact := range contacts {
				if contact.ID == user.ID {
					found = true
					if contact.Online == nil {
						t.Fatal("online status missing")
					}
					if *contact.Online == want {
						return
					}
				}
			}
			if !found || time.Now().After(deadline) {
				t.Fatalf("user %d online did not become %v", user.ID, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	waitOnline(false) // authentication alone is not an active connection
	wa, wb := a.ws(t), b.ws(t)
	waitOnline(true)
	// Ensure b's handshake is fully activated before closing a: publish a
	// message and wait for b to receive it, then query the surviving connection.
	var room Room
	a.request(t, "POST", "/rooms", map[string]string{"name": "presence-" + suffix + "test"}, 201, &room)
	readEvent(t, wb, "rooms_changed")
	wa.Close()
	// Logout of the first session is synchronous and must not revoke b.
	a.request(t, "POST", "/logout", nil, 200, nil)
	waitOnline(true)
	b.request(t, "GET", "/me", nil, 200, nil)
	b.request(t, "POST", "/logout", nil, 200, nil)
	waitOnline(false)
	// Re-login and reconnect; closing the last socket also marks offline.
	b.request(t, "POST", "/login", credentials{user.Username, "password_test"}, 200, nil)
	wb2 := b.ws(t)
	waitOnline(true)
	wb2.Close()
	waitOnline(false)
}

func TestPresenceLifecycle(t *testing.T) {
	exercisePresence(t, NewMemoryStore(), "")
}

func TestPostgresPresenceLifecycle(t *testing.T) {
	exercisePresence(t, postgresTestStore(t), fmt.Sprintf("%x", time.Now().UnixNano()))
}

func TestHubPresenceCountsAndEviction(t *testing.T) {
	h := NewHub()
	pending := h.subscribe(1, "pending")
	if h.onlineUsers()[1] {
		t.Fatal("pending handshake counted as online")
	}
	h.remove(pending)
	if h.activate(pending) {
		t.Fatal("removed subscriber resurrected")
	}
	a, b := h.subscribe(1, "a"), h.subscribe(1, "b")
	if !h.activate(a) || !h.activate(a) || !h.activate(b) {
		t.Fatal("activation failed")
	}
	h.remove(a)
	h.remove(a)
	if !h.onlineUsers()[1] {
		t.Fatal("one remaining connection should stay online")
	}
	for i := 0; i < 65; i++ {
		h.publish(Event{Type: "message"}, Room{Kind: "channel"})
	}
	if h.onlineUsers()[1] {
		t.Fatal("evicted final subscriber should be offline")
	}
	h.remove(b)
	if len(h.onlineUsers()) != 0 {
		t.Fatal("presence count leaked")
	}
}

func TestHubConcurrentPresence(t *testing.T) {
	h := NewHub()
	const connections = 64
	var ready, done sync.WaitGroup
	ready.Add(connections)
	done.Add(connections)
	release := make(chan struct{})
	for i := 0; i < connections; i++ {
		go func(i int) {
			defer done.Done()
			sub := h.subscribe(7, fmt.Sprintf("session-%d", i))
			if !h.activate(sub) {
				t.Error("activation failed")
			}
			ready.Done()
			<-release
			h.remove(sub)
			// A separate disconnect path may run at the same time.
			h.disconnect(sub.token)
		}(i)
	}
	ready.Wait()
	h.mu.Lock()
	active := h.online[7]
	h.mu.Unlock()
	close(release)
	done.Wait()
	if active != connections || h.onlineUsers()[7] {
		t.Fatalf("unexpected presence after concurrency: initial=%d final=%v", active, h.onlineUsers())
	}
}
