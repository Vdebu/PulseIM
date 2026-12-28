package chat

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type sessionView struct {
	Session
	Current bool `json:"current"`
}

func sessionCookie(t *testing.T, c *testClient) string {
	t.Helper()
	u, err := url.Parse(c.base)
	if err != nil {
		t.Fatal(err)
	}
	for _, cookie := range c.Jar.Cookies(u) {
		if cookie.Name == cookieName {
			return cookie.Value
		}
	}
	t.Fatal("session cookie missing")
	return ""
}

func replayClient(t *testing.T, base, token string) *testClient {
	t.Helper()
	c := client(base)
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	c.Jar.SetCookies(u, []*http.Cookie{{Name: cookieName, Value: token, Path: "/"}})
	return c
}

func sessionsFor(t *testing.T, c *testClient) []sessionView {
	t.Helper()
	var sessions []sessionView
	c.request(t, "GET", "/sessions", nil, 200, &sessions)
	return sessions
}

func currentSession(t *testing.T, list []sessionView) int64 {
	t.Helper()
	var id int64
	for _, item := range list {
		if item.Current {
			if id != 0 {
				t.Fatal("multiple current sessions")
			}
			id = item.ID
		}
	}
	if id == 0 {
		t.Fatal("current session missing")
	}
	return id
}

func assertSocketClosed(t *testing.T, ws *websocket.Conn) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, _, err := ws.ReadMessage()
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatal("revoked socket remained open (read timed out)")
			}
			return
		}
		t.Fatal("revoked socket received an unexpected event")
	}
}

func exerciseSessions(t *testing.T, store Store, suffix string) {
	t.Helper()
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	a, b, stranger := client(server.URL), client(server.URL), client(server.URL)
	u := registerUser(t, a, "sa"+suffix)
	registerUser(t, stranger, "se"+suffix)
	b.request(t, "POST", "/login", credentials{u.Username, "password_test"}, 200, nil)
	one, two := currentSession(t, sessionsFor(t, a)), currentSession(t, sessionsFor(t, b))
	if one == two || len(sessionsFor(t, a)) != 2 {
		t.Fatal("each login must have a separate session")
	}
	if len(sessionsFor(t, stranger)) != 1 {
		t.Fatal("other user's sessions leaked")
	}
	raw := sessionCookie(t, a)
	hash, ok := tokenDigest(raw)
	if !ok || hash == raw {
		t.Fatal("unexpected token format")
	}
	ctx := context.Background()
	if _, _, err := store.LookupSession(ctx, raw, time.Now()); !errors.Is(err, ErrNotFound) {
		t.Fatal("raw bearer token should not be stored")
	}
	if got, session, err := store.LookupSession(ctx, hash, time.Now()); err != nil || got.ID != u.ID || session.ID != one {
		t.Fatal("digest lookup failed")
	}
	wa, wb := a.ws(t), b.ws(t)
	// Prove the sockets have finished activation before revoking a session.
	var channel Room
	a.request(t, "POST", "/rooms", map[string]string{"name": "session-" + suffix + "test"}, 201, &channel)
	readEvent(t, wa, "rooms_changed")
	readEvent(t, wb, "rooms_changed")
	path := fmt.Sprintf("/sessions/%d", two)
	stranger.request(t, "DELETE", path, nil, 404, nil)
	b.request(t, "GET", "/me", nil, 200, nil)
	a.request(t, "DELETE", path, nil, 200, nil)
	assertSocketClosed(t, wb)
	b.request(t, "GET", "/me", nil, 401, nil)
	a.request(t, "GET", "/me", nil, 200, nil)
	if len(sessionsFor(t, a)) != 1 {
		t.Fatal("revoked session is still listed")
	}
	var msg Message
	a.request(t, "POST", fmt.Sprintf("/rooms/%d/messages", channel.ID),
		map[string]string{"content": "surviving session", "client_id": "session_test_1"}, 201, &msg)
	if ev := readEvent(t, wa, "message"); ev.Message == nil || ev.Message.ID != msg.ID {
		t.Fatal("revoking a device disconnected the surviving session")
	}
	// A second login in the same browser rotates the previous cookie.
	a.request(t, "POST", "/login", credentials{u.Username, "password_test"}, 200, nil)
	if sessionCookie(t, a) == raw || len(sessionsFor(t, a)) != 1 {
		t.Fatal("login did not rotate the previous browser session")
	}
	assertSocketClosed(t, wa)
	replayClient(t, server.URL, raw).request(t, "GET", "/me", nil, 401, nil)
	a.request(t, "GET", "/me", nil, 200, nil)
	// A malformed token must not cause a database lookup or authenticate.
	replayClient(t, server.URL, strings.Repeat("z", 64)).request(t, "GET", "/me", nil, 401, nil)
}

func randomTestToken(t *testing.T) (string, string) {
	t.Helper()
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		t.Fatal(err)
	}
	raw := hex.EncodeToString(buf)
	hash, _ := tokenDigest(raw)
	return raw, hash
}

func exerciseSessionExpiryAndRotation(t *testing.T, store Store, suffix string) {
	t.Helper()
	ctx := context.Background()
	u, err := store.CreateUser(ctx, "sx"+suffix, []byte("test-hash"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	_, oldHash := randomTestToken(t)
	_, existingHash := randomTestToken(t)
	spec := Session{UserID: u.ID, UserAgent: "test", CreatedAt: now.Add(-time.Minute), ExpiresAt: now.Add(time.Hour)}
	old, _, err := store.CreateSession(ctx, spec, oldHash, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.CreateSession(ctx, spec, existingHash, ""); err != nil {
		t.Fatal(err)
	}
	// Force an insert UNIQUE conflict after deleting the old token. SQL must
	// roll back the delete; the memory store must preserve the same invariant.
	if _, _, err = store.CreateSession(ctx, spec, existingHash, oldHash); !errors.Is(err, ErrConflict) {
		t.Fatal("expected conflicting token hash")
	}
	if _, session, err := store.LookupSession(ctx, oldHash, now); err != nil || session.ID != old.ID {
		t.Fatal("failed rotation destroyed the original session")
	}
	raw, hash := randomTestToken(t)
	expired := Session{UserID: u.ID, CreatedAt: now.Add(-time.Hour), ExpiresAt: now}
	created, _, err := store.CreateSession(ctx, expired, hash, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.LookupSession(ctx, hash, now); !errors.Is(err, ErrNotFound) {
		t.Fatal("session remained valid at its expiry boundary")
	}
	list, err := store.ListSessions(ctx, u.ID, now)
	if err != nil || len(list) != 2 {
		t.Fatalf("expired session included, count=%d, err=%v", len(list), err)
	}
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	replayClient(t, server.URL, raw).request(t, "GET", "/me", nil, 401, nil)
	count, err := store.DeleteExpiredSessions(ctx, now)
	if err != nil || count < 1 {
		t.Fatal("expired row cleanup failed")
	}
	if err := store.RevokeSession(ctx, u.ID, created.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired row was not physically deleted")
	}
}

func TestSessionLifecycle(t *testing.T) {
	exerciseSessions(t, NewMemoryStore(), "mem")
}

func TestPostgresSessionLifecycle(t *testing.T) {
	exerciseSessions(t, postgresTestStore(t), fmt.Sprintf("%x", time.Now().UnixNano()))
}

func TestSessionExpiryAndRotationRollback(t *testing.T) {
	exerciseSessionExpiryAndRotation(t, NewMemoryStore(), "")
}

func TestPostgresSessionExpiryAndRotationRollback(t *testing.T) {
	exerciseSessionExpiryAndRotation(t, postgresTestStore(t), fmt.Sprintf("%x", time.Now().UnixNano()))
}

func TestPostgresSessionRestart(t *testing.T) {
	store := postgresTestStore(t)
	first := httptest.NewServer(NewServer(store).Handler())
	c := client(first.URL)
	u := registerUser(t, c, fmt.Sprintf("sr%x", time.Now().UnixNano()))
	raw := sessionCookie(t, c)
	id := currentSession(t, sessionsFor(t, c))
	first.Close()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	secondStore, err := OpenPostgres(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer secondStore.Close()
	second := httptest.NewServer(NewServer(secondStore).Handler())
	defer second.Close()
	c2 := replayClient(t, second.URL, raw)
	var restored User
	c2.request(t, "GET", "/me", nil, 200, &restored)
	if restored.ID != u.ID || currentSession(t, sessionsFor(t, c2)) != id {
		t.Fatal("new server did not restore the same session")
	}
	c2.request(t, "DELETE", fmt.Sprintf("/sessions/%d", id), nil, 200, nil)
	replayClient(t, second.URL, raw).request(t, "GET", "/me", nil, 401, nil)
}

type failingSessionStore struct{ Store }

func (f failingSessionStore) LookupSession(context.Context, string, time.Time) (User, Session, error) {
	return User{}, Session{}, errors.New("injected storage outage")
}

func TestSessionStorageFailureIsNotUnauthorized(t *testing.T) {
	server := httptest.NewServer(NewServer(failingSessionStore{NewMemoryStore()}).Handler())
	defer server.Close()
	raw, _ := randomTestToken(t)
	replayClient(t, server.URL, raw).request(t, "GET", "/me", nil, 503, nil)
}

func TestWebSocketSessionExpiresWithoutTraffic(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()
	u, err := store.CreateUser(ctx, "expiring", []byte("test-hash"))
	if err != nil {
		t.Fatal(err)
	}
	raw, hash := randomTestToken(t)
	now := time.Now()
	if _, _, err = store.CreateSession(ctx, Session{
		UserID: u.ID, CreatedAt: now, ExpiresAt: now.Add(2 * time.Second),
	}, hash, ""); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	c := replayClient(t, server.URL, raw)
	ws := c.ws(t)
	// The credential's expiry timer, not the 25s heartbeat or an incoming
	// message, must close this otherwise idle connection.
	assertSocketClosed(t, ws)
	c.request(t, "GET", "/me", nil, 401, nil)
}
