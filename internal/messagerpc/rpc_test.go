package messagerpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	messagev1 "github.com/Vdebu/PulseIM/api/message/v1"
	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/Vdebu/PulseIM/internal/testsupport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const testToken = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func startRPC(t *testing.T, addr string, writer chat.MessageWriter) (string, func()) {
	return startRPCWithLimit(t, addr, writer, defaultServerLimit)
}

func startRPCWithLimit(t *testing.T, addr string, writer chat.MessageWriter, limit int) (string, func()) {
	t.Helper()
	s, err := NewServerWithLimit(writer, testToken, limit)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(l) }()
	stop := func() {
		s.Stop()
		<-done
	}
	t.Cleanup(stop)
	return l.Addr().String(), stop
}

func connect(t *testing.T, addr string) *Client {
	t.Helper()
	client, err := Dial(addr, testToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestLoopbackConfigurationAndOutboxGuard(t *testing.T) {
	for _, invalid := range []string{"localhost:9000", "0.0.0.0:9000", "192.168.0.1:9000", "127.0.0.1:0", "127.0.0.1:+123", "[::]:9000", "dns:///127.0.0.1:9000", "127.0.0.1:65536"} {
		if err := ValidateAddress(invalid, false); err == nil {
			t.Fatalf("unsafe dial address accepted: %s", invalid)
		}
	}
	for _, valid := range []string{"127.0.0.1:1234", "[::1]:1234", "127.0.0.1:0"} {
		if err := ValidateAddress(valid, true); err != nil {
			t.Fatal(err)
		}
	}
	store := chat.NewMemoryStore()
	if _, err := NewServer(store, ""); err == nil {
		t.Fatal("server accepted absent credentials")
	}
	if _, err := Dial("127.0.0.1:1234", strings.Repeat("z", 64)); err == nil {
		t.Fatal("client accepted malformed credentials")
	}
	if err := chat.NewServer(store).UseMessageWriter(store); err == nil {
		t.Fatal("memory gateway accepted external writer")
	}
}

func createMemoryFixture(t *testing.T) (*chat.MemoryStore, chat.User, chat.User, chat.Room) {
	t.Helper()
	s := chat.NewMemoryStore()
	alice, err := s.CreateUser(context.Background(), "alice", nil)
	if err != nil {
		t.Fatal(err)
	}
	bob, err := s.CreateUser(context.Background(), "bobby", nil)
	if err != nil {
		t.Fatal(err)
	}
	eve, err := s.CreateUser(context.Background(), "evie", nil)
	if err != nil {
		t.Fatal(err)
	}
	room, err := s.OpenDM(context.Background(), alice.ID, bob.ID)
	if err != nil {
		t.Fatal(err)
	}
	return s, alice, eve, room
}

func TestTCPRPCAuthenticationValidationAndIdempotency(t *testing.T) {
	store, actor, outsider, room := createMemoryFixture(t)
	addr, _ := startRPC(t, "127.0.0.1:0", store)
	c := connect(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &messagev1.SendMessageRequest{RoomId: room.ID, ActorId: actor.ID, ActorUsername: actor.Username, ClientId: "message_rpc_01", Content: "hello"}
	// Test the actual generated stub against a real TCP listener; not merely
	// the client wrapper, which always attaches the trusted token.
	for _, tc := range []struct {
		name   string
		tokens []string
	}{
		{"missing", nil}, {"wrong", []string{strings.Repeat("a", 64)}}, {"duplicate", []string{testToken, testToken}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := c.rpc.SendMessage(metadata.NewOutgoingContext(ctx, metadata.MD{tokenHeader: tc.tokens}), req)
			if status.Code(err) != codes.Unauthenticated {
				t.Fatalf("want unauthenticated, got %v", err)
			}
		})
	}
	authed := metadata.NewOutgoingContext(ctx, metadata.Pairs(tokenHeader, testToken))
	_, err := c.rpc.SendMessage(authed, &messagev1.SendMessageRequest{RoomId: room.ID, ActorId: actor.ID, ActorUsername: actor.Username, ClientId: "short", Content: "invalid key"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid RPC command accepted: %v", err)
	}
	_, err = c.rpc.SendMessage(authed, &messagev1.SendMessageRequest{RoomId: room.ID, ActorId: actor.ID, ActorUsername: actor.Username, ClientId: "oversize_key", Content: strings.Repeat("界", 2001)})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversize RPC command accepted: %v", err)
	}
	if _, _, err := c.SaveMessage(ctx, room.ID, outsider, "outsider_msg", "unauthorized"); !errors.Is(err, chat.ErrNotFound) {
		t.Fatalf("private room authorization failed: %v", err)
	}
	actor.PasswordHash = []byte("not transmitted")
	original, created, err := c.SaveMessage(ctx, room.ID, actor, "message_rpc_01", " hello 世界 ")
	if err != nil || !created || original.Seq != 1 || original.Content != "hello 世界" || original.CreatedAt.IsZero() {
		t.Fatalf("first send: %+v created=%v err=%v", original, created, err)
	}
	retry, created, err := c.SaveMessage(ctx, room.ID, actor, "message_rpc_01", "hello 世界")
	if err != nil || created || retry != original {
		t.Fatalf("retry: %+v created=%v err=%v", retry, created, err)
	}
	if _, _, err := c.SaveMessage(ctx, room.ID, actor, "message_rpc_01", "different"); !errors.Is(err, chat.ErrConflict) {
		t.Fatalf("different payload: %v", err)
	}
	history, err := store.History(ctx, room.ID, 0, 100)
	if err != nil || len(history) != 1 || history[0].ID != original.ID {
		t.Fatalf("unexpected history: %+v, %v", history, err)
	}
}

type lostResponseWriter struct {
	chat.MessageWriter
	committed chan chat.Message
	lost      atomic.Bool
}

func (w *lostResponseWriter) SaveMessage(ctx context.Context, roomID int64, actor chat.User, key, content string) (chat.Message, bool, error) {
	msg, created, err := w.MessageWriter.SaveMessage(ctx, roomID, actor, key, content)
	if err == nil && created && key == "ambiguous_01" && w.lost.CompareAndSwap(false, true) {
		// Artificially withhold the reply after the write really completed.
		// Production never enables this fault injector.
		w.committed <- msg
		<-ctx.Done()
		return chat.Message{}, false, ctx.Err()
	}
	return msg, created, err
}

func TestRPCDeadlineAfterCommit(t *testing.T) {
	store, actor, _, room := createMemoryFixture(t)
	w := &lostResponseWriter{MessageWriter: store, committed: make(chan chat.Message, 1)}
	addr, _ := startRPC(t, "127.0.0.1:0", w)
	c := connect(t, addr)
	// Warm the real connection without creating a message.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := c.SaveMessage(ctx, -1, actor, "invalid_room", "warm"); !errors.Is(err, chat.ErrInvalidMessage) {
		t.Fatal(err)
	}
	short, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	_, _, err := c.SaveMessage(short, room.ID, actor, "ambiguous_01", "committed before timeout")
	stop()
	if !errors.Is(err, chat.ErrMessageDeadline) {
		t.Fatalf("expected uncertain timeout, got %v", err)
	}
	var committed chat.Message
	select {
	case committed = <-w.committed:
	default:
		t.Fatal("fault injection did not commit before timeout")
	}
	retried, created, err := c.SaveMessage(ctx, room.ID, actor, "ambiguous_01", "committed before timeout")
	if err != nil || created || retried.ID != committed.ID || retried.Seq != committed.Seq {
		t.Fatalf("retry duplicated a write: %+v %v %v", retried, created, err)
	}
	history, err := store.History(ctx, room.ID, 0, 100)
	if err != nil || len(history) != 1 {
		t.Fatalf("unexpected history: %+v %v", history, err)
	}
}

func httpClient(t *testing.T) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Jar: jar, Timeout: 8 * time.Second}
}

func request(t *testing.T, c *http.Client, base, method, path string, body any, dst any) int {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, base+"/api"+path, &buf)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if dst != nil && res.StatusCode < 300 {
		if err := json.NewDecoder(res.Body).Decode(dst); err != nil {
			t.Fatal(err)
		}
	}
	return res.StatusCode
}

func needStatus(t *testing.T, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("HTTP status: got %d want %d", got, want)
	}
}

// Real SQL, distinct pools, real TCP RPC and HTTP. No local DB is assumed;
// CI requires dedicated PostgreSQL and this test must not silently skip there.
func TestPostgresRPCGatewayRecovery(t *testing.T) {
	dsn := testsupport.SchemaDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	gatewayDB, err := chat.OpenPostgresWithOutbox(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer gatewayDB.Close()
	messageDB, err := chat.OpenPostgresWithOutbox(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer messageDB.Close()
	writer := &lostResponseWriter{MessageWriter: messageDB, committed: make(chan chat.Message, 1)}
	addr, stop := startRPC(t, "127.0.0.1:0", writer)
	defer stop()
	c := connect(t, addr)
	gateway := chat.NewServer(gatewayDB)
	if err := gateway.UseMessageWriter(c); err != nil {
		t.Fatal(err)
	}
	web := httptest.NewServer(gateway.Handler())
	defer web.Close()
	a, b, eve := httpClient(t), httpClient(t), httpClient(t)
	var alice, bob, outsider chat.User
	for _, u := range []struct {
		c    *http.Client
		name string
		dst  *chat.User
	}{{a, "alice_rpc", &alice}, {b, "bobby_rpc", &bob}, {eve, "outsider_rpc", &outsider}} {
		needStatus(t, request(t, u.c, web.URL, "POST", "/register", map[string]string{"username": u.name, "password": "test-password"}, u.dst), 200)
	}
	var room chat.Room
	needStatus(t, request(t, a, web.URL, "POST", "/direct", map[string]int64{"user_id": bob.ID}, &room), 200)
	path := fmt.Sprintf("/rooms/%d/messages", room.ID)
	payload := map[string]string{"client_id": "first_rpc_01", "content": "hello from RPC"}
	var first, retry chat.Message
	needStatus(t, request(t, a, web.URL, "POST", path, payload, &first), 201)
	needStatus(t, request(t, a, web.URL, "POST", path, payload, &retry), 200)
	if first.ID != retry.ID || first.Seq != 1 || first.SenderID != alice.ID {
		t.Fatal("idempotency or sender mismatch")
	}
	needStatus(t, request(t, a, web.URL, "POST", path, map[string]string{"client_id": "first_rpc_01", "content": "conflict"}, nil), 409)
	needStatus(t, request(t, eve, web.URL, "POST", path, payload, nil), 404)
	if _, _, err := c.SaveMessage(ctx, room.ID, outsider, "intruder_01", "must be denied even directly at RPC"); !errors.Is(err, chat.ErrNotFound) {
		t.Fatalf("message service did not check membership: %v", err)
	}

	// Deliberate post-commit timeout, using the real SQL transaction.
	ambiguous := map[string]string{"client_id": "ambiguous_01", "content": "reply lost after SQL commit"}
	needStatus(t, request(t, a, web.URL, "POST", path, ambiguous, nil), 504)
	var committed chat.Message
	select {
	case committed = <-writer.committed:
	default:
		t.Fatal("post-commit fault not reached")
	}
	needStatus(t, request(t, a, web.URL, "POST", path, ambiguous, &retry), 200)
	if retry.ID != committed.ID || retry.Seq != 2 {
		t.Fatal("ambiguous commit was duplicated")
	}

	// Stop the actual RPC listener while the HTTP gateway and DB stay alive.
	stop()
	next := map[string]string{"client_id": "after_rpc_01", "content": "service restarted"}
	// Trip the default consecutive-failure threshold while the process is
	// stopped, then prove circuit rejections do not insert local messages.
	for i := 0; i < rpcguard.DefaultPolicy().FailureThreshold; i++ {
		needStatus(t, request(t, a, web.URL, "POST", path, next, nil), 503)
	}
	if s := c.Snapshot(); s.State != rpcguard.Open || s.Opened == 0 {
		t.Fatalf("dependency outage did not open circuit: %+v", s)
	}
	needStatus(t, request(t, a, web.URL, "POST", path, next, nil), 503)
	if s := c.Snapshot(); s.RejectedCircuit == 0 {
		t.Fatalf("open circuit admitted another call: %+v", s)
	}
	var history []chat.Message
	needStatus(t, request(t, b, web.URL, "GET", path, nil, &history), 200)
	if len(history) != 2 || history[1].ID != committed.ID {
		t.Fatalf("unavailable service caused a local write fallback: %+v", history)
	}
	needStatus(t, request(t, eve, web.URL, "GET", path, nil, nil), 404)
	_, stopRestart := startRPC(t, addr, messageDB)
	defer stopRestart()
	// The existing ClientConn reconnects; this loop is an explicit client
	// retry of the same ID, not a gateway-side write retry.
	end := time.Now().Add(8 * time.Second)
	for {
		code := request(t, a, web.URL, "POST", path, next, &retry)
		if code == 200 || code == 201 {
			break
		}
		if code != 503 || time.Now().After(end) {
			t.Fatalf("RPC did not recover: HTTP %d", code)
		}
		time.Sleep(100 * time.Millisecond)
	}
	needStatus(t, request(t, b, web.URL, "GET", path, nil, &history), 200)
	if len(history) != 3 || history[0].ID != first.ID || history[1].ID != committed.ID || history[2].ID != retry.ID || retry.Seq != 3 {
		t.Fatalf("history or sequence mismatch: %+v", history)
	}
	if s := c.Snapshot(); s.State != rpcguard.Closed || s.Recovered == 0 || s.DependencyTimeouts == 0 || s.InFlight != 0 {
		t.Fatalf("circuit did not recover or count timeout: %+v", s)
	}
	// No relay runs in this test. Every committed message must have exactly
	// one claimable outbox event; no event for denied/conflicting retries.
	for i := 0; i < 3; i++ {
		claim, err := gatewayDB.ClaimOutbox(ctx, 30*time.Second)
		if err != nil {
			t.Fatalf("outbox claim %d: %v", i, err)
		}
		if err := gatewayDB.MarkOutboxPublished(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := gatewayDB.ClaimOutbox(ctx, 30*time.Second); !errors.Is(err, chat.ErrNotFound) {
		t.Fatalf("unexpected fourth outbox event: %v", err)
	}
	t.Log("RPC_SQL_RECOVERY_OK: 3 committed messages, 3 outbox events; 504 replay, 503 outage/open circuit, no fallback, same channel recovers")
}
