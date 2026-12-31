package messagerpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	messagev1 "github.com/Vdebu/PulseIM/api/message/v1"
	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGovernanceConfigAndOutcome(t *testing.T) {
	p, err := ParseClientPolicy("", "", "")
	if err != nil || p != rpcguard.DefaultPolicy() {
		t.Fatalf("default policy %+v, %v", p, err)
	}
	p, err = ParseClientPolicy("8", "4", "500")
	if err != nil || p.MaxInFlight != 8 || p.FailureThreshold != 4 || p.OpenFor != 500*time.Millisecond {
		t.Fatalf("configured policy %+v, %v", p, err)
	}
	for _, args := range [][3]string{{"0", "", ""}, {"65", "", ""}, {"01", "", ""}, {"", "21", ""}, {"", "", "99"}, {"", "", "30001"}} {
		if _, err := ParseClientPolicy(args[0], args[1], args[2]); err == nil {
			t.Fatalf("accepted invalid policy: %+v", args)
		}
	}
	for _, raw := range []string{"0", "65", "-1", "+1", "abc"} {
		if _, err := ParseServerLimit(raw); err == nil {
			t.Fatalf("accepted invalid server limit: %q", raw)
		}
	}
	for _, tc := range []struct {
		parent error
		code   codes.Code
		want   rpcguard.Outcome
	}{
		{nil, codes.InvalidArgument, rpcguard.BusinessRejection}, {nil, codes.AlreadyExists, rpcguard.BusinessRejection},
		{nil, codes.NotFound, rpcguard.BusinessRejection}, {nil, codes.DeadlineExceeded, rpcguard.DependencyTimeout},
		{nil, codes.ResourceExhausted, rpcguard.RemoteOverload}, {nil, codes.Unavailable, rpcguard.DependencyFailure},
		{nil, codes.Internal, rpcguard.DependencyFailure}, {context.Canceled, codes.Canceled, rpcguard.CallerAbandoned},
		{context.DeadlineExceeded, codes.DeadlineExceeded, rpcguard.CallerAbandoned},
	} {
		if got := classifyOutcome(tc.parent, tc.code); got != tc.want {
			t.Fatalf("parent %v code %v: got %v want %v", tc.parent, tc.code, got, tc.want)
		}
	}
}

type heldWriter struct {
	chat.MessageWriter
	entered chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (w *heldWriter) SaveMessage(ctx context.Context, room int64, user chat.User, key, content string) (chat.Message, bool, error) {
	w.calls.Add(1)
	if key == "held_rpc_01" {
		select {
		case w.entered <- struct{}{}:
		default:
		}
		select {
		case <-w.release:
		case <-ctx.Done():
			return chat.Message{}, false, ctx.Err()
		}
	}
	return w.MessageWriter.SaveMessage(ctx, room, user, key, content)
}

func TestRPCClientAndServerBulkheads(t *testing.T) {
	store, actor, _, room := createMemoryFixture(t)
	w := &heldWriter{MessageWriter: store, entered: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(w.release) }) }
	defer release()
	addr, _ := startRPCWithLimit(t, "127.0.0.1:0", w, 1)
	p := rpcguard.DefaultPolicy()
	p.MaxInFlight = 1
	a, err := DialWithPolicy(addr, testToken, p)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b := connect(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, created, err := a.SaveMessage(ctx, room.ID, actor, "held_rpc_01", "held")
		if err == nil && !created {
			err = errors.New("first write was not created")
		}
		first <- err
	}()
	select {
	case <-w.entered:
	case <-ctx.Done():
		t.Fatal("first RPC did not enter writer")
	}
	if _, _, err := a.SaveMessage(ctx, room.ID, actor, "blocked_local_01", "must not enter RPC"); !errors.Is(err, chat.ErrMessageUnavailable) {
		t.Fatalf("gateway did not reject local overload: %v", err)
	}
	if _, _, err := b.SaveMessage(ctx, room.ID, actor, "blocked_remote_01", "must not enter writer"); !errors.Is(err, chat.ErrMessageUnavailable) {
		t.Fatalf("service overload not mapped to unavailable: %v", err)
	}
	// Authenticate before admission even while the global server slot is held.
	_, err = b.rpc.SendMessage(metadata.NewOutgoingContext(ctx, metadata.Pairs(tokenHeader, "wrong")), &messagev1.SendMessageRequest{})
	if status.Code(err) != codes.Unauthenticated || w.calls.Load() != 1 {
		t.Fatalf("auth/capacity boundary: code=%v writes=%d", status.Code(err), w.calls.Load())
	}
	if s := a.Snapshot(); s.InFlight != 1 || s.RejectedCapacity != 1 || s.Admitted != 1 {
		t.Fatalf("incorrect gateway bound: %+v", s)
	}
	if s := b.Snapshot(); s.RemoteOverloads != 1 || s.DependencyFailures != 0 || s.State != rpcguard.Closed {
		t.Fatalf("incorrect remote overload classification: %+v", s)
	}
	release()
	select {
	case err := <-first:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("held RPC did not finish")
	}
	if _, created, err := a.SaveMessage(ctx, room.ID, actor, "held_rpc_01", "held"); err != nil || created {
		t.Fatalf("same key should replay after release: created=%v err=%v", created, err)
	}
	if _, created, err := b.SaveMessage(ctx, room.ID, actor, "blocked_remote_01", "must not enter writer"); err != nil || !created {
		t.Fatalf("remote slot did not recover: created=%v err=%v", created, err)
	}
	history, err := store.History(ctx, room.ID, 0, 100)
	if err != nil || len(history) != 2 || history[0].Seq != 1 || history[1].Seq != 2 || a.Snapshot().InFlight != 0 {
		t.Fatalf("bulkhead corrupted history: %+v %v", history, err)
	}
	t.Log("RPC_BULKHEAD_OK: one writer entered; local and remote excess rejected; both slots recovered; 2 messages")
}

type toggledWriter struct {
	chat.MessageWriter
	failing atomic.Bool
	calls   atomic.Int64
}

func (w *toggledWriter) SaveMessage(ctx context.Context, room int64, user chat.User, key, content string) (chat.Message, bool, error) {
	w.calls.Add(1)
	if w.failing.Load() {
		return chat.Message{}, false, errors.New("test-only dependency failure")
	}
	return w.MessageWriter.SaveMessage(ctx, room, user, key, content)
}

func TestRPCCircuitAndDiagnostics(t *testing.T) {
	store, actor, _, room := createMemoryFixture(t)
	w := &toggledWriter{MessageWriter: store}
	w.failing.Store(true)
	addr, _ := startRPC(t, "127.0.0.1:0", w)
	p := rpcguard.Policy{MaxInFlight: 4, FailureThreshold: 2, OpenFor: time.Second}
	c, err := DialWithPolicy(addr, testToken, p)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	for i := 0; i < p.FailureThreshold; i++ {
		if _, _, err := c.SaveMessage(ctx, room.ID, actor, "guard_rpc_01", "same key"); !errors.Is(err, chat.ErrMessageUnavailable) {
			t.Fatalf("error must be safely mapped: %v", err)
		}
	}
	if c.Snapshot().State != rpcguard.Open {
		t.Fatal("circuit did not open")
	}
	for i := 0; i < 5; i++ {
		if _, _, err := c.SaveMessage(ctx, room.ID, actor, "guard_rpc_01", "same key"); !errors.Is(err, chat.ErrMessageUnavailable) {
			t.Fatalf("open circuit did not reject: %v", err)
		}
	}
	if w.calls.Load() != 2 {
		t.Fatalf("open circuit reached remote writer: %d", w.calls.Load())
	}
	// Diagnostic reads do not send a probe, contain no credentials/identity,
	// and are non-cacheable. This is not an assertion that the DB is healthy.
	r := httptest.NewRecorder()
	c.DiagnosticsHandler().ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/internal/rpc", nil))
	var snapshot rpcguard.Snapshot
	if r.Code != 200 || r.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(r.Body.Bytes(), &snapshot) != nil ||
		snapshot.RejectedCircuit != 5 || snapshot.DependencyFailures != 2 || strings.Contains(r.Body.String(), testToken) || w.calls.Load() != 2 {
		t.Fatalf("unexpected diagnostics: %s", r.Body.String())
	}
	r = httptest.NewRecorder()
	c.DiagnosticsHandler().ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/internal/rpc", nil))
	if r.Code != http.StatusMethodNotAllowed {
		t.Fatalf("diagnostics method not restricted: %d", r.Code)
	}
	w.failing.Store(false)
	for !c.Snapshot().ProbeEligible {
		select {
		case <-ctx.Done():
			t.Fatal("probe never became eligible")
		case <-time.After(10 * time.Millisecond):
		}
	}
	msg, created, err := c.SaveMessage(ctx, room.ID, actor, "guard_rpc_01", "same key")
	if err != nil || !created || msg.Seq != 1 {
		t.Fatalf("half-open recovery write failed: %+v %v %v", msg, created, err)
	}
	if replay, created, err := c.SaveMessage(ctx, room.ID, actor, "guard_rpc_01", "same key"); err != nil || created || replay.ID != msg.ID {
		t.Fatalf("recovery duplicated write: %+v %v %v", replay, created, err)
	}
	if s := c.Snapshot(); s.State != rpcguard.Closed || s.Recovered != 1 || s.HalfOpened != 1 || s.InFlight != 0 || s.Succeeded != 2 || w.calls.Load() != 4 {
		t.Fatalf("invalid recovery snapshot: %+v; calls=%d", s, w.calls.Load())
	}
	t.Log("RPC_BREAKER_OK: 2 remote failures, 5 local rejections, one probe, same-key replay")
}
