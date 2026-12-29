package chat

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func roomSummary(t *testing.T, c *testClient, id int64) RoomSummary {
	t.Helper()
	var rooms []RoomSummary
	c.request(t, "GET", "/rooms", nil, 200, &rooms)
	for _, room := range rooms {
		if room.ID == id {
			return room
		}
	}
	t.Fatal("room summary missing", id)
	return RoomSummary{}
}

func exerciseReadState(t *testing.T, store Store, suffix string) {
	t.Helper()
	server := httptest.NewServer(NewServer(store).Handler())
	defer server.Close()
	a, b, b2, outsider := client(server.URL), client(server.URL), client(server.URL), client(server.URL)
	alice := registerUser(t, a, "rda"+suffix)
	bob := registerUser(t, b, "rdb"+suffix)
	registerUser(t, outsider, "rdo"+suffix)
	b2.request(t, "POST", "/login", credentials{bob.Username, "password_test"}, 200, nil)
	var dm, channel Room
	a.request(t, "POST", "/direct", map[string]int64{"user_id": bob.ID}, 200, &dm)
	a.request(t, "POST", "/rooms", map[string]string{"name": "read-" + suffix + "test"}, 201, &channel)
	wa, wb, wb2, wo := a.ws(t), b.ws(t), b2.ws(t), outsider.ws(t)
	messages := fmt.Sprintf("/rooms/%d/messages", dm.ID)
	read := fmt.Sprintf("/rooms/%d/read", dm.ID)
	for i, c := range []*testClient{a, b, a} {
		var m Message
		c.request(t, "POST", messages, map[string]string{"client_id": fmt.Sprintf("read_key_%d", i), "content": "message"}, 201, &m)
		if m.Seq != int64(i+1) {
			t.Fatalf("wrong room sequence: %+v", m)
		}
		for _, ws := range []*websocket.Conn{wa, wb, wb2} {
			readEvent(t, ws, "message")
		}
	}
	if s := roomSummary(t, b, dm.ID); s.LatestSeq != 3 || s.ReadSeq != 0 || s.Unread != 2 || s.PeerReadSeq == nil || *s.PeerReadSeq != 0 {
		t.Fatalf("initial summary: %+v", s)
	}
	if s := roomSummary(t, a, dm.ID); s.Unread != 1 {
		t.Fatalf("self message counted: %+v", s)
	}
	var history []Message
	b.request(t, "GET", messages+"?after_seq=0&limit=2", nil, 200, &history)
	if len(history) != 2 || history[0].Seq != 1 || history[1].Seq != 2 {
		t.Fatalf("forward page: %+v", history)
	}
	b.request(t, "GET", messages+"?after_seq=2&limit=2", nil, 200, &history)
	if len(history) != 1 || history[0].Seq != 3 {
		t.Fatalf("forward tail: %+v", history)
	}
	for _, query := range []string{"?before=1", "?before_seq=0", "?after_seq=-1", "?after_seq=0&before_seq=2", "?after_seq=0&after_seq=1"} {
		b.request(t, "GET", messages+query, nil, 400, nil)
	}
	outsider.request(t, "PUT", read, map[string]int{"read_seq": 1}, 404, nil)
	b.request(t, "PUT", read, map[string]int{"read_seq": 4}, 400, nil)
	b.request(t, "PUT", read, map[string]int{"read_seq": 0}, 400, nil)
	var state ReadState
	b.request(t, "PUT", read, map[string]int{"read_seq": 3}, 200, &state)
	if state.ReadSeq != 3 {
		t.Fatal(state)
	}
	for _, ws := range []*websocket.Conn{wa, wb, wb2} {
		if event := readEvent(t, ws, "read_changed"); event.RoomID != dm.ID {
			t.Fatal(event)
		}
	}
	b2.request(t, "PUT", read, map[string]int{"read_seq": 1}, 200, &state)
	if state.ReadSeq != 3 {
		t.Fatal("cursor regressed", state)
	}
	if s := roomSummary(t, b2, dm.ID); s.ReadSeq != 3 || s.Unread != 0 {
		t.Fatal("other device stale", s)
	}
	if s := roomSummary(t, a, dm.ID); s.PeerReadSeq == nil || *s.PeerReadSeq != 3 {
		t.Fatal("sender missing receipt", s)
	}
	// A public read event must go only to both sessions of the reader. The
	// next public message acts as a sentinel: no skipped events are allowed.
	pub := fmt.Sprintf("/rooms/%d/messages", channel.ID)
	a.request(t, "POST", pub, map[string]string{"client_id": "public_read_1", "content": "public"}, 201, nil)
	next := func(ws *websocket.Conn, typ string) {
		t.Helper()
		_ = ws.SetReadDeadline(time.Now().Add(3 * time.Second))
		var event Event
		if err := ws.ReadJSON(&event); err != nil || event.Type != typ {
			t.Fatalf("expected next %s, got %+v (%v)", typ, event, err)
		}
	}
	for _, ws := range []*websocket.Conn{wa, wb, wb2, wo} {
		next(ws, "message")
	}
	b.request(t, "PUT", fmt.Sprintf("/rooms/%d/read", channel.ID), map[string]int{"read_seq": 1}, 200, nil)
	next(wb, "read_changed")
	next(wb2, "read_changed")
	if s := roomSummary(t, a, channel.ID); s.PeerReadSeq != nil {
		t.Fatal("public read receipt leaked")
	}
	a.request(t, "POST", pub, map[string]string{"client_id": "public_read_2", "content": "sentinel"}, 201, nil)
	next(wa, "message")
	next(wo, "message")
	// A reopened PostgreSQL store must see the same persisted cursor without
	// sharing the first server's Hub. The memory variant checks its live store.
	var reopened Store = store
	if _, ok := store.(*PostgresStore); ok {
		newStore, err := OpenPostgres(context.Background(), os.Getenv("TEST_DATABASE_URL"))
		if err != nil {
			t.Fatal(err)
		}
		defer newStore.Close()
		reopened = newStore
	}
	rooms, err := reopened.ListRooms(context.Background(), bob.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range rooms {
		if s.ID == dm.ID && s.ReadSeq == 3 && s.Unread == 0 && alice.ID != bob.ID {
			return
		}
	}
	t.Fatal("read state missing after reopening storage")
}

func TestReadStateHTTPMemory(t *testing.T) { exerciseReadState(t, NewMemoryStore(), "") }
func TestReadStateHTTPPostgres(t *testing.T) {
	exerciseReadState(t, postgresTestStore(t), fmt.Sprintf("%x", time.Now().UnixNano()))
}

func exerciseSequenceConcurrency(t *testing.T, s Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	a, err := s.CreateUser(ctx, "sa"+suffix, []byte("test"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.CreateUser(ctx, "sb"+suffix, []byte("test"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.OpenDM(ctx, a.ID, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	const count = 111
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			m, created, err := s.SaveMessage(ctx, r.ID, a, fmt.Sprintf("seq_key_%d", i), "content")
			if err != nil || !created || m.Seq <= 0 {
				t.Errorf("save: %+v %v %v", m, created, err)
			}
			again, newWrite, err := s.SaveMessage(ctx, r.ID, a, fmt.Sprintf("seq_key_%d", i), "content")
			if err != nil || newWrite || again.Seq != m.Seq || again.ID != m.ID {
				t.Errorf("retry: %+v %v %v", again, newWrite, err)
			}
		}(i)
	}
	wg.Wait()
	if _, _, err = s.SaveMessage(ctx, r.ID, a, "seq_key_0", "different"); !errors.Is(err, ErrConflict) {
		t.Fatal("conflicting key", err)
	}
	var cursor int64
	for cursor < count {
		page, err := s.HistoryAfter(ctx, r.ID, cursor, 50)
		if err != nil || len(page) == 0 {
			t.Fatalf("missing forward page, %v", err)
		}
		for _, m := range page {
			cursor++
			if m.Seq != cursor {
				t.Fatalf("cursor gap %d vs %d", m.Seq, cursor)
			}
		}
	}
	if cursor != count {
		t.Fatal("unexpected count", cursor)
	}
	if page, err := s.HistoryAfter(ctx, r.ID, cursor, 50); err != nil || len(page) != 0 {
		t.Fatal("unexpected tail", page, err)
	}
	for i := 1; i <= count; i++ {
		wg.Add(1)
		go func(seq int64) {
			defer wg.Done()
			state, _, err := s.MarkRead(ctx, r.ID, b.ID, seq)
			if err != nil || state.ReadSeq < seq {
				t.Errorf("mark read %d: %v %v", seq, state, err)
			}
		}(int64(i))
	}
	wg.Wait()
	state, advanced, err := s.MarkRead(ctx, r.ID, b.ID, 1)
	if err != nil || advanced || state.ReadSeq != count {
		t.Fatal("monotonic read broken", state, advanced, err)
	}
}

func TestSequenceConcurrencyMemory(t *testing.T) { exerciseSequenceConcurrency(t, NewMemoryStore()) }
func TestSequenceConcurrencyPostgres(t *testing.T) {
	exerciseSequenceConcurrency(t, postgresTestStore(t))
}

func TestPostgresSequenceTransactionBoundary(t *testing.T) {
	s := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())
	u, err := s.CreateUser(ctx, "tx"+suffix, []byte("test"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.CreateRoom(ctx, "tx-"+suffix)
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.CreateRoom(ctx, "other-"+suffix)
	if err != nil {
		t.Fatal(err)
	}
	for _, commit := range []bool{false, true} {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		var last int64
		if err = tx.QueryRowContext(ctx, "SELECT last_seq FROM rooms WHERE id=$1 FOR UPDATE", r.ID).Scan(&last); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO messages(room_id,room_seq,sender_id,client_id,content) VALUES($1,$2,$3,$4,'held')", r.ID, last+1, u.ID, fmt.Sprintf("held_%v", commit)); err != nil {
			t.Fatal(err)
		}
		if _, err = tx.ExecContext(ctx, "UPDATE rooms SET last_seq=$2 WHERE id=$1", r.ID, last+1); err != nil {
			t.Fatal(err)
		}
		type result struct {
			message Message
			err     error
		}
		done := make(chan result, 1)
		go func() {
			m, _, e := s.SaveMessage(ctx, r.ID, u, fmt.Sprintf("waiting_%v", commit), "next")
			done <- result{m, e}
		}()
		// Observe an actual PostgreSQL lock wait instead of assuming a sleep
		// was long enough for the competing transaction to begin.
		deadline := time.Now().Add(3 * time.Second)
		for {
			var waiting bool
			err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
WHERE datname=current_database() AND usename=current_user AND wait_event_type='Lock'
AND query LIKE 'SELECT last_seq FROM rooms r WHERE%')`).Scan(&waiting)
			if err != nil {
				t.Fatal(err)
			}
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("competing writer did not wait for room lock")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if page, err := s.HistoryAfter(ctx, r.ID, last, 50); err != nil || len(page) != 0 {
			t.Fatal("uncommitted message visible", page, err)
		}
		if _, _, err = s.SaveMessage(ctx, other.ID, u, fmt.Sprintf("other_%v", commit), "independent room"); err != nil {
			t.Fatal("independent room blocked", err)
		}
		want := last + 1
		if commit {
			err = tx.Commit()
			want++
		} else {
			err = tx.Rollback()
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case next := <-done:
			if next.err != nil || next.message.Seq != want {
				t.Fatal("sequence after transaction", next, want)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func TestPostgresLegacyMigration(t *testing.T) {
	s := postgresTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	// Isolated namespace and transactional DDL: never modify existing data.
	name := fmt.Sprintf("migration_%x", time.Now().UnixNano())
	for _, q := range []string{"CREATE SCHEMA " + name, "SET LOCAL search_path TO " + name, schema,
		"INSERT INTO users(id,username,password_hash) VALUES(1,'legacy','hash')",
		"INSERT INTO messages(id,room_id,sender_id,client_id,content) VALUES(15,1,1,'key_a','a'),(18,2,1,'key_b','b'),(24,1,1,'key_c','c')"} {
		if _, err = tx.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err = applyMigrations(ctx, tx); err != nil {
			t.Fatal(err)
		}
	}
	var seq, last, versions int64
	if err = tx.QueryRowContext(ctx, "SELECT room_seq FROM messages WHERE id=24").Scan(&seq); err != nil || seq != 2 {
		t.Fatal(seq, err)
	}
	if err = tx.QueryRowContext(ctx, "SELECT last_seq FROM rooms WHERE id=1").Scan(&last); err != nil || last != 2 {
		t.Fatal(last, err)
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM schema_migrations").Scan(&versions); err != nil || versions != int64(len(migrations)) {
		t.Fatal(versions, err)
	}
	if err = tx.QueryRowContext(ctx, "SELECT room_seq FROM messages WHERE id=18").Scan(&seq); err != nil || seq != 1 {
		t.Fatal(seq, err)
	}
}
