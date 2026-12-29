package chat

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/testsupport"
)

func outboxTestStore(t *testing.T) *PostgresStore {
	t.Helper()
	s, err := OpenPostgresWithOutbox(context.Background(), testsupport.SchemaDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestOutboxAtomicityAndLease(t *testing.T) {
	s := outboxTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	u, err := s.CreateUser(ctx, "outbox_user", []byte("synthetic"))
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.CreateRoom(ctx, "outbox-room")
	if err != nil {
		t.Fatal(err)
	}
	// Inject a real SQL failure between message insert and COMMIT.
	_, err = s.db.ExecContext(ctx, `CREATE FUNCTION fail_outbox() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected outbox failure'; END; $$;
	CREATE TRIGGER fail_outbox BEFORE INSERT ON message_outbox FOR EACH ROW EXECUTE FUNCTION fail_outbox()`)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.SaveMessage(ctx, r.ID, u, "atomic_key", "test"); err == nil {
		t.Fatal("expected rollback")
	}
	page, err := s.History(ctx, r.ID, 0, 10)
	if err != nil || len(page) != 0 {
		t.Fatal("partial message commit", page, err)
	}
	if _, err = s.db.ExecContext(ctx, "DROP TRIGGER fail_outbox ON message_outbox"); err != nil {
		t.Fatal(err)
	}
	m, created, err := s.SaveMessage(ctx, r.ID, u, "atomic_key", "test")
	if err != nil || !created || m.Seq != 1 {
		t.Fatal("rollback consumed room sequence", m, err)
	}
	again, created, err := s.SaveMessage(ctx, r.ID, u, "atomic_key", "test")
	if err != nil || created || again.ID != m.ID {
		t.Fatal("duplicate message", again, err)
	}
	var count int
	if err = s.db.QueryRowContext(ctx, "SELECT count(*) FROM message_outbox").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	a, err := s.ClaimOutbox(ctx, time.Minute)
	if err != nil || a.Attempts != 1 {
		t.Fatal(a, err)
	}
	if _, err = s.ClaimOutbox(ctx, time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatal("active lease was stolen", err)
	}
	// Simulate a crashed relay without waiting a minute. No real app state.
	if _, err = s.db.ExecContext(ctx, "UPDATE message_outbox SET lease_until=clock_timestamp()-interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	b, err := s.ClaimOutbox(ctx, time.Minute)
	if err != nil || b.EventID != a.EventID || b.Token == a.Token || b.Attempts != 2 {
		t.Fatal(b, err)
	}
	if err = s.MarkOutboxPublished(ctx, a); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale claim marked published", err)
	}
	if err = s.RetryOutbox(ctx, a, 0); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale claim rescheduled", err)
	}
	if err = s.MarkOutboxPublished(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimOutbox(ctx, time.Minute); !errors.Is(err, ErrNotFound) {
		t.Fatal("published event was reclaimed", err)
	}
}

type testPublisher struct {
	failure error
	ids     []string
}

func (p *testPublisher) Publish(_ context.Context, id string) error {
	p.ids = append(p.ids, id)
	return p.failure
}

func TestOutboxRetryAfterFailedConfirm(t *testing.T) {
	s := outboxTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	u, err := s.CreateUser(ctx, "retry_user", []byte("synthetic"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.SaveMessage(ctx, 1, u, "retry_key", "test"); err != nil {
		t.Fatal(err)
	}
	p := &testPublisher{failure: errors.New("injected ambiguous confirm")}
	metrics := &DeliveryMetrics{}
	if worked, err := dispatchOutboxOnce(ctx, s, p, metrics); !worked || err == nil {
		t.Fatal(worked, err)
	}
	var pending bool
	if err = s.db.QueryRowContext(ctx, "SELECT published_at IS NULL AND lease_until IS NULL AND last_failure_at IS NOT NULL AND available_at>clock_timestamp() FROM message_outbox").Scan(&pending); err != nil || !pending {
		t.Fatal("not delayed", pending, err)
	}
	if _, err = s.db.ExecContext(ctx, "UPDATE message_outbox SET available_at=clock_timestamp()"); err != nil {
		t.Fatal(err)
	}
	p.failure = nil
	if worked, err := dispatchOutboxOnce(ctx, s, p, metrics); !worked || err != nil {
		t.Fatal(worked, err)
	}
	if len(p.ids) != 2 || p.ids[0] != p.ids[1] {
		t.Fatal("event ID not stable", p.ids)
	}
	if worked, err := dispatchOutboxOnce(ctx, s, p, metrics); worked || err != nil {
		t.Fatal("confirmed event reclaimed", worked, err)
	}
	m := metrics.Snapshot()
	if m.PublishAttempts != 2 || m.PublishFailures != 1 || m.PublishConfirmed != 1 || m.MarkedPublished != 1 || m.SettlementErrors != 0 {
		t.Fatal(m)
	}
}

func TestOutboxRetryBackoff(t *testing.T) {
	if outboxRetryDelay(1) != 500*time.Millisecond || outboxRetryDelay(2) != time.Second || outboxRetryDelay(100) != 30*time.Second {
		t.Fatal("unexpected retry schedule")
	}
}
