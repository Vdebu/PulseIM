package chat

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/testsupport"
)

func TestPostgresPoolConfig(t *testing.T) {
	for _, tc := range []struct {
		open, idle string
		want       PostgresPoolConfig
	}{{"", "", PostgresPoolConfig{20, 5}}, {"2", "", PostgresPoolConfig{2, 2}}, {"8", "0", PostgresPoolConfig{8, 0}}, {"100", "100", PostgresPoolConfig{100, 100}}} {
		got, err := ParsePostgresPoolConfig(tc.open, tc.idle)
		if err != nil || got != tc.want {
			t.Fatalf("pool %q/%q: %+v, %v", tc.open, tc.idle, got, err)
		}
	}
	for _, tc := range [][2]string{{"0", ""}, {"101", ""}, {"-1", ""}, {"02", ""}, {"+2", ""}, {"2", "3"}, {"2", "-1"}, {"2", " 1"}, {"", "invalid"}} {
		if _, err := ParsePostgresPoolConfig(tc[0], tc[1]); err == nil {
			t.Fatalf("accepted invalid budget %q/%q", tc[0], tc[1])
		}
	}
	if _, err := OpenPostgresConfigured(context.Background(), "", false, PostgresPoolConfig{}); err == nil {
		t.Fatal("invalid programmatic budget accepted")
	}
}

// Saturate a real SQL pool without overloading the database: the third caller
// queues in database/sql and its own deadline expires. Release the held slots
// and prove normal work resumes. No throughput or cluster limit claim.
func TestPostgresPoolBudgetAndWait(t *testing.T) {
	dsn := testsupport.SchemaDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := OpenPostgresConfigured(ctx, dsn, true, PostgresPoolConfig{MaxOpen: 2, MaxIdle: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	one, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer one.Close()
	two, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer two.Close()
	before := s.db.Stats()
	if before.MaxOpenConnections != 2 || before.OpenConnections != 2 || before.InUse != 2 {
		t.Fatalf("unexpected saturated pool: %+v", before)
	}
	short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	err = s.db.PingContext(short)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third connection did not wait for a slot: %v", err)
	}
	after := s.db.Stats()
	if after.OpenConnections != 2 || after.WaitCount != before.WaitCount+1 || after.WaitDuration <= before.WaitDuration {
		t.Fatalf("unexpected pool wait stats: before=%+v after=%+v", before, after)
	}
	if err = one.Close(); err != nil {
		t.Fatal(err)
	}
	if err = two.Close(); err != nil {
		t.Fatal(err)
	}
	if err = s.db.PingContext(ctx); err != nil {
		t.Fatal("pool did not recover", err)
	}
	if now := s.db.Stats(); now.InUse != 0 || now.Idle != 0 || now.OpenConnections != 0 {
		t.Fatalf("zero-idle policy not applied: %+v", now)
	}
	t.Logf("DB_POOL_BUDGET_OK: max_open=2, saturated=%d, wait_count_delta=%d, wait_ms=%.1f, recovered=true", before.InUse, after.WaitCount-before.WaitCount, float64(after.WaitDuration-before.WaitDuration)/float64(time.Millisecond))
}
