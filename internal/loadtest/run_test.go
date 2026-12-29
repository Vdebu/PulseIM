package loadtest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
)

func TestPercentiles(t *testing.T) {
	s := summarize([]time.Duration{10 * time.Millisecond, time.Millisecond, 4 * time.Millisecond, 2 * time.Millisecond})
	if s.Samples != 4 || s.P50MS != 2 || s.P95MS != 10 || s.P99MS != 10 || s.MaxMS != 10 {
		t.Fatal(s)
	}
	if summarize(nil).Samples != 0 {
		t.Fatal("empty percentile")
	}
}

func config(url string) Config {
	return Config{URL: url, Clients: 4, Writers: 2, Rooms: 2, Messages: 12, SetupWorkers: 2, Drain: time.Second}
}

func TestConfigRejectsUnsafeTargets(t *testing.T) {
	for _, url := range []string{"https://127.0.0.1:1234", "http://localhost:1234", "http://192.0.2.1:1234", "http://127.0.0.1:1234/api", "http://user:pass@127.0.0.1:1234", "http://127.0.0.1:1234?x=1"} {
		if config(url).Validate() == nil {
			t.Fatal("accepted", url)
		}
	}
	c := config("http://127.0.0.1:1234")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	c.Clients = 1000
	c.Messages = 3000
	if c.Validate() == nil {
		t.Fatal("accepted excess deliveries")
	}
}

func testServer(t *testing.T, store chat.Store, diagnostics bool) *httptest.Server {
	t.Helper()
	app := chat.NewServer(store)
	mux := http.NewServeMux()
	mux.Handle("/api/", app.Handler())
	if diagnostics {
		mux.Handle("/internal/benchmark", app.BenchmarkHandler())
	}
	s := httptest.NewServer(mux)
	t.Cleanup(s.Close)
	return s
}

func TestLoadtestEndToEnd(t *testing.T) {
	s := testServer(t, chat.NewMemoryStore(), true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := Run(ctx, config(s.URL))
	if err != nil || !r.Success || r.Accepted != 12 || r.VerifiedDeliveries != 48 || r.DurableMessages != 12 || r.Cleaned.Connections != 0 || r.Connected.Connections != 4 {
		t.Fatalf("report=%+v err=%v", r, err)
	}
}

// A committed write stripped of its "created" flag simulates a lost live
// notification and ambiguous acknowledgement. The runner must fail even
// though durable history contains every message.
type omitNotificationStore struct {
	chat.Store
	omitted atomic.Bool
}

func (s *omitNotificationStore) SaveMessage(ctx context.Context, rid int64, u chat.User, key, content string) (chat.Message, bool, error) {
	m, created, e := s.Store.SaveMessage(ctx, rid, u, key, content)
	if e == nil && created && s.omitted.CompareAndSwap(false, true) {
		created = false
	}
	return m, created, e
}
func TestLoadtestDetectsMissingDelivery(t *testing.T) {
	s := testServer(t, &omitNotificationStore{Store: chat.NewMemoryStore()}, true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := Run(ctx, config(s.URL))
	if err == nil || r.Success || r.DurableMessages != 12 || r.Failed != 1 || r.Missing != 4 || r.VerifiedDeliveries != 44 {
		t.Fatalf("report=%+v err=%v", r, err)
	}
}

func TestLoadtestRequiresOptIn(t *testing.T) {
	store := chat.NewMemoryStore()
	s := testServer(t, store, false)
	if _, err := Run(context.Background(), config(s.URL)); err == nil || !strings.Contains(err.Error(), "HTTP 404") {
		t.Fatalf("expected normal server diagnostics 404: %v", err)
	}
	users, err := store.ListUsers(context.Background())
	if err != nil || len(users) != 0 {
		t.Fatal("unsafe workload reached registration")
	}
}
