package chat

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBenchmarkSnapshotTracksEviction(t *testing.T) {
	s := NewServer(NewMemoryStore())
	sub := s.hub.subscribe(1, 1)
	if !s.hub.activate(sub) {
		t.Fatal("activate")
	}
	snapshot := func() BenchmarkStats {
		t.Helper()
		rec := httptest.NewRecorder()
		s.BenchmarkHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal/benchmark", nil))
		var stats BenchmarkStats
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &stats) != nil {
			t.Fatal(rec.Code)
		}
		return stats
	}
	before := snapshot()
	if before.Connections != 1 || before.OnlineUsers != 1 || before.Pending != 0 || before.Mode != "memory" {
		t.Fatal(before)
	}
	for range 65 {
		s.hub.publish(Event{Type: "message"}, Room{Kind: "channel"})
	}
	after := snapshot()
	if after.Connections != 0 || after.Evictions != before.Evictions+1 || after.OnlineUsers != 0 {
		t.Fatal(after)
	}
}
