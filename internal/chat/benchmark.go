package chat

import (
	"net/http"
	"runtime"
)

// BenchmarkStats exposes aggregate, process-local measurements, not session
// data. The main program mounts this handler only in explicit loopback mode.
type BenchmarkStats struct {
	Mode        string            `json:"mode"`
	Goroutines  int               `json:"goroutines"`
	HeapBytes   uint64            `json:"heap_bytes"`
	GoSysBytes  uint64            `json:"go_sys_bytes"`
	Connections int               `json:"connections"`
	Pending     int               `json:"pending"`
	OnlineUsers int               `json:"online_users"`
	Evictions   uint64            `json:"evictions"`
	DB          *BenchmarkDBStats `json:"db,omitempty"`
}

type BenchmarkDBStats struct {
	Open            int    `json:"open"`
	InUse           int    `json:"in_use"`
	Idle            int    `json:"idle"`
	MaxOpen         int    `json:"max_open"`
	WaitCount       int64  `json:"wait_count"`
	WaitNanos       int64  `json:"wait_ns"`
	RoomLockQueries uint64 `json:"room_lock_queries"`
	RoomLockNanos   uint64 `json:"room_lock_query_ns"`
}

func (s *Server) BenchmarkHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		stats := BenchmarkStats{Mode: "memory", Goroutines: runtime.NumGoroutine(), HeapBytes: mem.HeapAlloc, GoSysBytes: mem.Sys}
		s.hub.mu.Lock()
		stats.OnlineUsers = len(s.hub.online)
		for _, n := range s.hub.online {
			stats.Connections += n
		}
		stats.Pending = len(s.hub.clients) - stats.Connections
		stats.Evictions = s.hub.evicted
		s.hub.mu.Unlock()
		if pg, ok := s.store.(*PostgresStore); ok {
			stats.Mode = "postgres"
			db := pg.db.Stats()
			stats.DB = &BenchmarkDBStats{Open: db.OpenConnections, InUse: db.InUse, Idle: db.Idle, MaxOpen: db.MaxOpenConnections, WaitCount: db.WaitCount, WaitNanos: int64(db.WaitDuration), RoomLockQueries: pg.lockQueries.Load(), RoomLockNanos: pg.lockNanos.Load()}
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, stats)
	})
}
