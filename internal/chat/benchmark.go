package chat

import (
	"context"
	"net/http"
	"runtime"
	"time"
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
	MQ          *MQDiagnostics    `json:"mq,omitempty"`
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

type ConnectionStats struct {
	Active, Pending, OnlineUsers int
	Evictions                    uint64
}

// ConnectionSnapshot and DatabaseSnapshot do not issue queries. The same
// process-local measurements are shared by JSON diagnostics and Prometheus.
func (s *Server) ConnectionSnapshot() ConnectionStats {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	stats := ConnectionStats{OnlineUsers: len(s.hub.online), Evictions: s.hub.evicted}
	for _, n := range s.hub.online {
		stats.Active += n
	}
	stats.Pending = len(s.hub.clients) - stats.Active
	return stats
}

func (pg *PostgresStore) DatabaseSnapshot() BenchmarkDBStats {
	db := pg.db.Stats()
	return BenchmarkDBStats{Open: db.OpenConnections, InUse: db.InUse, Idle: db.Idle, MaxOpen: db.MaxOpenConnections, WaitCount: db.WaitCount, WaitNanos: int64(db.WaitDuration), RoomLockQueries: pg.lockQueries.Load(), RoomLockNanos: pg.lockNanos.Load()}
}

func (s *Server) BenchmarkHandler() http.Handler {
	return s.DiagnosticsHandler(nil)
}

func (s *Server) DiagnosticsHandler(metrics *DeliveryMetrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		stats := BenchmarkStats{Mode: "memory", Goroutines: runtime.NumGoroutine(), HeapBytes: mem.HeapAlloc, GoSysBytes: mem.Sys}
		connections := s.ConnectionSnapshot()
		stats.OnlineUsers, stats.Connections, stats.Pending, stats.Evictions = connections.OnlineUsers, connections.Active, connections.Pending, connections.Evictions
		if pg, ok := s.store.(*PostgresStore); ok {
			stats.Mode = "postgres"
			if pg.outbox && metrics != nil {
				ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
				b, err := pg.OutboxBacklog(ctx)
				cancel()
				if err != nil {
					w.Header().Set("Cache-Control", "no-store")
					http.Error(w, "outbox diagnostics unavailable", http.StatusServiceUnavailable)
					return
				}
				stats.Mode = "postgres-mq"
				stats.MQ = &MQDiagnostics{Backlog: b, Counters: metrics.Snapshot()}
			}
			db := pg.DatabaseSnapshot()
			stats.DB = &db
		}
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, stats)
	})
}
