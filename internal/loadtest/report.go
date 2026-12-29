package loadtest

import (
	"math"
	"sort"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
)

type Latency struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
	MaxMS   float64 `json:"max_ms"`
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// Nearest-rank empirical percentiles. No samples is explicitly distinguishable
// from a measured zero; callers must examine missing/failed counts as well.
func summarize(values []time.Duration) Latency {
	if len(values) == 0 {
		return Latency{}
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	q := func(p float64) float64 { return milliseconds(values[int(math.Ceil(p*float64(len(values))))-1]) }
	return Latency{Samples: len(values), P50MS: q(.50), P95MS: q(.95), P99MS: q(.99), MaxMS: milliseconds(values[len(values)-1])}
}

type Peak struct {
	Samples         int    `json:"samples"`
	Connections     int    `json:"connections"`
	Goroutines      int    `json:"goroutines"`
	HeapBytes       uint64 `json:"heap_bytes"`
	GoSysBytes      uint64 `json:"go_sys_bytes"`
	DBInUse         int    `json:"db_in_use"`
	DBOpen          int    `json:"db_open"`
	OutboxPending   int64  `json:"outbox_pending"`
	OldestPendingMS int64  `json:"oldest_pending_ms"`
}

func (p *Peak) add(s chat.BenchmarkStats) {
	p.Samples++
	p.Connections = max(p.Connections, s.Connections)
	p.Goroutines = max(p.Goroutines, s.Goroutines)
	p.HeapBytes = max(p.HeapBytes, s.HeapBytes)
	p.GoSysBytes = max(p.GoSysBytes, s.GoSysBytes)
	if s.MQ != nil {
		p.OutboxPending = max(p.OutboxPending, s.MQ.Backlog.Pending)
		p.OldestPendingMS = max(p.OldestPendingMS, s.MQ.Backlog.OldestPendingMS)
	}
	if s.DB != nil {
		p.DBInUse = max(p.DBInUse, s.DB.InUse)
		p.DBOpen = max(p.DBOpen, s.DB.Open)
	}
}

type DBDelta struct {
	PoolWaitCount       int64   `json:"pool_wait_count"`
	PoolWaitMS          float64 `json:"pool_wait_ms"`
	RoomLockQueries     uint64  `json:"room_lock_queries"`
	RoomLockQueryMS     float64 `json:"room_lock_query_ms"`
	MeanRoomLockQueryMS float64 `json:"mean_room_lock_query_ms"`
}

type Report struct {
	Config                      Config              `json:"config"`
	RunID                       string              `json:"run_id"`
	StartedAt                   time.Time           `json:"started_at"`
	Mode                        string              `json:"mode"`
	Success                     bool                `json:"success"`
	Failure                     string              `json:"failure,omitempty"`
	FirstWriteError             string              `json:"first_write_error,omitempty"`
	HistoryError                string              `json:"history_error,omitempty"`
	SetupSeconds                float64             `json:"setup_seconds"`
	WriteSeconds                float64             `json:"write_seconds"`
	ObservationSeconds          float64             `json:"observation_seconds"`
	MQSettlementSeconds         float64             `json:"mq_settlement_seconds,omitempty"`
	Accepted                    int                 `json:"accepted"`
	Failed                      int                 `json:"failed"`
	ExpectedDeliveries          int                 `json:"expected_deliveries"`
	VerifiedDeliveries          int                 `json:"verified_deliveries"`
	Missing                     int                 `json:"missing"`
	Duplicates                  int                 `json:"duplicates"`
	Unexpected                  int                 `json:"unexpected"`
	SocketFailures              int                 `json:"socket_failures"`
	DurableMessages             int                 `json:"durable_messages"`
	HistoryMismatches           int                 `json:"history_mismatches"`
	AcceptedPerSecond           float64             `json:"accepted_per_second"`
	VerifiedDeliveriesPerSecond float64             `json:"verified_deliveries_per_second"`
	HTTP                        Latency             `json:"http_latency"`
	Delivery                    Latency             `json:"delivery_latency"`
	Idle                        chat.BenchmarkStats `json:"idle"`
	Connected                   chat.BenchmarkStats `json:"connected"`
	Peak                        Peak                `json:"sampled_peak"`
	End                         chat.BenchmarkStats `json:"end"`
	Cleaned                     chat.BenchmarkStats `json:"cleaned"`
	MetricsErrors               int                 `json:"metrics_errors"`
	Evictions                   uint64              `json:"evictions"`
	DB                          *DBDelta            `json:"db_delta,omitempty"`
}
