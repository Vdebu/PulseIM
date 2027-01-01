package observability

import (
	"context"
	"sync"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/prometheus/client_golang/prometheus"
)

const sampleInterval = 5 * time.Second
const sampleTimeout = time.Second

type backlogSample struct {
	valid       bool
	lastSuccess time.Time
	errors      uint64
	backlog     chat.OutboxBacklog
}

// A scrape is never a SQL operation. A single background loop samples the
// shared outbox per metrics-enabled gateway; failure suppresses stale values.
type backlogSampler struct {
	query func(context.Context) (chat.OutboxBacklog, error)
	mu    sync.Mutex
	last  backlogSample
}

func (s *backlogSampler) sample(ctx context.Context) {
	queryCtx, cancel := context.WithTimeout(ctx, sampleTimeout)
	defer cancel()
	b, err := s.query(queryCtx)
	if ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.last.valid = err == nil
	if err != nil {
		s.last.errors++
		return
	}
	s.last.backlog = b
	s.last.lastSuccess = time.Now()
}

func (s *backlogSampler) Run(ctx context.Context) {
	// Wait between completed queries instead of trying to catch up missed ticks.
	for ctx.Err() == nil {
		s.sample(ctx)
		t := time.NewTimer(sampleInterval)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
	}
}

func (s *backlogSampler) snapshot() backlogSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

type backlogCollector struct {
	sampler *backlogSampler
	status  []field[backlogSample]
	values  []field[chat.OutboxBacklog]
}

func newBacklogCollector(s *backlogSampler) *backlogCollector {
	return &backlogCollector{sampler: s,
		status: []field[backlogSample]{
			gauge("outbox_sample_success", "Whether the latest completed outbox sample succeeded.", func(s backlogSample) float64 { return flag(s.valid) }),
			gauge("outbox_sample_last_success_timestamp_seconds", "Unix time of last successful outbox sample, zero before success.", func(s backlogSample) float64 {
				if s.lastSuccess.IsZero() {
					return 0
				}
				return float64(s.lastSuccess.Unix())
			}),
			counter("outbox_sample_errors_total", "Failed background outbox sampling attempts.", func(s backlogSample) float64 { return float64(s.errors) }),
		},
		values: []field[chat.OutboxBacklog]{
			gauge("outbox_pending", "Pending outbox rows in the shared database; do not sum across gateways.", func(s chat.OutboxBacklog) float64 { return float64(s.Pending) }),
			gauge("outbox_ready", "Pending outbox rows ready for claim.", func(s chat.OutboxBacklog) float64 { return float64(s.Ready) }),
			gauge("outbox_leased", "Pending outbox rows currently leased.", func(s chat.OutboxBacklog) float64 { return float64(s.Leased) }),
			gauge("outbox_delayed", "Pending outbox rows delayed until retry.", func(s chat.OutboxBacklog) float64 { return float64(s.Delayed) }),
			gauge("outbox_oldest_pending_seconds", "Age of oldest pending outbox row in seconds.", func(s chat.OutboxBacklog) float64 { return float64(s.OldestPendingMS) / 1000 }),
		},
	}
}

func (c *backlogCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, f := range c.status {
		ch <- f.desc
	}
	for _, f := range c.values {
		ch <- f.desc
	}
}

func (c *backlogCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.sampler.snapshot()
	for _, f := range c.status {
		ch <- prometheus.MustNewConstMetric(f.desc, f.kind, f.read(s))
	}
	if !s.valid {
		return
	}
	for _, f := range c.values {
		ch <- prometheus.MustNewConstMetric(f.desc, f.kind, f.read(s.backlog))
	}
}
