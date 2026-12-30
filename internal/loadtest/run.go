package loadtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
)

const payload = "PulseIM benchmark message (synthetic)"

type runner struct {
	cfg          Config
	base, prefix string
	origin       time.Time
	transport    *http.Transport
	metrics      *http.Client
	clients      []*client
	rooms        []int64
	starts       []atomic.Int64
	received     atomic.Int64
	stopping     atomic.Bool
	readers      sync.WaitGroup
}

func Run(ctx context.Context, cfg Config) (report Report, err error) {
	report.Config = cfg
	report.StartedAt = time.Now().UTC()
	if err = cfg.Validate(); err != nil {
		return report, err
	}
	var id [6]byte
	if _, err = rand.Read(id[:]); err != nil {
		return report, err
	}
	transport := &http.Transport{MaxIdleConns: cfg.Clients + 32, MaxIdleConnsPerHost: cfg.Clients + 32, IdleConnTimeout: 30 * time.Second}
	defer transport.CloseIdleConnections()
	r := &runner{cfg: cfg, base: cfg.base(), prefix: "b" + hex.EncodeToString(id[:]), origin: time.Now(), transport: transport, metrics: newHTTP(transport), clients: make([]*client, cfg.Clients), rooms: make([]int64, cfg.Rooms), starts: make([]atomic.Int64, cfg.Messages)}
	report.RunID = r.prefix
	defer r.stopReaders()
	report.ExpectedDeliveries = cfg.Clients * cfg.Messages
	if report.Idle, err = r.snapshot(ctx); err != nil {
		return report, fmt.Errorf("benchmark diagnostics unavailable (start dedicated server): %w", err)
	}
	if report.Idle.Mode != "memory" && report.Idle.Mode != "postgres" && report.Idle.Mode != "postgres-mq" {
		return report, errors.New("unknown diagnostics mode")
	}
	if report.Idle.Connections != 0 || report.Idle.Pending != 0 {
		return report, errors.New("benchmark requires a fresh server with no connected clients")
	}
	report.Mode = report.Idle.Mode
	if report.Mode == "postgres-mq" {
		if report.Idle, err = r.awaitMQ(ctx, 0, 10*time.Second); err != nil {
			return report, err
		}
	}
	setupStarted := time.Now()
	if err = r.setup(ctx); err != nil {
		return report, fmt.Errorf("setup: %w", err)
	}
	if report.Connected, err = r.awaitConnections(ctx, cfg.Clients, 5*time.Second); err != nil {
		return report, err
	}
	report.SetupSeconds = time.Since(setupStarted).Seconds()
	report.Peak.add(report.Connected)
	// Server and generator are separate processes. Sample server metrics only;
	// sampled peaks are lower bounds, not exact high-water marks.
	sampleCtx, stopSample := context.WithCancel(ctx)
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-ticker.C:
				s, e := r.snapshot(sampleCtx)
				if e == nil {
					report.Peak.add(s)
				} else if sampleCtx.Err() == nil {
					report.MetricsErrors++
				}
			}
		}
	}()
	start := time.Now()
	writes := r.send(ctx)
	report.WriteSeconds = time.Since(start).Seconds()
	deadline := time.NewTimer(cfg.Drain)
	tick := time.NewTicker(10 * time.Millisecond)
	// Keep reading until every planned delivery has been observed, or the
	// bounded drain window ends. A failed HTTP acknowledgement is not retried.
wait:
	for r.received.Load() < int64(report.ExpectedDeliveries) {
		select {
		case <-ctx.Done():
			break wait
		case <-deadline.C:
			break wait
		case <-tick.C:
		}
	}
	deadline.Stop()
	tick.Stop()
	// Short observation grace for unexpected duplicates after completion.
	select {
	case <-ctx.Done():
	case <-time.After(100 * time.Millisecond):
	}
	report.ObservationSeconds = time.Since(start).Seconds()
	stopSample()
	sampleWG.Wait()
	if report.Mode == "postgres-mq" {
		settling := time.Now()
		if report.End, err = r.awaitMQ(ctx, uint64(cfg.Messages), 5*time.Second); err != nil {
			report.MetricsErrors++
		}
		report.MQSettlementSeconds = time.Since(settling).Seconds()
	} else {
		report.End, err = r.snapshot(ctx)
	}
	if err != nil {
		report.MetricsErrors++
	} else {
		report.Peak.add(report.End)
		if report.End.Connections != cfg.Clients || report.End.Pending != 0 {
			report.MetricsErrors++
		}
		if report.End.Evictions >= report.Connected.Evictions {
			report.Evictions = report.End.Evictions - report.Connected.Evictions
		} else {
			report.MetricsErrors++
		}
		a, b := report.Connected.DB, report.End.DB
		if a != nil && b != nil && b.WaitCount >= a.WaitCount && b.WaitNanos >= a.WaitNanos && b.RoomLockQueries >= a.RoomLockQueries && b.RoomLockNanos >= a.RoomLockNanos {
			d := &DBDelta{PoolWaitCount: b.WaitCount - a.WaitCount, PoolWaitMS: milliseconds(time.Duration(b.WaitNanos - a.WaitNanos)), RoomLockQueries: b.RoomLockQueries - a.RoomLockQueries, RoomLockQueryMS: milliseconds(time.Duration(b.RoomLockNanos - a.RoomLockNanos))}
			if d.RoomLockQueries > 0 {
				d.MeanRoomLockQueryMS = d.RoomLockQueryMS / float64(d.RoomLockQueries)
			}
			report.DB = d
		} else if report.Mode != "memory" {
			report.MetricsErrors++
		}
	}
	if report.Mode == "postgres-mq" && !mqHealthy(report.End.MQ, uint64(cfg.Messages)) {
		report.MetricsErrors++
	}
	r.stopReaders()
	if report.Cleaned, err = r.awaitConnections(ctx, 0, 5*time.Second); err != nil {
		report.MetricsErrors++
	}
	// Independently check committed history, including HTTP-ambiguous writes.
	durable, historyErrors, historyErr := r.history(ctx)
	report.HistoryMismatches = historyErrors
	if historyErr != nil {
		report.HistoryMismatches++
		report.HistoryError = historyErr.Error()
	}
	r.finish(&report, writes, durable)
	report.Success = report.Failed == 0 && report.Missing == 0 && report.Duplicates == 0 && report.Unexpected == 0 && report.SocketFailures == 0 && report.HistoryMismatches == 0 && report.DurableMessages == cfg.Messages && report.MetricsErrors == 0 && report.Evictions == 0 && ctx.Err() == nil
	if !report.Success {
		return report, errors.New("benchmark correctness or measurement checks failed; inspect report")
	}
	return report, nil
}

func (r *runner) snapshot(ctx context.Context) (chat.BenchmarkStats, error) {
	var s chat.BenchmarkStats
	err := request(ctx, r.metrics, http.MethodGet, r.base+"/internal/benchmark", nil, http.StatusOK, &s)
	return s, err
}

func mqHealthy(s *chat.MQDiagnostics, expected uint64) bool {
	if s == nil || s.Backlog.Pending != 0 {
		return false
	}
	c := s.Counters
	return c.ConsumerActive && c.ConsumerWorkers > 0 && c.ActiveConsumers == c.ConsumerWorkers && c.Claimed == expected && c.SettlementAttempts == expected && c.PublishAttempts == expected && c.PublishConfirmed == expected && c.MarkedPublished == expected &&
		c.Received == expected && c.HandlerSuccess == expected && c.AckSent == expected &&
		c.PublishFailures == 0 && c.ClaimErrors == 0 && c.SettlementErrors == 0 && c.HandlerFailure == 0 &&
		c.AckErrors == 0 && c.RequeueSent == 0 && c.DeadLetterRequested == 0 && c.Deduplicated == 0 && c.Redelivered == 0
}

func (r *runner) awaitMQ(ctx context.Context, expected uint64, limit time.Duration) (chat.BenchmarkStats, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var last chat.BenchmarkStats
	for {
		s, err := r.snapshot(ctx)
		if err != nil {
			return last, err
		}
		last = s
		if mqHealthy(s.MQ, expected) {
			return s, nil
		}
		select {
		case <-ctx.Done():
			return s, fmt.Errorf("MQ did not reach expected healthy settlement (%d): %w", expected, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (r *runner) awaitConnections(ctx context.Context, n int, limit time.Duration) (chat.BenchmarkStats, error) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for {
		s, err := r.snapshot(ctx)
		if err != nil {
			return s, err
		}
		if s.Connections == n && s.Pending == 0 {
			return s, nil
		}
		select {
		case <-ctx.Done():
			return s, fmt.Errorf("expected %d ready connections: %w", n, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (r *runner) setup(ctx context.Context) error {
	first, e := register(ctx, r.transport, r.base, r.prefix+"_0")
	if e != nil {
		return e
	}
	r.clients[0] = first
	for i := range r.rooms {
		var room chat.Room
		e = request(ctx, first.http, http.MethodPost, r.base+"/api/rooms", map[string]string{"name": fmt.Sprintf("bench-%s-%d", r.prefix, i)}, http.StatusCreated, &room)
		if e != nil {
			return e
		}
		r.rooms[i] = room.ID
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var next atomic.Int64
	var wg sync.WaitGroup
	var once sync.Once
	var failure error
	for range min(r.cfg.Clients, r.cfg.SetupWorkers) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				i := int(next.Add(1)) - 1
				if i >= len(r.clients) {
					return
				}
				c := r.clients[i]
				var err error
				if c == nil {
					c, err = register(ctx, r.transport, r.base, fmt.Sprintf("%s_%d", r.prefix, i))
					r.clients[i] = c
				}
				if err == nil {
					err = c.connect(ctx, r.base)
				}
				if err != nil {
					once.Do(func() { failure = err; cancel() })
					return
				}
				c.deliveries = make([]delivery, r.cfg.Messages)
				r.readers.Add(1)
				go r.read(c)
			}
		}()
	}
	wg.Wait()
	if failure != nil {
		return failure
	}
	return ctx.Err()
}

func (r *runner) stopReaders() {
	r.stopping.Store(true)
	for _, c := range r.clients {
		if c != nil && c.socket != nil {
			_ = c.socket.Close()
		}
	}
	r.readers.Wait()
}

func (r *runner) index(m chat.Message) (int, bool) {
	raw, ok := strings.CutPrefix(m.ClientID, r.prefix+"_")
	if !ok {
		return 0, false
	}
	i, e := strconv.Atoi(raw)
	return i, e == nil && i >= 0 && i < r.cfg.Messages && m.ClientID == r.key(i) && m.RoomID == r.rooms[i%len(r.rooms)] && m.Content == payload && m.ID > 0 && m.Seq > 0
}

func (r *runner) key(i int) string { return fmt.Sprintf("%s_%d", r.prefix, i) }

func (r *runner) read(c *client) {
	defer r.readers.Done()
	for {
		var event chat.Event
		if e := c.socket.ReadJSON(&event); e != nil {
			if !r.stopping.Load() {
				c.failures++
			}
			return
		}
		if event.Type != "message" {
			continue
		}
		if event.Message == nil {
			c.unexpected++
			continue
		}
		m := *event.Message
		i, ok := r.index(m)
		if !ok {
			c.unexpected++
			continue
		}
		sent := r.starts[i].Load()
		now := time.Since(r.origin).Nanoseconds()
		if sent <= 0 || sent > now {
			c.unexpected++
			continue
		}
		if c.deliveries[i].id != 0 {
			c.duplicates++
			continue
		}
		c.deliveries[i] = delivery{id: m.ID, seq: m.Seq, sender: m.SenderID, latency: time.Duration(now - sent)}
		r.received.Add(1)
	}
}

type writeResult struct {
	message  chat.Message
	duration time.Duration
	accepted bool
	error    string
}

func (r *runner) send(ctx context.Context) []writeResult {
	results := make([]writeResult, r.cfg.Messages)
	var next atomic.Int64
	var wg sync.WaitGroup
	for i := range r.cfg.Writers {
		wg.Add(1)
		go func(c *client) {
			defer wg.Done()
			for ctx.Err() == nil {
				index := int(next.Add(1)) - 1
				if index >= r.cfg.Messages {
					return
				}
				room := r.rooms[index%len(r.rooms)]
				started := time.Now()
				r.starts[index].Store(started.Sub(r.origin).Nanoseconds())
				var m chat.Message
				e := request(ctx, c.http, http.MethodPost, fmt.Sprintf("%s/api/rooms/%d/messages", r.base, room), map[string]string{"client_id": r.key(index), "content": payload}, http.StatusCreated, &m)
				mi, valid := r.index(m)
				accepted := e == nil && valid && mi == index && m.SenderID == c.user.ID
				var reason string
				if e != nil {
					reason = e.Error()
				} else if !accepted {
					reason = "unexpected message acknowledgement"
				}
				results[index] = writeResult{m, time.Since(started), accepted, reason}
			}
		}(r.clients[i])
	}
	wg.Wait()
	return results
}

func (r *runner) history(ctx context.Context) ([]chat.Message, int, error) {
	durable := make([]chat.Message, r.cfg.Messages)
	mismatches := 0
	for _, room := range r.rooms {
		var after int64
		for pages := 0; pages <= r.cfg.Messages/100+1; pages++ {
			var page []chat.Message
			err := request(ctx, r.clients[0].http, http.MethodGet, fmt.Sprintf("%s/api/rooms/%d/messages?after_seq=%d&limit=100", r.base, room, after), nil, http.StatusOK, &page)
			if err != nil {
				return durable, mismatches, err
			}
			for _, m := range page {
				i, ok := r.index(m)
				if !ok || m.RoomID != room || m.Seq != after+1 {
					return durable, mismatches + 1, errors.New("invalid history sequence or message")
				}
				after = m.Seq
				if durable[i].ID != 0 {
					mismatches++
				}
				durable[i] = m
			}
			if len(page) < 100 {
				break
			}
		}
	}
	return durable, mismatches, nil
}

func (r *runner) finish(report *Report, writes []writeResult, durable []chat.Message) {
	httpLatencies := make([]time.Duration, 0, len(writes))
	deliveryLatencies := make([]time.Duration, 0, report.ExpectedDeliveries)
	for i, w := range writes {
		d := durable[i]
		if d.ID > 0 {
			report.DurableMessages++
		}
		if w.accepted {
			report.Accepted++
			httpLatencies = append(httpLatencies, w.duration)
			if d.ID != w.message.ID || d.Seq != w.message.Seq || d.SenderID != w.message.SenderID {
				report.HistoryMismatches++
			}
		} else {
			report.Failed++
			if report.FirstWriteError == "" {
				report.FirstWriteError = w.error
				if report.FirstWriteError == "" {
					report.FirstWriteError = "message not attempted before timeout"
				}
			}
		}
		for _, c := range r.clients {
			got := c.deliveries[i]
			if got.id == 0 {
				report.Missing++
				continue
			}
			if got.id != d.ID || got.seq != d.Seq || got.sender != d.SenderID {
				report.Unexpected++
				continue
			}
			report.VerifiedDeliveries++
			deliveryLatencies = append(deliveryLatencies, got.latency)
		}
	}
	for _, c := range r.clients {
		report.Duplicates += c.duplicates
		report.Unexpected += c.unexpected
		report.SocketFailures += c.failures
	}
	report.HTTP = summarize(httpLatencies)
	report.Delivery = summarize(deliveryLatencies)
	if report.WriteSeconds > 0 {
		report.AcceptedPerSecond = float64(report.Accepted) / report.WriteSeconds
	}
	if report.ObservationSeconds > 0 {
		report.VerifiedDeliveriesPerSecond = float64(report.VerifiedDeliveries) / report.ObservationSeconds
	}
}
