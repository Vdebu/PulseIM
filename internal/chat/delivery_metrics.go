package chat

import (
	"context"
	"sync"
	"time"
)

// DeliveryCounters are process-local, cumulative observations, not a durable
// audit log. An ACK/NACK counter means the client successfully wrote the
// command, not that RabbitMQ or the final browser durably recorded it.
type DeliveryCounters struct {
	RelayWorkers        int    `json:"relay_workers"`
	ConsumerWorkers     int    `json:"consumer_workers"`
	ActiveConsumers     int    `json:"active_consumers"`
	ClaimCalls          uint64 `json:"claim_calls"`
	Claimed             uint64 `json:"claimed"`
	ClaimElapsedNS      uint64 `json:"claim_elapsed_ns"`
	ClaimSuccessNS      uint64 `json:"claim_success_ns"`
	ClaimErrors         uint64 `json:"claim_errors"`
	SettlementAttempts  uint64 `json:"settlement_attempts"`
	SettlementElapsedNS uint64 `json:"settlement_elapsed_ns"`
	PublishAttempts     uint64 `json:"publish_attempts"`
	PublishConfirmed    uint64 `json:"publish_confirmed"`
	PublishFailures     uint64 `json:"publish_failures"`
	PublishElapsedNS    uint64 `json:"publish_elapsed_ns"`
	MarkedPublished     uint64 `json:"marked_published"`
	SettlementErrors    uint64 `json:"settlement_errors"`
	ConsumerActive      bool   `json:"consumer_active"`
	ConsumerSessions    uint64 `json:"consumer_sessions"`
	ConsumerDisconnects uint64 `json:"consumer_disconnects"`
	Received            uint64 `json:"received"`
	Redelivered         uint64 `json:"redelivered"`
	Deduplicated        uint64 `json:"deduplicated"`
	HandlerSuccess      uint64 `json:"handler_success"`
	HandlerFailure      uint64 `json:"handler_failure"`
	HandlerElapsedNS    uint64 `json:"handler_elapsed_ns"`
	AckSent             uint64 `json:"ack_sent"`
	RequeueSent         uint64 `json:"requeue_sent"`
	DeadLetterRequested uint64 `json:"dead_letter_requested"`
	AckErrors           uint64 `json:"ack_errors"`
}

type DeliveryMetrics struct {
	mu sync.Mutex
	c  DeliveryCounters
}

func (m *DeliveryMetrics) change(f func(*DeliveryCounters)) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	f(&m.c)
}
func (m *DeliveryMetrics) Snapshot() DeliveryCounters {
	if m == nil {
		return DeliveryCounters{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.c
}
func (m *DeliveryMetrics) ConfigureWorkers(relays, consumers int) {
	m.change(func(c *DeliveryCounters) { c.RelayWorkers = relays; c.ConsumerWorkers = consumers })
}
func (m *DeliveryMetrics) claimResult(elapsed time.Duration, claimed bool, err error) {
	m.change(func(c *DeliveryCounters) {
		c.ClaimCalls++
		c.ClaimElapsedNS += uint64(elapsed)
		if claimed {
			c.Claimed++
			c.ClaimSuccessNS += uint64(elapsed)
		}
		if err != nil {
			c.ClaimErrors++
		}
	})
}
func (m *DeliveryMetrics) publishResult(elapsed time.Duration, err error) {
	m.change(func(c *DeliveryCounters) {
		c.PublishAttempts++
		c.PublishElapsedNS += uint64(elapsed)
		if err == nil {
			c.PublishConfirmed++
		} else {
			c.PublishFailures++
		}
	})
}
func (m *DeliveryMetrics) settleResult(elapsed time.Duration, published bool, err error) {
	m.change(func(c *DeliveryCounters) {
		c.SettlementAttempts++
		c.SettlementElapsedNS += uint64(elapsed)
		if err != nil {
			c.SettlementErrors++
		} else if published {
			c.MarkedPublished++
		}
	})
}
func (m *DeliveryMetrics) ConsumerStarted() {
	m.change(func(c *DeliveryCounters) { c.ActiveConsumers++; c.ConsumerActive = true; c.ConsumerSessions++ })
}
func (m *DeliveryMetrics) ConsumerEnded() {
	m.change(func(c *DeliveryCounters) { c.ActiveConsumers--; c.ConsumerActive = c.ActiveConsumers > 0 })
}
func (m *DeliveryMetrics) ConsumerDisconnected() {
	m.change(func(c *DeliveryCounters) { c.ConsumerDisconnects++ })
}
func (m *DeliveryMetrics) DeliveryReceived(redelivered bool) {
	m.change(func(c *DeliveryCounters) {
		c.Received++
		if redelivered {
			c.Redelivered++
		}
	})
}
func (m *DeliveryMetrics) Duplicate() { m.change(func(c *DeliveryCounters) { c.Deduplicated++ }) }
func (m *DeliveryMetrics) HandlerResult(elapsed time.Duration, err error) {
	m.change(func(c *DeliveryCounters) {
		c.HandlerElapsedNS += uint64(elapsed)
		if err == nil {
			c.HandlerSuccess++
		} else {
			c.HandlerFailure++
		}
	})
}

// DeliverySettled records successful local AMQP command writes independently
// of handler outcomes. A failed write can result in redelivery.
func (m *DeliveryMetrics) DeliverySettled(action string, err error) {
	m.change(func(c *DeliveryCounters) {
		if err != nil {
			c.AckErrors++
			return
		}
		switch action {
		case "ack":
			c.AckSent++
		case "retry":
			c.RequeueSent++
		case "dead":
			c.DeadLetterRequested++
		}
	})
}

type OutboxBacklog struct {
	Pending         int64 `json:"pending"`
	Ready           int64 `json:"ready"`
	Leased          int64 `json:"leased"`
	Delayed         int64 `json:"delayed"`
	Retried         int64 `json:"retried"`
	OldestPendingMS int64 `json:"oldest_pending_ms"`
}

// One statement and one stable timestamp give mutually exclusive backlog
// categories. Scan only pending rows; do not COUNT all historical events.
func (s *PostgresStore) OutboxBacklog(ctx context.Context) (OutboxBacklog, error) {
	var b OutboxBacklog
	err := s.db.QueryRowContext(ctx, `SELECT count(*),
	count(*) FILTER (WHERE available_at <= statement_timestamp() AND (lease_until IS NULL OR lease_until <= statement_timestamp())),
	count(*) FILTER (WHERE lease_until > statement_timestamp()),
	count(*) FILTER (WHERE available_at > statement_timestamp() AND (lease_until IS NULL OR lease_until <= statement_timestamp())),
	count(*) FILTER (WHERE attempts > 1),
	COALESCE(GREATEST(0, EXTRACT(EPOCH FROM (statement_timestamp()-min(created_at)))*1000),0)::bigint
	FROM message_outbox WHERE published_at IS NULL`).Scan(&b.Pending, &b.Ready, &b.Leased, &b.Delayed, &b.Retried, &b.OldestPendingMS)
	return b, err
}

type MQDiagnostics struct {
	Backlog  OutboxBacklog    `json:"backlog"`
	Counters DeliveryCounters `json:"counters"`
}
