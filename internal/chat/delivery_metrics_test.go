package chat

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestDeliveryMetricsConcurrent(t *testing.T) {
	m := &DeliveryMetrics{}
	m.ConfigureWorkers(4, 2)
	m.ConsumerStarted()
	m.ConsumerStarted()
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				m.claimResult(time.Millisecond, true, nil)
				m.publishResult(time.Millisecond, nil)
				m.settleResult(time.Millisecond, true, nil)
				m.DeliveryReceived(false)
				m.HandlerResult(2*time.Millisecond, nil)
				m.DeliverySettled("ack", nil)
				_ = m.Snapshot()
			}
		}()
	}
	wg.Wait()
	m.publishResult(time.Millisecond, errors.New("failure"))
	m.settleResult(time.Millisecond, false, errors.New("failure"))
	m.DeliveryReceived(true)
	m.Duplicate()
	m.DeliverySettled("retry", nil)
	m.DeliverySettled("dead", nil)
	m.DeliverySettled("ack", errors.New("failure"))
	m.ConsumerEnded()
	if c := m.Snapshot(); !c.ConsumerActive || c.ActiveConsumers != 1 {
		t.Fatal(c)
	}
	m.ConsumerEnded()
	m.ConsumerDisconnected()
	c := m.Snapshot()
	if c.PublishAttempts != 2001 || c.PublishConfirmed != 2000 || c.PublishFailures != 1 || c.MarkedPublished != 2000 ||
		c.Received != 2001 || c.Redelivered != 1 || c.HandlerSuccess != 2000 || c.AckSent != 2000 ||
		c.SettlementErrors != 1 || c.Deduplicated != 1 || c.RequeueSent != 1 || c.DeadLetterRequested != 1 ||
		c.AckErrors != 1 || c.ConsumerActive || c.ConsumerSessions != 2 || c.ActiveConsumers != 0 || c.RelayWorkers != 4 || c.ConsumerWorkers != 2 || c.Claimed != 2000 || c.ClaimCalls != 2000 || c.ClaimSuccessNS != uint64(2000*time.Millisecond) || c.SettlementAttempts != 2001 || c.SettlementElapsedNS != uint64(2001*time.Millisecond) || c.ConsumerDisconnects != 1 ||
		c.PublishElapsedNS != uint64(2001*time.Millisecond) || c.HandlerElapsedNS != uint64(4000*time.Millisecond) {
		t.Fatal(c)
	}
}

func TestOutboxBacklogCategories(t *testing.T) {
	s := outboxTestStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	u, err := s.CreateUser(ctx, "backlog_user", []byte("synthetic"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"ready", "leased", "delayed", "retried", "published"} {
		if _, _, err = s.SaveMessage(ctx, 1, u, key, "test"); err != nil {
			t.Fatal(err)
		}
	}
	_, err = s.db.ExecContext(ctx, `UPDATE message_outbox o SET
	available_at=CASE WHEN m.client_id='delayed' THEN clock_timestamp()+interval '1 hour' ELSE clock_timestamp()-interval '1 second' END,
	lease_token=CASE WHEN m.client_id='leased' THEN 'token' ELSE NULL END,
	lease_until=CASE WHEN m.client_id='leased' THEN clock_timestamp()+interval '1 hour' ELSE NULL END,
	published_at=CASE WHEN m.client_id='published' THEN clock_timestamp() ELSE NULL END,
	attempts=CASE WHEN m.client_id='retried' THEN 2 ELSE 1 END,
	created_at=clock_timestamp()-interval '2 seconds'
	FROM messages m WHERE m.id=o.message_id`)
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.OutboxBacklog(ctx)
	if err != nil || b.Pending != 4 || b.Ready != 2 || b.Leased != 1 || b.Delayed != 1 || b.Retried != 1 || b.OldestPendingMS < 1900 {
		t.Fatal(b, err)
	}
}
