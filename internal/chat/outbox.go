package chat

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"log/slog"
	"time"
)

var ErrLeaseLost = errors.New("outbox lease lost")

type OutboxClaim struct {
	EventID  string
	Token    string
	Attempts int64
}

type OutboxStore interface {
	ClaimOutbox(context.Context, time.Duration) (OutboxClaim, error)
	MarkOutboxPublished(context.Context, OutboxClaim) error
	RetryOutbox(context.Context, OutboxClaim, time.Duration) error
}

// A successful Publish means the broker positively confirmed the routed event.
// An error can be ambiguous: the broker may already have accepted it.
type ConfirmPublisher interface {
	Publish(context.Context, string) error
}

func randomEventID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func (s *PostgresStore) ClaimOutbox(ctx context.Context, lease time.Duration) (OutboxClaim, error) {
	if lease < time.Millisecond {
		return OutboxClaim{}, errors.New("invalid outbox lease")
	}
	token, err := randomEventID()
	if err != nil {
		return OutboxClaim{}, err
	}
	var c OutboxClaim
	err = s.db.QueryRowContext(ctx, `WITH next AS (
	SELECT event_id FROM message_outbox
	WHERE published_at IS NULL AND available_at <= clock_timestamp()
	AND (lease_until IS NULL OR lease_until <= clock_timestamp())
	ORDER BY available_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE message_outbox o SET lease_token=$1,lease_until=clock_timestamp()+($2::bigint * interval '1 millisecond'),attempts=o.attempts+1
FROM next WHERE o.event_id=next.event_id RETURNING o.event_id,o.attempts`, token, lease.Milliseconds()).Scan(&c.EventID, &c.Attempts)
	if err != nil {
		return OutboxClaim{}, dbErr(err)
	}
	c.Token = token
	return c, nil
}

func settleOutbox(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (s *PostgresStore) MarkOutboxPublished(ctx context.Context, c OutboxClaim) error {
	return settleOutbox(s.db.ExecContext(ctx, `UPDATE message_outbox SET published_at=clock_timestamp(),lease_token=NULL,lease_until=NULL
WHERE event_id=$1 AND lease_token=$2 AND published_at IS NULL`, c.EventID, c.Token))
}

func (s *PostgresStore) RetryOutbox(ctx context.Context, c OutboxClaim, delay time.Duration) error {
	if delay < 0 {
		return errors.New("invalid retry delay")
	}
	return settleOutbox(s.db.ExecContext(ctx, `UPDATE message_outbox SET available_at=clock_timestamp()+($3::bigint * interval '1 millisecond'),
last_failure_at=clock_timestamp(),lease_token=NULL,lease_until=NULL WHERE event_id=$1 AND lease_token=$2 AND published_at IS NULL`, c.EventID, c.Token, delay.Milliseconds()))
}

func outboxRetryDelay(attempts int64) time.Duration {
	shift := min(max(attempts-1, 0), 6)
	return min(500*time.Millisecond*time.Duration(1<<shift), 30*time.Second)
}

// DispatchOutboxOnce claims one row in a committed SQL statement, then does
// network IO outside the transaction. A dead worker's lease expires.
func DispatchOutboxOnce(ctx context.Context, store OutboxStore, pub ConfirmPublisher) (bool, error) {
	return dispatchOutboxOnce(ctx, store, pub, nil)
}

func dispatchOutboxOnce(ctx context.Context, store OutboxStore, pub ConfirmPublisher, metrics *DeliveryMetrics) (bool, error) {
	claimCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	started := time.Now()
	c, err := store.ClaimOutbox(claimCtx, 30*time.Second)
	cancel()
	if errors.Is(err, ErrNotFound) {
		metrics.claimResult(time.Since(started), false, nil)
		return false, nil
	}
	metrics.claimResult(time.Since(started), err == nil, err)
	if err != nil {
		return false, err
	}
	publishCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	started = time.Now()
	err = pub.Publish(publishCtx, c.EventID)
	metrics.publishResult(time.Since(started), err)
	cancel()
	settleCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	started = time.Now()
	if err != nil {
		// No terminal discard on a transient/ambiguous publish failure.
		settleErr := store.RetryOutbox(settleCtx, c, outboxRetryDelay(c.Attempts))
		metrics.settleResult(time.Since(started), false, settleErr)
		return true, errors.Join(err, settleErr)
	}
	err = store.MarkOutboxPublished(settleCtx, c)
	metrics.settleResult(time.Since(started), true, err)
	return true, err
}

func RunOutbox(ctx context.Context, store OutboxStore, pub ConfirmPublisher) {
	RunOutboxObserved(ctx, store, pub, nil)
}

func RunOutboxObserved(ctx context.Context, store OutboxStore, pub ConfirmPublisher, metrics *DeliveryMetrics) {
	for ctx.Err() == nil {
		worked, err := dispatchOutboxOnce(ctx, store, pub, metrics)
		if ctx.Err() != nil {
			return
		}
		delay := 100 * time.Millisecond
		if err != nil {
			// No DSN, token, message content or broker error body in logs.
			slog.Warn("outbox dispatch failed; event remains retryable")
			delay = time.Second
		} else if worked {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

// Resolve a broker event against canonical committed state, not a payload
// supplied by the broker. Events can reach the consumer before published_at
// is updated: the confirmed-publish marker is not a consume prerequisite.
func (s *Server) NotifyOutboxMessage(ctx context.Context, eventID string) error {
	m, room, err := s.lookupOutboxMessage(ctx, eventID)
	if err != nil {
		return err
	}
	s.hub.publish(Event{Type: "message", Message: &m}, room)
	return nil
}

func (s *Server) lookupOutboxMessage(ctx context.Context, eventID string) (Message, Room, error) {
	pg, ok := s.store.(*PostgresStore)
	if !ok || !pg.outbox {
		return Message{}, Room{}, errors.New("outbox mode required")
	}
	var m Message
	err := pg.db.QueryRowContext(ctx, `SELECT m.id,m.room_id,m.room_seq,m.sender_id,u.username,m.client_id,m.content,m.created_at
FROM message_outbox o JOIN messages m ON m.id=o.message_id JOIN users u ON u.id=m.sender_id WHERE o.event_id=$1`, eventID).
		Scan(&m.ID, &m.RoomID, &m.Seq, &m.SenderID, &m.Sender, &m.ClientID, &m.Content, &m.CreatedAt)
	if err != nil {
		return Message{}, Room{}, dbErr(err)
	}
	room, err := pg.RoomForUser(ctx, m.RoomID, m.SenderID)
	if err != nil {
		return Message{}, Room{}, err
	}
	return m, room, nil
}
