package chat

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"time"
)

// ClusterNotice carries identifiers only. PostgreSQL remains the source of
// message contents and membership. All notices are repeatable hints.
type ClusterNotice struct {
	Version   int    `json:"version"`
	Kind      string `json:"kind"`
	EventID   string `json:"event_id,omitempty"`
	RoomID    int64  `json:"room_id,omitempty"`
	UserID    int64  `json:"user_id,omitempty"`
	SessionID int64  `json:"session_id,omitempty"`
}

func (n ClusterNotice) Validate() error {
	if n.Version != 1 {
		return errors.New("unsupported cluster notice version")
	}
	switch n.Kind {
	case "message":
		_, err := hex.DecodeString(n.EventID)
		if len(n.EventID) == 32 && err == nil && n.RoomID == 0 && n.UserID == 0 && n.SessionID == 0 {
			return nil
		}
	case "room", "read":
		if n.EventID == "" && n.RoomID > 0 && n.UserID > 0 && n.SessionID == 0 {
			return nil
		}
	case "revoke":
		if n.EventID == "" && n.RoomID == 0 && n.UserID == 0 && n.SessionID > 0 {
			return nil
		}
	}
	return errors.New("invalid cluster notice")
}

type ClusterPublisher interface {
	Publish(context.Context, ClusterNotice) error
}

type directClusterPublisher interface {
	ClusterPublisher
	TargetedRouting() bool
	PublishDirect(context.Context, ClusterNotice, []int64) error
}

type PresenceReader interface {
	Lookup(context.Context, []int64) (map[int64]bool, error)
}

// Cluster mode is deliberately opt-in and requires transactional outbox.
// Mixing clustered and legacy consumers of the same queue loses hints.
func NewClusterServer(store *PostgresStore, publisher ClusterPublisher, presence PresenceReader) (*Server, error) {
	if store == nil || !store.outbox || publisher == nil || presence == nil {
		return nil, errors.New("cluster routing requires PostgreSQL with outbox, publisher and presence")
	}
	s := NewServer(store)
	s.cluster = publisher
	s.presence = presence
	return s, nil
}

// Only active, authenticated sockets contribute to the distributed lease.
// The map is detached; the heartbeat may safely perform network IO later.
func (s *Server) LocalOnlineUsers() map[int64]bool { return s.hub.onlineUsers() }

// HandleOutbox is the RabbitMQ consumer's handler. A successful publish means
// Redis accepted a notice with at least one subscriber, not browser delivery.
// Broker requeue handles transient failures; disconnected gateways catch up
// from committed history rather than expecting Pub/Sub to replay.
func (s *Server) HandleOutbox(ctx context.Context, id string) error {
	if s.cluster == nil {
		return s.NotifyOutboxMessage(ctx, id)
	}
	pg := s.store.(*PostgresStore) // enforced by NewClusterServer
	notice := ClusterNotice{Version: 1, Kind: "message", EventID: id}
	if router, ok := s.cluster.(directClusterPublisher); ok && router.TargetedRouting() {
		room, err := s.outboxRoom(ctx, id)
		if err != nil {
			return err
		}
		if room.Kind == "direct" {
			return router.PublishDirect(ctx, notice, room.Members)
		}
		return router.Publish(ctx, notice)
	}
	var exists int
	if err := pg.db.QueryRowContext(ctx, "SELECT 1 FROM message_outbox WHERE event_id=$1", id).Scan(&exists); err != nil {
		return dbErr(err)
	}
	return s.cluster.Publish(ctx, notice)
}

// Both routing and receiving gateways independently resolve durable membership.
func (s *Server) outboxRoom(ctx context.Context, id string) (Room, error) {
	pg := s.store.(*PostgresStore)
	var roomID, senderID int64
	err := pg.db.QueryRowContext(ctx, `SELECT m.room_id,m.sender_id
FROM message_outbox o JOIN messages m ON m.id=o.message_id WHERE o.event_id=$1`, id).Scan(&roomID, &senderID)
	if err != nil {
		return Room{}, dbErr(err)
	}
	return s.store.RoomForUser(ctx, roomID, senderID)
}

// Each gateway resolves message membership from its own SQL connection. In
// cluster mode sockets receive an availability hint, never message content;
// the browser must retrieve history through the authenticated HTTP API.
func (s *Server) HandleClusterNotice(ctx context.Context, n ClusterNotice) error {
	if s.cluster == nil {
		return errors.New("cluster routing not enabled")
	}
	if err := n.Validate(); err != nil {
		return err
	}
	switch n.Kind {
	case "message":
		room, err := s.outboxRoom(ctx, n.EventID)
		if err != nil {
			return err
		}
		s.hub.publish(Event{Type: "message_available", RoomID: room.ID}, room)
	case "room", "read":
		room, err := s.store.RoomForUser(ctx, n.RoomID, n.UserID)
		if err != nil {
			return err
		}
		if n.Kind == "room" {
			s.hub.publish(Event{Type: "rooms_changed"}, room)
		} else {
			event := Event{Type: "read_changed", RoomID: room.ID}
			if room.Kind == "direct" {
				s.hub.publish(event, room)
			} else {
				s.hub.publishToUser(event, n.UserID)
			}
		}
	case "revoke":
		// A notice must not revoke a still-valid session (e.g. stale or
		// malformed publisher). The SQL delete is the authority.
		pg := s.store.(*PostgresStore)
		var active bool
		err := pg.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=$1 AND expires_at>clock_timestamp())", n.SessionID).Scan(&active)
		if err != nil {
			// Fail closed if we cannot verify the session.
			s.hub.disconnect(n.SessionID)
			return err
		}
		if !active {
			s.hub.disconnect(n.SessionID)
		}
	}
	return nil
}

// Room/read/revoke HTTP transactions have already committed. A failed hint
// must not turn a successful mutation into a misleading HTTP failure.
func (s *Server) notifyCluster(ctx context.Context, n ClusterNotice) {
	if s.cluster == nil {
		return
	}
	work, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.cluster.Publish(work, n); err != nil {
		slog.Warn("cluster control hint unavailable; clients will reconcile")
	}
}

func (s *Server) notifyRoom(ctx context.Context, room Room, uid int64) {
	if s.cluster == nil {
		s.hub.publish(Event{Type: "rooms_changed"}, room)
		return
	}
	s.notifyCluster(ctx, ClusterNotice{Version: 1, Kind: "room", RoomID: room.ID, UserID: uid})
}

func (s *Server) disconnectSession(ctx context.Context, id int64) {
	s.hub.disconnect(id)
	s.notifyCluster(ctx, ClusterNotice{Version: 1, Kind: "revoke", SessionID: id})
}

// Subscriptions are lossy. After (re)subscription close existing sockets so
// clients reauthenticate and reconcile any missed events, including revokes.
func (s *Server) ClusterResync() { s.hub.disconnectAll() }
