package chat

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrConflict      = errors.New("already exists")
	ErrInvalidCursor = errors.New("invalid message cursor")
)

type User struct {
	ID           int64  `json:"id"`
	Username     string `json:"username"`
	PasswordHash []byte `json:"-"`
}

type Room struct {
	ID      int64   `json:"id"`
	Kind    string  `json:"kind"`
	Name    string  `json:"name"`
	Members []int64 `json:"-"`
}

type Message struct {
	ID        int64     `json:"id"`
	RoomID    int64     `json:"room_id"`
	Seq       int64     `json:"room_seq"`
	SenderID  int64     `json:"sender_id"`
	Sender    string    `json:"sender"`
	ClientID  string    `json:"client_id"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// RoomSummary is a point-in-time, user-specific inbox view. PeerReadSeq is
// only exposed within a two-person direct room; channels have no read receipt.
type RoomSummary struct {
	Room
	LatestSeq   int64  `json:"latest_seq"`
	ReadSeq     int64  `json:"read_seq"`
	Unread      int64  `json:"unread_count"`
	PeerReadSeq *int64 `json:"peer_read_seq,omitempty"`
}

type ReadState struct {
	RoomID  int64 `json:"room_id"`
	ReadSeq int64 `json:"read_seq"`
}

// Session describes an authenticated browser login, not a physical device.
// The public ID is deliberately distinct from the private bearer token.
type Session struct {
	ID        int64     `json:"id"`
	UserID    int64     `json:"-"`
	UserAgent string    `json:"user_agent"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Store keeps transport independent of storage; a database is not required for tests.
type Store interface {
	CreateUser(context.Context, string, []byte) (User, error)
	UserByName(context.Context, string) (User, error)
	ListUsers(context.Context) ([]User, error)
	CreateSession(ctx context.Context, session Session, tokenHash, previousHash string) (created Session, replacedID int64, err error)
	LookupSession(context.Context, string, time.Time) (User, Session, error)
	ListSessions(context.Context, int64, time.Time) ([]Session, error)
	RevokeSession(context.Context, int64, int64) error
	DeleteExpiredSessions(context.Context, time.Time) (int64, error)
	ListRooms(context.Context, int64) ([]RoomSummary, error)
	CreateRoom(context.Context, string) (Room, error)
	OpenDM(context.Context, int64, int64) (Room, error)
	RoomForUser(context.Context, int64, int64) (Room, error)
	History(context.Context, int64, int64, int) ([]Message, error)
	HistoryAfter(context.Context, int64, int64, int) ([]Message, error)
	MarkRead(context.Context, int64, int64, int64) (ReadState, bool, error)
	SaveMessage(context.Context, int64, User, string, string) (Message, bool, error)
}

func roomAllows(r Room, userID int64) bool {
	if r.Kind == "channel" {
		return true
	}
	for _, id := range r.Members {
		if id == userID {
			return true
		}
	}
	return false
}
