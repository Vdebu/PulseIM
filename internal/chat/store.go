package chat

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("already exists")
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
	SenderID  int64     `json:"sender_id"`
	Sender    string    `json:"sender"`
	ClientID  string    `json:"client_id"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"created_at"`
}

// Store keeps transport independent of storage; a database is not required for tests.
type Store interface {
	CreateUser(context.Context, string, []byte) (User, error)
	UserByName(context.Context, string) (User, error)
	ListUsers(context.Context) ([]User, error)
	ListRooms(context.Context, int64) ([]Room, error)
	CreateRoom(context.Context, string) (Room, error)
	OpenDM(context.Context, int64, int64) (Room, error)
	RoomForUser(context.Context, int64, int64) (Room, error)
	History(context.Context, int64, int64, int) ([]Message, error)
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
