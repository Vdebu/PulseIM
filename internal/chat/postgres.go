package chat

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"

	"github.com/lib/pq"
)

//go:embed schema.sql
var schema string

type PostgresStore struct{ db *sql.DB }

func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(20)
	db.SetMaxIdleConns(5)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if _, err = db.ExecContext(ctx, schema); err != nil {
		db.Close()
		return nil, err
	}
	return &PostgresStore{db: db}, nil
}
func (s *PostgresStore) Close() error { return s.db.Close() }
func dbErr(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	var pe *pq.Error
	if errors.As(err, &pe) && pe.Code == "23505" {
		return ErrConflict
	}
	return err
}
func (s *PostgresStore) CreateUser(c context.Context, n string, h []byte) (User, error) {
	u := User{Username: n, PasswordHash: h}
	err := s.db.QueryRowContext(c, "INSERT INTO users(username,password_hash) VALUES($1,$2) RETURNING id", n, h).Scan(&u.ID)
	return u, dbErr(err)
}
func (s *PostgresStore) UserByName(c context.Context, n string) (User, error) {
	var u User
	err := s.db.QueryRowContext(c, "SELECT id,username,password_hash FROM users WHERE username=$1", n).Scan(&u.ID, &u.Username, &u.PasswordHash)
	return u, dbErr(err)
}
func (s *PostgresStore) ListUsers(c context.Context) ([]User, error) {
	rows, err := s.db.QueryContext(c, "SELECT id,username FROM users ORDER BY username")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []User{}
	for rows.Next() {
		var u User
		if err = rows.Scan(&u.ID, &u.Username); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

const roomsQuery = `SELECT r.id,r.kind,CASE WHEN r.kind='direct' THEN
COALESCE((SELECT u.username FROM room_members m JOIN users u ON m.user_id=u.id WHERE m.room_id=r.id AND m.user_id<>$1 LIMIT 1),'')
ELSE r.name END,ARRAY(SELECT m.user_id FROM room_members m WHERE m.room_id=r.id ORDER BY m.user_id)
FROM rooms r WHERE (r.kind='channel' OR EXISTS(SELECT 1 FROM room_members m WHERE m.room_id=r.id AND m.user_id=$1))`

func (s *PostgresStore) ListRooms(c context.Context, uid int64) ([]Room, error) {
	rows, err := s.db.QueryContext(c, roomsQuery+" ORDER BY r.id", uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Room{}
	for rows.Next() {
		var r Room
		if err = rows.Scan(&r.ID, &r.Kind, &r.Name, pq.Array(&r.Members)); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *PostgresStore) RoomForUser(c context.Context, rid, uid int64) (Room, error) {
	var r Room
	err := s.db.QueryRowContext(c, roomsQuery+" AND r.id=$2", uid, rid).Scan(&r.ID, &r.Kind, &r.Name, pq.Array(&r.Members))
	return r, dbErr(err)
}
func (s *PostgresStore) CreateRoom(c context.Context, n string) (Room, error) {
	r := Room{Kind: "channel", Name: n}
	err := s.db.QueryRowContext(c, "INSERT INTO rooms(kind,name) VALUES('channel',$1) RETURNING id", n).Scan(&r.ID)
	return r, dbErr(err)
}
func (s *PostgresStore) OpenDM(c context.Context, a, b int64) (Room, error) {
	if a == b {
		return Room{}, ErrNotFound
	}
	tx, err := s.db.BeginTx(c, nil)
	if err != nil {
		return Room{}, err
	}
	defer tx.Rollback()
	var count int
	if err = tx.QueryRowContext(c, "SELECT count(*) FROM users WHERE id IN ($1,$2)", a, b).Scan(&count); err != nil {
		return Room{}, err
	}
	if count != 2 {
		return Room{}, ErrNotFound
	}
	lo, hi := a, b
	if lo > hi {
		lo, hi = hi, lo
	}
	key := fmt.Sprintf("%d:%d", lo, hi)
	var rid int64
	err = tx.QueryRowContext(c, "INSERT INTO rooms(kind,direct_key) VALUES('direct',$1) ON CONFLICT(direct_key) DO UPDATE SET direct_key=EXCLUDED.direct_key RETURNING id", key).Scan(&rid)
	if err != nil {
		return Room{}, err
	}
	if _, err = tx.ExecContext(c, "INSERT INTO room_members(room_id,user_id) VALUES($1,$2),($1,$3) ON CONFLICT DO NOTHING", rid, a, b); err != nil {
		return Room{}, err
	}
	if err = tx.Commit(); err != nil {
		return Room{}, err
	}
	return s.RoomForUser(c, rid, a)
}
func (s *PostgresStore) History(c context.Context, rid, before int64, limit int) ([]Message, error) {
	rows, err := s.db.QueryContext(c, `SELECT m.id,m.room_id,m.sender_id,u.username,m.client_id,m.content,m.created_at
FROM messages m JOIN users u ON m.sender_id=u.id WHERE room_id=$1 AND ($2::bigint=0 OR m.id<$2) ORDER BY m.id DESC LIMIT $3`, rid, before, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Message{}
	for rows.Next() {
		var m Message
		if err = rows.Scan(&m.ID, &m.RoomID, &m.SenderID, &m.Sender, &m.ClientID, &m.Content, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}
func (s *PostgresStore) SaveMessage(c context.Context, rid int64, u User, clientID, content string) (Message, bool, error) {
	if _, err := s.RoomForUser(c, rid, u.ID); err != nil {
		return Message{}, false, err
	}
	m := Message{RoomID: rid, SenderID: u.ID, Sender: u.Username, ClientID: clientID, Content: content}
	err := s.db.QueryRowContext(c, `INSERT INTO messages(room_id,sender_id,client_id,content) VALUES($1,$2,$3,$4)
ON CONFLICT(room_id,sender_id,client_id) DO NOTHING RETURNING id,created_at`, rid, u.ID, clientID, content).Scan(&m.ID, &m.CreatedAt)
	if err == nil {
		return m, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Message{}, false, err
	}
	err = s.db.QueryRowContext(c, "SELECT id,content,created_at FROM messages WHERE room_id=$1 AND sender_id=$2 AND client_id=$3", rid, u.ID, clientID).Scan(&m.ID, &m.Content, &m.CreatedAt)
	if err != nil {
		return Message{}, false, err
	}
	if m.Content != content {
		return Message{}, false, ErrConflict
	}
	return m, false, nil
}
