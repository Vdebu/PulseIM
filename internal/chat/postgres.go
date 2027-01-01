package chat

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
)

//go:embed schema.sql
var schema string

type PostgresStore struct {
	db          *sql.DB
	outbox      bool // immutable after OpenPostgresWithOutbox
	lockQueries atomic.Uint64
	lockNanos   atomic.Uint64
}

func OpenPostgres(ctx context.Context, dsn string) (*PostgresStore, error) {
	return OpenPostgresConfigured(ctx, dsn, false, DefaultPostgresPoolConfig())
}

func OpenPostgresWithOutbox(ctx context.Context, dsn string) (*PostgresStore, error) {
	return OpenPostgresConfigured(ctx, dsn, true, DefaultPostgresPoolConfig())
}

func OpenPostgresConfigured(ctx context.Context, dsn string, outbox bool, pool PostgresPoolConfig) (*PostgresStore, error) {
	if err := pool.Validate(); err != nil {
		return nil, err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(pool.MaxOpen)
	db.SetMaxIdleConns(pool.MaxIdle)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if err = initializeSchema(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	return &PostgresStore{db: db, outbox: outbox}, nil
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

const roomColumns = `SELECT r.id,r.kind,CASE WHEN r.kind='direct' THEN
COALESCE((SELECT u.username FROM room_members m JOIN users u ON m.user_id=u.id WHERE m.room_id=r.id AND m.user_id<>$1 LIMIT 1),'')
ELSE r.name END,ARRAY(SELECT m.user_id FROM room_members m WHERE m.room_id=r.id ORDER BY m.user_id)`
const roomAccess = `(r.kind='channel' OR EXISTS(SELECT 1 FROM room_members m WHERE m.room_id=r.id AND m.user_id=$1))`

func (s *PostgresStore) ListRooms(c context.Context, uid int64) ([]RoomSummary, error) {
	rows, err := s.db.QueryContext(c, roomColumns+`,
r.last_seq,COALESCE(rr.read_seq,0),
(SELECT COUNT(*) FROM messages m WHERE m.room_id=r.id AND m.room_seq>COALESCE(rr.read_seq,0) AND m.sender_id<>$1),
CASE WHEN r.kind='direct' THEN COALESCE((SELECT p.read_seq FROM room_reads p JOIN room_members pm
ON pm.room_id=p.room_id AND pm.user_id=p.user_id WHERE p.room_id=r.id AND p.user_id<>$1 LIMIT 1),0) END
FROM rooms r LEFT JOIN room_reads rr ON rr.room_id=r.id AND rr.user_id=$1 WHERE `+roomAccess+" ORDER BY r.id", uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []RoomSummary{}
	for rows.Next() {
		var r RoomSummary
		if err = rows.Scan(&r.ID, &r.Kind, &r.Name, pq.Array(&r.Members), &r.LatestSeq, &r.ReadSeq, &r.Unread, &r.PeerReadSeq); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
func (s *PostgresStore) RoomForUser(c context.Context, rid, uid int64) (Room, error) {
	var r Room
	err := s.db.QueryRowContext(c, roomColumns+" FROM rooms r WHERE "+roomAccess+" AND r.id=$2", uid, rid).Scan(&r.ID, &r.Kind, &r.Name, pq.Array(&r.Members))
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
	return s.queryHistory(c, rid, before, limit, false)
}
func (s *PostgresStore) HistoryAfter(c context.Context, rid, after int64, limit int) ([]Message, error) {
	return s.queryHistory(c, rid, after, limit, true)
}
func (s *PostgresStore) queryHistory(c context.Context, rid, cursor int64, limit int, forward bool) ([]Message, error) {
	query := `SELECT m.id,m.room_id,m.room_seq,m.sender_id,u.username,m.client_id,m.content,m.created_at
FROM messages m JOIN users u ON m.sender_id=u.id WHERE m.room_id=$1 AND `
	if forward {
		query += "m.room_seq>$2 ORDER BY m.room_seq ASC LIMIT $3"
	} else {
		query += "($2::bigint=0 OR m.room_seq<$2) ORDER BY m.room_seq DESC LIMIT $3"
	}
	rows, err := s.db.QueryContext(c, query, rid, cursor, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Message{}
	for rows.Next() {
		var m Message
		if err = rows.Scan(&m.ID, &m.RoomID, &m.Seq, &m.SenderID, &m.Sender, &m.ClientID, &m.Content, &m.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if !forward {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out, nil
}
func (s *PostgresStore) SaveMessage(c context.Context, rid int64, u User, clientID, content string) (Message, bool, error) {
	tx, err := s.db.BeginTx(c, nil)
	if err != nil {
		return Message{}, false, err
	}
	defer tx.Rollback()
	// This row lock is held through COMMIT. A later sequence in this room
	// cannot be allocated/committed until the previous transaction completes.
	var last int64
	lockStarted := time.Now()
	err = tx.QueryRowContext(c, "SELECT last_seq FROM rooms r WHERE "+roomAccess+" AND r.id=$2 FOR UPDATE OF r", u.ID, rid).Scan(&last)
	// Includes SQL execution, acquiring the row lock, round trip, and scheduling.
	// This is an acquisition-query duration, not a pure PostgreSQL lock-wait timer.
	s.lockNanos.Add(uint64(time.Since(lockStarted)))
	s.lockQueries.Add(1)
	if err != nil {
		return Message{}, false, dbErr(err)
	}
	m := Message{RoomID: rid, SenderID: u.ID, Sender: u.Username, ClientID: clientID, Content: content}
	err = tx.QueryRowContext(c, "SELECT id,room_seq,content,created_at FROM messages WHERE room_id=$1 AND sender_id=$2 AND client_id=$3", rid, u.ID, clientID).Scan(&m.ID, &m.Seq, &m.Content, &m.CreatedAt)
	if err == nil {
		if m.Content != content {
			return Message{}, false, ErrConflict
		}
		return m, false, nil // read-only; deferred rollback releases row lock
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Message{}, false, err
	}
	m.Seq = last + 1
	err = tx.QueryRowContext(c, `INSERT INTO messages(room_id,room_seq,sender_id,client_id,content,created_at)
VALUES($1,$2,$3,$4,$5,clock_timestamp()) RETURNING id,created_at`, rid, m.Seq, u.ID, clientID, content).Scan(&m.ID, &m.CreatedAt)
	if err != nil {
		return Message{}, false, dbErr(err)
	}
	if _, err = tx.ExecContext(c, "UPDATE rooms SET last_seq=$2 WHERE id=$1", rid, m.Seq); err != nil {
		return Message{}, false, err
	}
	if s.outbox {
		id, err := randomEventID()
		if err != nil {
			return Message{}, false, err
		}
		if _, err = tx.ExecContext(c, "INSERT INTO message_outbox(event_id,message_id) VALUES($1,$2)", id, m.ID); err != nil {
			return Message{}, false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Message{}, false, err
	}
	return m, true, nil
}
