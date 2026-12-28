package chat

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Rotating an existing browser cookie and issuing a new session are atomic.
// A failure before commit must not destroy the previous session.
func (s *PostgresStore) CreateSession(ctx context.Context, session Session, hash, previousHash string) (Session, int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, 0, err
	}
	defer tx.Rollback()
	var replaced int64
	if previousHash != "" {
		err = tx.QueryRowContext(ctx, "DELETE FROM sessions WHERE token_hash=$1 RETURNING id", previousHash).Scan(&replaced)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Session{}, 0, err
		}
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO sessions(user_id,token_hash,user_agent,created_at,expires_at)
VALUES($1,$2,$3,$4,$5) RETURNING id`, session.UserID, hash, session.UserAgent, session.CreatedAt, session.ExpiresAt).Scan(&session.ID)
	if err != nil {
		return Session{}, 0, dbErr(err)
	}
	if err = tx.Commit(); err != nil {
		return Session{}, 0, err
	}
	return session, replaced, nil
}

func (s *PostgresStore) LookupSession(ctx context.Context, hash string, now time.Time) (User, Session, error) {
	var u User
	var session Session
	err := s.db.QueryRowContext(ctx, `SELECT u.id,u.username,s.id,s.user_agent,s.created_at,s.expires_at
FROM sessions s JOIN users u ON s.user_id=u.id
WHERE s.token_hash=$1 AND s.expires_at>$2`, hash, now).Scan(&u.ID, &u.Username, &session.ID, &session.UserAgent, &session.CreatedAt, &session.ExpiresAt)
	session.UserID = u.ID
	return u, session, dbErr(err)
}

func (s *PostgresStore) ListSessions(ctx context.Context, uid int64, now time.Time) ([]Session, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id,user_agent,created_at,expires_at FROM sessions
WHERE user_id=$1 AND expires_at>$2 ORDER BY created_at DESC,id DESC`, uid, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Session{}
	for rows.Next() {
		session := Session{UserID: uid}
		if err := rows.Scan(&session.ID, &session.UserAgent, &session.CreatedAt, &session.ExpiresAt); err != nil {
			return nil, err
		}
		out = append(out, session)
	}
	return out, rows.Err()
}

func (s *PostgresStore) RevokeSession(ctx context.Context, uid, id int64) error {
	result, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE user_id=$1 AND id=$2", uid, id)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresStore) DeleteExpiredSessions(ctx context.Context, now time.Time) (int64, error) {
	result, err := s.db.ExecContext(ctx, "DELETE FROM sessions WHERE expires_at<=$1", now)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
