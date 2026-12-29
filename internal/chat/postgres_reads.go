package chat

import (
	"context"
	"database/sql"
	"errors"
)

func (s *PostgresStore) MarkRead(ctx context.Context, rid, uid, seq int64) (ReadState, bool, error) {
	if _, err := s.RoomForUser(ctx, rid, uid); err != nil {
		return ReadState{}, false, err
	}
	if seq <= 0 {
		return ReadState{}, false, ErrInvalidCursor
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReadState{}, false, err
	}
	defer tx.Rollback()
	// The cursor must name a committed message in this room, not an arbitrary
	// future number or a sequence from another room.
	var exists bool
	err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM messages WHERE room_id=$1 AND room_seq=$2)", rid, seq).Scan(&exists)
	if err != nil {
		return ReadState{}, false, err
	}
	if !exists {
		return ReadState{}, false, ErrInvalidCursor
	}
	state := ReadState{RoomID: rid}
	err = tx.QueryRowContext(ctx, `INSERT INTO room_reads(room_id,user_id,read_seq) VALUES($1,$2,$3)
ON CONFLICT(room_id,user_id) DO UPDATE SET read_seq=EXCLUDED.read_seq
WHERE room_reads.read_seq<EXCLUDED.read_seq RETURNING read_seq`, rid, uid, seq).Scan(&state.ReadSeq)
	advanced := err == nil
	if errors.Is(err, sql.ErrNoRows) {
		// A newer read from another device already won; read back the winner.
		err = tx.QueryRowContext(ctx, "SELECT read_seq FROM room_reads WHERE room_id=$1 AND user_id=$2", rid, uid).Scan(&state.ReadSeq)
	}
	if err != nil {
		return ReadState{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return ReadState{}, false, err
	}
	return state, advanced, nil
}
