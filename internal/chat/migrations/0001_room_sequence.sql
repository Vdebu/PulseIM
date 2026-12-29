-- Existing history has no recoverable commit order. Backfill a deterministic
-- legacy order by id once; new messages use an atomic per-room counter.
ALTER TABLE rooms ADD COLUMN last_seq BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0);
ALTER TABLE messages ADD COLUMN room_seq BIGINT;

WITH ranked AS (
    SELECT id, ROW_NUMBER() OVER (PARTITION BY room_id ORDER BY id) AS seq
    FROM messages
)
UPDATE messages m SET room_seq = ranked.seq FROM ranked WHERE m.id = ranked.id;

UPDATE rooms r SET last_seq = counts.max_seq
FROM (SELECT room_id, MAX(room_seq) AS max_seq FROM messages GROUP BY room_id) counts
WHERE r.id = counts.room_id;

ALTER TABLE messages ALTER COLUMN room_seq SET NOT NULL;
ALTER TABLE messages ADD CONSTRAINT messages_room_seq_positive CHECK (room_seq > 0);
ALTER TABLE messages ADD CONSTRAINT messages_room_seq_unique UNIQUE (room_id, room_seq);

CREATE TABLE room_reads (
    room_id BIGINT NOT NULL REFERENCES rooms(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    read_seq BIGINT NOT NULL CHECK (read_seq > 0),
    PRIMARY KEY (room_id, user_id),
    FOREIGN KEY (room_id, read_seq) REFERENCES messages(room_id, room_seq)
);
CREATE INDEX room_reads_user ON room_reads(user_id, room_id);
