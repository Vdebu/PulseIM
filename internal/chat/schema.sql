CREATE TABLE IF NOT EXISTS users (
    id BIGSERIAL PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    password_hash BYTEA NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
    id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    token_hash TEXT UNIQUE NOT NULL CHECK (length(token_hash) = 64),
    user_agent TEXT NOT NULL CHECK (length(user_agent) <= 256),
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > created_at)
);
CREATE INDEX IF NOT EXISTS sessions_user_created ON sessions(user_id,created_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS sessions_expiry ON sessions(expires_at);
CREATE TABLE IF NOT EXISTS rooms (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('channel','direct')),
    name TEXT NOT NULL DEFAULT '',
    direct_key TEXT UNIQUE,
    CHECK ((kind = 'direct') = (direct_key IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS channel_name ON rooms(name) WHERE kind='channel';
CREATE TABLE IF NOT EXISTS room_members (
    room_id BIGINT NOT NULL REFERENCES rooms(id) ON DELETE CASCADE,
    user_id BIGINT NOT NULL REFERENCES users(id),
    PRIMARY KEY(room_id,user_id)
);
CREATE INDEX IF NOT EXISTS membership_user ON room_members(user_id,room_id);
CREATE TABLE IF NOT EXISTS messages (
    id BIGSERIAL PRIMARY KEY,
    room_id BIGINT NOT NULL REFERENCES rooms(id),
    sender_id BIGINT NOT NULL REFERENCES users(id),
    client_id TEXT NOT NULL,
    content TEXT NOT NULL CHECK (length(content) BETWEEN 1 AND 2000),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(room_id,sender_id,client_id)
);
CREATE INDEX IF NOT EXISTS history_cursor ON messages(room_id,id DESC);
INSERT INTO rooms(kind,name) VALUES ('channel','general'),('channel','development')
ON CONFLICT DO NOTHING;
