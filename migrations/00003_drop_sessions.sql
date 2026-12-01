-- +goose Up
-- Sessions moved to Redis: sso now keeps them as TTL-ed keys next to the
-- refresh tokens, so the Postgres table (and the SESSION_INVALIDATION outbox
-- events built on top of it) is no longer needed.
DROP TABLE IF EXISTS sessions;

-- +goose Down
CREATE TABLE sessions (
    id        UUID PRIMARY KEY,
    user_id   UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    device_id UUID NOT NULL,

    CONSTRAINT sessions_user_device UNIQUE (user_id, device_id)
);
