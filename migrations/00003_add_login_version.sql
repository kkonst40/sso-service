-- +goose Up
ALTER TABLE users
    ADD COLUMN login_version BIGINT NOT NULL DEFAULT 0;

ALTER TABLE users
    ADD CONSTRAINT users_login_version_non_negative
        CHECK (login_version >= 0);

-- +goose Down
ALTER TABLE users DROP CONSTRAINT IF EXISTS users_login_version_non_negative;
ALTER TABLE users DROP COLUMN IF EXISTS login_version;
