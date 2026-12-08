-- +goose Up
CREATE TABLE users (
    id UUID PRIMARY KEY,
    login VARCHAR(20) NOT NULL,
    password_hash TEXT NOT NULL,
    CONSTRAINT users_login UNIQUE (login)
);
-- +goose Down
DROP TABLE IF EXISTS users;