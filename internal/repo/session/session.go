package session

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	errs "github.com/kkonst40/sso-service/internal/domain/errors"
	"github.com/kkonst40/sso-service/internal/domain/model"
	"github.com/kkonst40/sso-service/internal/repo"
)

type Repo struct {
	db *pgxpool.Pool
}

func New(db *pgxpool.Pool) *Repo {
	return &Repo{
		db: db,
	}
}

func (r *Repo) Create(ctx context.Context, session *model.Session) error {
	const query = `
		INSERT INTO sessions (id, user_id, device_id)
		VALUES ($1, $2, $3)
	`

	_, err := r.db.Exec(ctx, query, session.ID, session.UserID, session.DeviceID)

	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if pgErr.Code == repo.UniqueViolationCode {
				if pgErr.ConstraintName != "sessions_user_device" {
					return errs.ErrSessionExists
				}
			}
		}

		return fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return nil
}

func (r *Repo) Delete(ctx context.Context, userID, deviceID uuid.UUID) (uuid.UUID, error) {
	const query = `
		DELETE FROM sessions
		WHERE user_id = $1 AND device_id = $2
		RETURNING id
	`

	rows, err := r.db.Query(ctx, query, userID, deviceID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	sessionIDs := make([]uuid.UUID, 0, 1)
	for rows.Next() {
		var sessionID uuid.UUID
		if err := rows.Scan(&sessionID); err != nil {
			return uuid.Nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
		}
		sessionIDs = append(sessionIDs, sessionID)
	}

	return sessionIDs[0], nil
}

func (r *Repo) DeleteAll(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	const query = `
		DELETE FROM sessions
		WHERE user_id = $1
		RETURNING id
	`

	rows, err := r.db.Query(ctx, query, userID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	sessionIDs := make([]uuid.UUID, 0, 1)
	for rows.Next() {
		var sessionID uuid.UUID
		if err := rows.Scan(&sessionID); err != nil {
			return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
		}
		sessionIDs = append(sessionIDs, sessionID)
	}

	return sessionIDs, nil
}
