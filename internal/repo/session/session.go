package session

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	errs "github.com/kkonst40/sso-service/internal/domain/errors"
	"github.com/kkonst40/sso-service/internal/domain/event"
	"github.com/kkonst40/sso-service/internal/domain/model"
	"github.com/kkonst40/sso-service/internal/repo"
	"github.com/kkonst40/sso-service/internal/repo/outbox"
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

// DeleteWithOutbox deletes one session and inserts its invalidation event
// into the outbox atomically.
func (r *Repo) DeleteWithOutbox(
	ctx context.Context,
	userID, deviceID uuid.UUID,
	buildEvent func(sessionID uuid.UUID) (event.Envelope, error),
) (uuid.UUID, error) {
	const query = `
		DELETE FROM sessions
		WHERE user_id = $1 AND device_id = $2
		RETURNING id
	`

	var sessionID uuid.UUID

	err := repo.WithinTx(ctx, r.db, func(ctx context.Context, tx pgx.Tx) error {
		sessionIDs, err := querySessionIDs(ctx, tx, query, userID, deviceID)
		if err != nil {
			return err
		}
		if len(sessionIDs) == 0 {
			// Logout is idempotent: nothing to delete, nothing to publish.
			return nil
		}

		sessionID = sessionIDs[0]

		return enqueueInvalidations(ctx, tx, sessionIDs, buildEvent)
	})
	if err != nil {
		return uuid.Nil(), err
	}

	return sessionID, nil
}

// DeleteAllWithOutbox deletes all user sessions and inserts their
// invalidation events into the outbox atomically.
func (r *Repo) DeleteAllWithOutbox(
	ctx context.Context,
	userID uuid.UUID,
	buildEvent func(sessionID uuid.UUID) (event.Envelope, error),
) ([]uuid.UUID, error) {
	const query = `
		DELETE FROM sessions
		WHERE user_id = $1
		RETURNING id
	`

	var sessionIDs []uuid.UUID

	err := repo.WithinTx(ctx, r.db, func(ctx context.Context, tx pgx.Tx) error {
		ids, err := querySessionIDs(ctx, tx, query, userID)
		if err != nil {
			return err
		}

		sessionIDs = ids

		return enqueueInvalidations(ctx, tx, ids, buildEvent)
	})
	if err != nil {
		return nil, err
	}

	return sessionIDs, nil
}

func querySessionIDs(ctx context.Context, tx pgx.Tx, query string, args ...any) ([]uuid.UUID, error) {
	rows, err := tx.Query(ctx, query, args...)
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

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return sessionIDs, nil
}

func enqueueInvalidations(
	ctx context.Context,
	tx pgx.Tx,
	sessionIDs []uuid.UUID,
	buildEvent func(sessionID uuid.UUID) (event.Envelope, error),
) error {
	for _, sessionID := range sessionIDs {
		evt, err := buildEvent(sessionID)
		if err != nil {
			return fmt.Errorf("build session invalidation event: %w", err)
		}

		if err := outbox.Enqueue(ctx, tx, evt); err != nil {
			return err
		}
	}

	return nil
}
