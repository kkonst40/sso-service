package user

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

func (r *Repo) GetByID(ctx context.Context, ID uuid.UUID) (model.User, error) {
	const query = `
		SELECT id, login, password_hash
		FROM users
		WHERE id = $1
	`

	var user model.User
	err := r.db.QueryRow(ctx, query, ID).Scan(
		&user.ID,
		&user.Login,
		&user.PasswordHash,
	)

	if err == pgx.ErrNoRows {
		return model.User{}, errs.ErrUserNotFound
	}
	if err != nil {
		return model.User{}, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return user, nil
}

func (r *Repo) GetByLogin(ctx context.Context, login string) (model.User, error) {
	const query = `
		SELECT id, login, password_hash
		FROM users
		WHERE login = $1
	`

	var user model.User
	err := r.db.QueryRow(ctx, query, login).Scan(
		&user.ID,
		&user.Login,
		&user.PasswordHash,
	)

	if err == pgx.ErrNoRows {
		return model.User{}, errs.ErrUserNotFound
	}
	if err != nil {
		return model.User{}, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return user, nil
}

func (r *Repo) GetLoginsByIDs(ctx context.Context, IDs []uuid.UUID) ([]model.UserInfo, error) {
	if len(IDs) == 0 {
		return []model.UserInfo{}, nil
	}

	const query = `
		SELECT id, login
        FROM users
        WHERE id = ANY($1)
	`

	rows, err := r.db.Query(ctx, query, IDs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	var users []model.UserInfo
	for rows.Next() {
		var u model.UserInfo
		if err := rows.Scan(&u.ID, &u.Login); err != nil {
			return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
		}
		users = append(users, u)
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return users, nil
}

func (r *Repo) GetIDsByLogins(ctx context.Context, logins []string) ([]model.UserInfo, error) {
	if len(logins) == 0 {
		return []model.UserInfo{}, nil
	}

	const query = `
		SELECT id, login
        FROM users
        WHERE login = ANY($1)
	`

	rows, err := r.db.Query(ctx, query, logins)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	var users []model.UserInfo
	for rows.Next() {
		var u model.UserInfo
		if err := rows.Scan(&u.ID, &u.Login); err != nil {
			return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
		}
		users = append(users, u)
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return users, nil
}

func (r *Repo) Create(ctx context.Context, user *model.User) error {
	const query = `
		INSERT INTO users (id, login, password_hash)
		VALUES ($1, $2, $3)
	`

	_, err := r.db.Exec(
		ctx,
		query,
		user.ID,
		user.Login,
		user.PasswordHash,
	)

	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if pgErr.Code == repo.UniqueViolationCode {
				if pgErr.ConstraintName == "users_login" {
					return errs.ErrLoginExists
				}
			}
		}

		return fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return nil
}

func (r *Repo) Update(ctx context.Context, user *model.User) error {
	return updateUser(ctx, r.db, user)
}

// UpdateWithOutbox updates the user and inserts the event into the outbox in
// a single transaction. Either both changes are committed or neither is.
func (r *Repo) UpdateWithOutbox(ctx context.Context, user *model.User, evt event.Envelope) error {
	return repo.WithinTx(ctx, r.db, func(ctx context.Context, tx pgx.Tx) error {
		if err := updateUser(ctx, tx, user); err != nil {
			return err
		}

		return outbox.Enqueue(ctx, tx, evt)
	})
}

func updateUser(ctx context.Context, db repo.DBTX, user *model.User) error {
	const query = `
		UPDATE users
		SET 
			login = $1,
			password_hash = $2
		WHERE id = $3
	`

	res, err := db.Exec(ctx, query, user.Login, user.PasswordHash, user.ID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if pgErr.Code == repo.UniqueViolationCode {
				if pgErr.ConstraintName == "users_login_key" {
					return fmt.Errorf("%w: login '%s' taken", errs.ErrLoginExists, user.Login)
				}
			}
		}
		return fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	rowsAffected := res.RowsAffected()

	if rowsAffected == 0 {
		return errs.ErrUserNotFound
	}

	return nil
}

func (r *Repo) Delete(ctx context.Context, ID uuid.UUID) error {
	const query = `
		DELETE FROM users
		WHERE id = $1
	`

	if _, err := r.db.Exec(ctx, query, ID); err != nil {
		return fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return nil
}

func (r *Repo) Exist(ctx context.Context, IDs []uuid.UUID) ([]uuid.UUID, error) {
	const query = `
		SELECT id
		FROM users
		WHERE id = ANY($1)
	`

	rows, err := r.db.Query(ctx, query, IDs)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	existIDs := []uuid.UUID{}
	for rows.Next() {
		var ID uuid.UUID
		if err := rows.Scan(&ID); err != nil {
			return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
		}

		existIDs = append(existIDs, ID)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", errs.ErrDatabase, err)
	}

	return existIDs, nil
}
