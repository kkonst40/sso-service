package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	errs "github.com/kkonst40/sso-service/internal/domain/errors"
	"github.com/kkonst40/sso-service/internal/domain/event"
	"github.com/kkonst40/sso-service/internal/repo"
)

// Record is a pending outbox row claimed by the dispatcher.
type Record struct {
	Event    event.Envelope
	Attempts int
}

type Repo struct {
	db *pgxpool.Pool
}

func New(db *pgxpool.Pool) *Repo {
	return &Repo{db: db}
}

// Enqueue inserts an event into the outbox. It must be called with the same
// pgx.Tx that performs the business data change, otherwise the outbox pattern
// loses its atomicity guarantee.
func Enqueue(ctx context.Context, db repo.DBTX, evt event.Envelope) error {
	if evt.Key == "" {
		return errors.New("outbox: event key is empty")
	}
	if err := evt.Validate(); err != nil {
		return fmt.Errorf("outbox: %w", err)
	}

	const query = `
		INSERT INTO outbox (
			id,
			event_type,
			schema_version,
			message_key,
			payload,
			occurred_at
		)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6)
	`

	_, err := db.Exec(
		ctx,
		query,
		evt.ID,
		string(evt.Type),
		evt.SchemaVersion,
		evt.Key,
		string(evt.Payload),
		evt.OccurredAt,
	)
	if err != nil {
		return fmt.Errorf("%w: enqueue event: %w", errs.ErrDatabase, err)
	}

	return nil
}

// FetchPending claims up to limit unpublished rows. Rows are locked with
// SKIP LOCKED, which makes it safe to run several dispatchers concurrently.
// The claim increments attempts, but leaves the row due so a crashed
// dispatcher retries it on the next poll.
func (r *Repo) FetchPending(ctx context.Context, limit int) ([]Record, error) {
	if limit <= 0 {
		return nil, nil
	}

	const query = `
		WITH pending AS (
			SELECT id
			FROM outbox
			WHERE published_at IS NULL
			  AND next_attempt_at <= now()
			ORDER BY created_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox AS o
		SET attempts = o.attempts + 1
		FROM pending
		WHERE o.id = pending.id
		RETURNING
			o.id,
			o.event_type,
			o.schema_version,
			o.message_key,
			o.payload,
			o.occurred_at,
			o.attempts
	`

	rows, err := r.db.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: fetch pending outbox events: %w", errs.ErrDatabase, err)
	}
	defer rows.Close()

	records := make([]Record, 0, limit)
	for rows.Next() {
		var (
			id         uuid.UUID
			eventType  string
			version    int
			key        string
			payload    []byte
			occurredAt time.Time
			attempts   int
		)

		if err := rows.Scan(
			&id,
			&eventType,
			&version,
			&key,
			&payload,
			&occurredAt,
			&attempts,
		); err != nil {
			return nil, fmt.Errorf("%w: scan outbox event: %w", errs.ErrDatabase, err)
		}

		records = append(records, Record{
			Event: event.Envelope{
				ID:            id,
				Type:          event.Type(eventType),
				SchemaVersion: version,
				OccurredAt:    occurredAt,
				Payload:       json.RawMessage(payload),
				Key:           key,
			},
			Attempts: attempts,
		})
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: read outbox events: %w", errs.ErrDatabase, err)
	}

	return records, nil
}

// MarkPublished marks an event as successfully delivered to Kafka.
func (r *Repo) MarkPublished(ctx context.Context, id uuid.UUID) error {
	const query = `
		UPDATE outbox
		SET published_at = now(),
		    last_error = NULL
		WHERE id = $1
		  AND published_at IS NULL
	`

	if _, err := r.db.Exec(ctx, query, id); err != nil {
		return fmt.Errorf("%w: mark outbox event published: %w", errs.ErrDatabase, err)
	}

	return nil
}

// MarkFailed records a delivery error and schedules the next attempt.
func (r *Repo) MarkFailed(ctx context.Context, id uuid.UUID, reason string, retryAt time.Time) error {
	const query = `
		UPDATE outbox
		SET last_error = $2,
		    next_attempt_at = $3
		WHERE id = $1
		  AND published_at IS NULL
	`

	if _, err := r.db.Exec(ctx, query, id, reason, retryAt); err != nil {
		return fmt.Errorf("%w: mark outbox event failed: %w", errs.ErrDatabase, err)
	}

	return nil
}
