package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"
	"uuid"

	outboxrepo "github.com/kkonst40/sso-service/internal/repo/outbox"
)

const (
	defaultPollInterval = 200 * time.Millisecond
	defaultBatchSize    = 100
	maxRetryDelay       = time.Minute
)

// Repository is the persistence port used by the dispatcher.
type Repository interface {
	FetchPending(ctx context.Context, limit int) ([]outboxrepo.Record, error)
	MarkPublished(ctx context.Context, id uuid.UUID) error
	MarkFailed(ctx context.Context, id uuid.UUID, reason string, retryAt time.Time) error
}

// Publisher writes a single event to the event bus.
type Publisher interface {
	Publish(ctx context.Context, key string, value []byte) error
}

type Config struct {
	PollInterval time.Duration
	BatchSize    int
}

// Dispatcher periodically moves pending outbox rows to Kafka. It is a
// background relay: HTTP handlers only write to PostgreSQL, so Kafka
// unavailability never fails a user request.
type Dispatcher struct {
	repo         Repository
	publisher    Publisher
	pollInterval time.Duration
	batchSize    int
	logger       *slog.Logger
}

func New(repo Repository, publisher Publisher, cfg Config) *Dispatcher {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	}

	return &Dispatcher{
		repo:         repo,
		publisher:    publisher,
		pollInterval: cfg.PollInterval,
		batchSize:    cfg.BatchSize,
		logger:       slog.Default(),
	}
}

// Run polls the outbox until ctx is cancelled.
func (d *Dispatcher) Run(ctx context.Context) {
	ticker := time.NewTicker(d.pollInterval)
	defer ticker.Stop()

	d.process(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.process(ctx)
		}
	}
}

func (d *Dispatcher) process(ctx context.Context) {
	records, err := d.repo.FetchPending(ctx, d.batchSize)
	if err != nil {
		if ctx.Err() == nil {
			d.logger.Error("outbox_fetch_failed", "error", err)
		}
		return
	}

	if len(records) == 0 {
		return
	}

	published := 0
	for _, record := range records {
		event := record.Event

		value, err := event.MarshalBinary()
		if err != nil {
			d.fail(ctx, record, fmt.Errorf("marshal event: %w", err))
			continue
		}

		if err := d.publisher.Publish(ctx, event.Key, value); err != nil {
			// Most likely the broker is unavailable. Leave the rest of the
			// batch for the next poll instead of hammering the broker.
			d.fail(ctx, record, fmt.Errorf("publish event: %w", err))
			return
		}

		if err := d.repo.MarkPublished(ctx, event.ID); err != nil {
			// The event is already in Kafka but stays in the outbox, so it
			// will be published again. Delivery is at-least-once; consumers
			// must be idempotent.
			d.logger.Error(
				"outbox_mark_published_failed",
				"event_id", event.ID,
				"event_type", event.Type,
				"error", err,
			)
			continue
		}

		published++
	}

	if published > 0 {
		d.logger.Debug(
			"outbox_batch_processed",
			"published", published,
			"fetched", len(records),
		)
	}
}

func (d *Dispatcher) fail(ctx context.Context, record outboxrepo.Record, cause error) {
	retryAt := time.Now().Add(retryDelay(record.Attempts))

	d.logger.Error(
		"outbox_event_dispatch_failed",
		"event_id", record.Event.ID,
		"event_type", record.Event.Type,
		"attempts", record.Attempts,
		"retry_at", retryAt,
		"error", cause,
	)

	if err := d.repo.MarkFailed(ctx, record.Event.ID, cause.Error(), retryAt); err != nil {
		d.logger.Error(
			"outbox_mark_failed_failed",
			"event_id", record.Event.ID,
			"error", err,
		)
	}
}

func retryDelay(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	shift := min(attempts-1, 6) // 1s, 2s, 4s, ... capped at 64s
	delay := time.Second << shift
	if delay > maxRetryDelay {
		return maxRetryDelay
	}

	return delay
}
