package outbox

import (
	"context"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/kkonst40/sso-service/internal/domain/event"
	outboxrepo "github.com/kkonst40/sso-service/internal/repo/outbox"
)

type fakeRepo struct {
	records  []outboxrepo.Record
	fetchErr error

	published []uuid.UUID
	failed    map[uuid.UUID]string
	retryAt   map[uuid.UUID]time.Time
	markErr   error
}

func (f *fakeRepo) FetchPending(context.Context, int) ([]outboxrepo.Record, error) {
	return f.records, f.fetchErr
}

func (f *fakeRepo) MarkPublished(_ context.Context, id uuid.UUID) error {
	f.published = append(f.published, id)
	return f.markErr
}

func (f *fakeRepo) MarkFailed(_ context.Context, id uuid.UUID, reason string, retryAt time.Time) error {
	if f.failed == nil {
		f.failed = make(map[uuid.UUID]string)
		f.retryAt = make(map[uuid.UUID]time.Time)
	}
	f.failed[id] = reason
	f.retryAt[id] = retryAt
	return nil
}

type fakePublisher struct {
	err    error
	keys   []string
	values [][]byte
}

func (f *fakePublisher) Publish(_ context.Context, key string, value []byte) error {
	if f.err != nil {
		return f.err
	}
	f.keys = append(f.keys, key)
	f.values = append(f.values, value)
	return nil
}

func TestDispatcherPublishesAndMarksEvent(t *testing.T) {
	t.Parallel()

	userID := uuid.MustParse("0197c1a2-7d3f-7c4b-9a11-3f4f6c8a2b10")
	evt, err := event.NewLoginUpdate(userID, "alice")
	require.NoError(t, err)

	repo := &fakeRepo{records: []outboxrepo.Record{{Event: evt, Attempts: 1}}}
	publisher := &fakePublisher{}
	dispatcher := New(repo, publisher, Config{})

	dispatcher.process(context.Background())

	require.Len(t, publisher.values, 1)
	require.Equal(t, event.LoginUpdateMessageKey(userID), publisher.keys[0])
	require.Len(t, repo.published, 1)
	require.Equal(t, evt.ID, repo.published[0])

	decoded, err := event.Decode(publisher.values[0])
	require.NoError(t, err)
	require.Equal(t, evt.ID, decoded.ID)
}

func TestDispatcherMarksFailedWhenPublishFails(t *testing.T) {
	t.Parallel()

	evt, err := event.NewLoginUpdate(uuid.New(), "alice")
	require.NoError(t, err)

	repo := &fakeRepo{records: []outboxrepo.Record{{Event: evt, Attempts: 2}}}
	publisher := &fakePublisher{err: errors.New("broker unavailable")}
	dispatcher := New(repo, publisher, Config{})

	dispatcher.process(context.Background())

	require.Empty(t, repo.published)
	require.Contains(t, repo.failed, evt.ID)
	require.True(t, repo.retryAt[evt.ID].After(time.Now()))
}

func TestDispatcherMarksInvalidEventFailedWithoutPublishing(t *testing.T) {
	t.Parallel()

	evt := event.Envelope{
		ID:            uuid.New(),
		Type:          event.TypeLoginUpdate,
		SchemaVersion: event.CurrentSchemaVersion,
		OccurredAt:    time.Now().UTC(),
		Payload:       []byte(`{"user_id":`),
		Key:           event.LoginUpdateMessageKey(uuid.New()),
	}

	repo := &fakeRepo{records: []outboxrepo.Record{{Event: evt, Attempts: 1}}}
	publisher := &fakePublisher{}
	dispatcher := New(repo, publisher, Config{})

	dispatcher.process(context.Background())

	require.Empty(t, publisher.values)
	require.Contains(t, repo.failed, evt.ID)
}

func TestRetryDelay(t *testing.T) {
	t.Parallel()

	tests := []struct {
		attempts int
		want     time.Duration
	}{
		{attempts: 0, want: time.Second},
		{attempts: 1, want: time.Second},
		{attempts: 2, want: 2 * time.Second},
		{attempts: 3, want: 4 * time.Second},
		{attempts: 10, want: time.Minute},
	}

	for _, tt := range tests {
		require.Equal(t, tt.want, retryDelay(tt.attempts))
	}
}
