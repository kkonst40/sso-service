//go:build integration

package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/segmentio/kafka-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/kkonst40/sso-service/internal/config"
	"github.com/kkonst40/sso-service/internal/domain/event"
	"github.com/kkonst40/sso-service/internal/domain/model"
	outboxrepo "github.com/kkonst40/sso-service/internal/repo/outbox"
	sessionrepo "github.com/kkonst40/sso-service/internal/repo/session"
	userrepo "github.com/kkonst40/sso-service/internal/repo/user"
	"github.com/kkonst40/sso-service/internal/service/eventbus"
	outboxservice "github.com/kkonst40/sso-service/internal/service/outbox"
	"github.com/kkonst40/sso-service/migrations"
)

var (
	testPool       *pgxpool.Pool
	testBrokers    []string
	kafkaContainer *tckafka.KafkaContainer
	pgContainer    *postgres.PostgresContainer
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	var err error
	pgContainer, err = postgres.Run(
		ctx,
		"postgres:17-alpine",
		postgres.WithDatabase("sso_test"),
		postgres.WithUsername("sso_test"),
		postgres.WithPassword("sso_test"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		log.Fatalf("start postgres container: %v", err)
	}

	dsn, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		log.Fatalf("postgres connection string: %v", err)
	}

	if err := applyMigrations(ctx, dsn); err != nil {
		log.Fatalf("apply sso migrations: %v", err)
	}

	testPool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatalf("create postgres pool: %v", err)
	}

	kafkaContainer, err = tckafka.Run(
		ctx,
		"confluentinc/confluent-local:7.5.0",
		tckafka.WithClusterID("sso-integration"),
	)
	if err != nil {
		log.Fatalf("start kafka container: %v", err)
	}

	testBrokers, err = kafkaContainer.Brokers(ctx)
	if err != nil {
		log.Fatalf("get kafka brokers: %v", err)
	}
	if err := createTopic(ctx, testBrokers[0], event.TopicUserEvents); err != nil {
		log.Fatalf("create kafka topic: %v", err)
	}

	code := m.Run()

	testPool.Close()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	if err := kafkaContainer.Terminate(shutdownCtx); err != nil {
		log.Printf("terminate kafka container: %v", err)
	}
	if err := pgContainer.Terminate(shutdownCtx); err != nil {
		log.Printf("terminate postgres container: %v", err)
	}

	os.Exit(code)
}

func applyMigrations(ctx context.Context, dsn string) error {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return err
	}
	defer func() {
		_ = db.Close()
	}()
	db.SetMaxOpenConns(1)

	provider, err := goose.NewProvider(goose.DialectPostgres, db, migrations.FS)
	if err != nil {
		return err
	}

	_, err = provider.Up(ctx)
	return err
}

func createTopic(ctx context.Context, broker, topic string) error {
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return fmt.Errorf("dial kafka: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	err = conn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
	if err != nil && !errors.Is(err, kafka.TopicAlreadyExists) {
		return fmt.Errorf("create topic %q: %w", topic, err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		partitions, err := conn.ReadPartitions(topic)
		if err == nil && len(partitions) > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("wait for topic %q metadata: %w", topic, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func kafkaConfig(t *testing.T) *config.Config {
	t.Helper()

	host, port, err := net.SplitHostPort(testBrokers[0])
	if err != nil {
		t.Fatalf("parse kafka broker %q: %v", testBrokers[0], err)
	}

	return &config.Config{
		Kafka: config.KafkaConfig{
			Host: host,
			Port: port,
		},
	}
}

func createUser(t *testing.T, login string) *model.User {
	t.Helper()

	user := &model.User{
		ID:           uuid.New(),
		Login:        login,
		PasswordHash: "password-hash",
	}

	if err := userrepo.New(testPool).Create(context.Background(), user); err != nil {
		t.Fatalf("create user: %v", err)
	}

	return user
}

func uniqueLogin(prefix string) string {
	suffix := uuid.New().String()[:8]
	maxPrefixLen := 20 - 1 - len(suffix)
	if len(prefix) > maxPrefixLen {
		prefix = prefix[:maxPrefixLen]
	}

	return prefix + "_" + suffix
}

func truncateOutbox(t *testing.T) {
	t.Helper()

	if _, err := testPool.Exec(context.Background(), "TRUNCATE outbox"); err != nil {
		t.Fatalf("truncate outbox: %v", err)
	}
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatal(message)
}

func TestUpdateLoginWritesOutboxAtomically(t *testing.T) {
	ctx := context.Background()

	user := createUser(t, uniqueLogin("login"))
	userRepo := userrepo.New(testPool)

	newLogin := uniqueLogin("renamed")
	evt, err := event.NewLoginUpdate(user.ID, newLogin)
	if err != nil {
		t.Fatalf("create login update event: %v", err)
	}

	user.Login = newLogin
	if err := userRepo.UpdateWithOutbox(ctx, user, evt); err != nil {
		t.Fatalf("UpdateWithOutbox() error = %v", err)
	}

	var storedLogin string
	if err := testPool.QueryRow(ctx, "SELECT login FROM users WHERE id = $1", user.ID).Scan(&storedLogin); err != nil {
		t.Fatalf("query user login: %v", err)
	}
	if storedLogin != newLogin {
		t.Fatalf("stored login = %q, want %q", storedLogin, newLogin)
	}

	var (
		eventType  string
		messageKey string
		payload    []byte
		published  bool
	)
	err = testPool.QueryRow(ctx, `
		SELECT event_type, message_key, payload, published_at IS NOT NULL
		FROM outbox
		WHERE id = $1
	`, evt.ID).Scan(&eventType, &messageKey, &payload, &published)
	if err != nil {
		t.Fatalf("query outbox event: %v", err)
	}

	if eventType != string(event.TypeLoginUpdate) {
		t.Fatalf("event type = %q, want %q", eventType, event.TypeLoginUpdate)
	}
	if messageKey != event.LoginUpdateMessageKey(user.ID) {
		t.Fatalf("message key = %q, want %q", messageKey, event.LoginUpdateMessageKey(user.ID))
	}
	if published {
		t.Fatal("event is already published, want pending")
	}

	var loginPayload event.LoginUpdatePayload
	if err := json.Unmarshal(payload, &loginPayload); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if loginPayload.UserID != user.ID || loginPayload.Login != newLogin {
		t.Fatalf("payload = %+v", loginPayload)
	}
}

func TestUpdateLoginRollsBackWhenOutboxInsertFails(t *testing.T) {
	ctx := context.Background()

	user := createUser(t, uniqueLogin("rollback"))
	userRepo := userrepo.New(testPool)

	invalidEvent := event.Envelope{
		ID:            uuid.New(),
		Type:          event.TypeLoginUpdate,
		SchemaVersion: event.CurrentSchemaVersion,
		OccurredAt:    time.Now().UTC(),
		Payload:       json.RawMessage(`{"user_id":`),
		Key:           event.LoginUpdateMessageKey(user.ID),
	}

	originalLogin := user.Login
	user.Login = uniqueLogin("shouldrollback")

	err := userRepo.UpdateWithOutbox(ctx, user, invalidEvent)
	if !errors.Is(err, event.ErrInvalidPayload) {
		t.Fatalf("UpdateWithOutbox() error = %v, want invalid payload error", err)
	}

	var storedLogin string
	if err := testPool.QueryRow(ctx, "SELECT login FROM users WHERE id = $1", user.ID).Scan(&storedLogin); err != nil {
		t.Fatalf("query user login: %v", err)
	}
	if storedLogin != originalLogin {
		t.Fatalf("login was not rolled back: got %q, want %q", storedLogin, originalLogin)
	}

	var count int
	if err := testPool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE id = $1", invalidEvent.ID).Scan(&count); err != nil {
		t.Fatalf("count outbox rows: %v", err)
	}
	if count != 0 {
		t.Fatalf("outbox rows = %d, want 0", count)
	}
}

func TestLogoutWritesSessionInvalidationOutbox(t *testing.T) {
	ctx := context.Background()

	user := createUser(t, uniqueLogin("logout"))
	sessionRepo := sessionrepo.New(testPool)

	session := &model.Session{
		ID:       uuid.New(),
		UserID:   user.ID,
		DeviceID: uuid.New(),
	}
	if err := sessionRepo.Create(ctx, session); err != nil {
		t.Fatalf("create session: %v", err)
	}

	var outboxID uuid.UUID
	buildEvent := func(sessionID uuid.UUID) (event.Envelope, error) {
		evt, err := event.NewSessionInvalidation(sessionID, 30)
		if err != nil {
			return event.Envelope{}, err
		}
		outboxID = evt.ID
		return evt, nil
	}

	deletedSessionID, err := sessionRepo.DeleteWithOutbox(ctx, user.ID, session.DeviceID, buildEvent)
	if err != nil {
		t.Fatalf("DeleteWithOutbox() error = %v", err)
	}
	if deletedSessionID != session.ID {
		t.Fatalf("deleted session id = %s, want %s", deletedSessionID, session.ID)
	}

	var sessions int
	if err := testPool.QueryRow(ctx, "SELECT count(*) FROM sessions WHERE id = $1", session.ID).Scan(&sessions); err != nil {
		t.Fatalf("count sessions: %v", err)
	}
	if sessions != 0 {
		t.Fatalf("sessions = %d, want 0", sessions)
	}

	var (
		eventType  string
		messageKey string
		payload    []byte
	)
	err = testPool.QueryRow(ctx, `
		SELECT event_type, message_key, payload
		FROM outbox
		WHERE id = $1
	`, outboxID).Scan(&eventType, &messageKey, &payload)
	if err != nil {
		t.Fatalf("query outbox event: %v", err)
	}

	if eventType != string(event.TypeSessionInvalidation) {
		t.Fatalf("event type = %q, want %q", eventType, event.TypeSessionInvalidation)
	}
	if messageKey != event.SessionInvalidationMessageKey(session.ID) {
		t.Fatalf("message key = %q, want %q", messageKey, event.SessionInvalidationMessageKey(session.ID))
	}

	var invalidation event.SessionInvalidationPayload
	if err := json.Unmarshal(payload, &invalidation); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}
	if invalidation.SessionID != session.ID || invalidation.TTLDays != 30 {
		t.Fatalf("payload = %+v", invalidation)
	}
}

func TestDispatcherPublishesOutboxEventToKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	truncateOutbox(t)

	user := createUser(t, uniqueLogin("kafka"))
	newLogin := uniqueLogin("kafkarenamed")
	evt, err := event.NewLoginUpdate(user.ID, newLogin)
	if err != nil {
		t.Fatalf("create login update event: %v", err)
	}

	user.Login = newLogin
	if err := userrepo.New(testPool).UpdateWithOutbox(ctx, user, evt); err != nil {
		t.Fatalf("UpdateWithOutbox() error = %v", err)
	}

	producer := eventbus.NewProducer(kafkaConfig(t))
	t.Cleanup(func() {
		if err := producer.Close(); err != nil {
			t.Logf("close producer: %v", err)
		}
	})

	dispatcher := outboxservice.New(
		outboxrepo.New(testPool),
		producer,
		outboxservice.Config{
			PollInterval: 20 * time.Millisecond,
			BatchSize:    10,
		},
	)

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		dispatcher.Run(runCtx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
	})

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     testBrokers,
		Topic:       event.TopicUserEvents,
		Partition:   0,
		StartOffset: kafka.FirstOffset,
		MaxWait:     500 * time.Millisecond,
	})
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Logf("close kafka reader: %v", err)
		}
	})

	var message kafka.Message
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("read kafka message: %v", err)
		}

		decoded, err := event.Decode(msg.Value)
		if err != nil {
			continue
		}
		if decoded.ID == evt.ID {
			message = msg
			break
		}
	}

	if string(message.Key) != event.LoginUpdateMessageKey(user.ID) {
		t.Fatalf("kafka key = %q, want %q", message.Key, event.LoginUpdateMessageKey(user.ID))
	}

	decoded, err := event.Decode(message.Value)
	if err != nil {
		t.Fatalf("decode kafka message: %v", err)
	}
	if decoded.Type != event.TypeLoginUpdate {
		t.Fatalf("event type = %q, want %q", decoded.Type, event.TypeLoginUpdate)
	}

	var payload event.LoginUpdatePayload
	if err := decoded.PayloadAs(&payload); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	if payload.UserID != user.ID || payload.Login != newLogin {
		t.Fatalf("payload = %+v", payload)
	}

	waitFor(t, 10*time.Second, func() bool {
		var published bool
		err := testPool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox WHERE id = $1", evt.ID).Scan(&published)
		return err == nil && published
	}, "outbox event was not marked as published")
}
