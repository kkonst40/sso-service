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
	goredis "github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/kkonst40/svc-sso/internal/config"
	errs "github.com/kkonst40/svc-sso/internal/domain/errors"
	"github.com/kkonst40/svc-sso/internal/domain/event"
	"github.com/kkonst40/svc-sso/internal/domain/model"
	outboxrepo "github.com/kkonst40/svc-sso/internal/repo/outbox"
	sessionrepo "github.com/kkonst40/svc-sso/internal/repo/session"
	userrepo "github.com/kkonst40/svc-sso/internal/repo/user"
	"github.com/kkonst40/svc-sso/internal/service/eventbus"
	outboxservice "github.com/kkonst40/svc-sso/internal/service/outbox"
	"github.com/kkonst40/svc-sso/migrations"
)

var (
	testPool       *pgxpool.Pool
	testBrokers    []string
	testRedis      *goredis.Client
	kafkaContainer *tckafka.KafkaContainer
	pgContainer    *postgres.PostgresContainer
	redisContainer *tcredis.RedisContainer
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

	redisContainer, err = tcredis.Run(ctx, "redis:8-alpine")
	if err != nil {
		log.Fatalf("start redis container: %v", err)
	}
	redisAddr, err := redisContainer.Endpoint(ctx, "")
	if err != nil {
		log.Fatalf("get redis endpoint: %v", err)
	}
	testRedis = goredis.NewClient(&goredis.Options{Addr: redisAddr})
	if err := testRedis.Ping(ctx).Err(); err != nil {
		log.Fatalf("ping redis: %v", err)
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
	_ = testRedis.Close()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	if err := kafkaContainer.Terminate(shutdownCtx); err != nil {
		log.Printf("terminate kafka container: %v", err)
	}
	if err := redisContainer.Terminate(shutdownCtx); err != nil {
		log.Printf("terminate redis container: %v", err)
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
	if err := userRepo.UpdateLoginWithOutbox(ctx, user.ID, newLogin); err != nil {
		t.Fatalf("UpdateLoginWithOutbox() error = %v", err)
	}

	var (
		storedLogin   string
		storedVersion int64
	)
	if err := testPool.QueryRow(ctx, `
		SELECT login, login_version FROM users WHERE id = $1
	`, user.ID).Scan(&storedLogin, &storedVersion); err != nil {
		t.Fatalf("query user login: %v", err)
	}
	if storedLogin != newLogin {
		t.Fatalf("stored login = %q, want %q", storedLogin, newLogin)
	}
	if storedVersion != 1 {
		t.Fatalf("login_version = %d, want 1", storedVersion)
	}

	var (
		eventType  string
		messageKey string
		payload    []byte
		published  bool
	)
	err := testPool.QueryRow(ctx, `
		SELECT event_type, message_key, payload, published_at IS NOT NULL
		FROM outbox
		WHERE message_key = $1
		ORDER BY created_at DESC
		LIMIT 1
	`, event.LoginUpdateMessageKey(user.ID)).Scan(&eventType, &messageKey, &payload, &published)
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
	if loginPayload.UserID != user.ID || loginPayload.Login != newLogin || loginPayload.LoginVersion != 1 {
		t.Fatalf("payload = %+v", loginPayload)
	}
}

func TestUpdateLoginRejectsTakenLogin(t *testing.T) {
	ctx := context.Background()

	existing := createUser(t, uniqueLogin("taken"))
	user := createUser(t, uniqueLogin("moving"))
	userRepo := userrepo.New(testPool)

	err := userRepo.UpdateLoginWithOutbox(ctx, user.ID, existing.Login)
	if !errors.Is(err, errs.ErrLoginExists) {
		t.Fatalf("UpdateLoginWithOutbox() error = %v, want ErrLoginExists", err)
	}

	var storedLogin string
	if err := testPool.QueryRow(ctx, "SELECT login FROM users WHERE id = $1", user.ID).Scan(&storedLogin); err != nil {
		t.Fatalf("query user login: %v", err)
	}
	if storedLogin == existing.Login {
		t.Fatal("taken login was persisted")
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

// --- sessions (Redis) ---

func newSessionRepo(t *testing.T, ttl, graceTTL time.Duration) *sessionrepo.Repo {
	t.Helper()

	return sessionrepo.New(testRedis, ttl, graceTTL)
}

func TestSessionRotateIssuesNewToken(t *testing.T) {
	ctx := context.Background()

	repo := newSessionRepo(t, time.Hour, 30*time.Second)
	userID, deviceID := uuid.New(), uuid.New()

	sid, refreshToken, err := repo.Create(ctx, userID, deviceID)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	session, newToken, err := repo.Rotate(ctx, refreshToken)
	if err != nil {
		t.Fatalf("rotate session: %v", err)
	}
	if session.ID != sid {
		t.Fatalf("session id = %s, want %s", session.ID, sid)
	}
	if session.UserID != userID {
		t.Fatalf("session user = %s, want %s", session.UserID, userID)
	}
	if session.DeviceID != deviceID {
		t.Fatalf("session device = %s, want %s", session.DeviceID, deviceID)
	}
	if newToken == "" || newToken == refreshToken {
		t.Fatal("rotate did not issue a distinct new token")
	}

	// The chain must continue with the new token.
	_, chainedToken, err := repo.Rotate(ctx, newToken)
	if err != nil {
		t.Fatalf("rotate with the new token: %v", err)
	}
	if chainedToken == "" || chainedToken == newToken {
		t.Fatal("second rotation did not issue a distinct token")
	}
}

func TestSessionRotationGraceReturnsSameToken(t *testing.T) {
	ctx := context.Background()

	repo := newSessionRepo(t, time.Hour, 30*time.Second)
	userID, deviceID := uuid.New(), uuid.New()

	_, refreshToken, err := repo.Create(ctx, userID, deviceID)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	// Tab A rotates the shared token.
	_, tabAToken, err := repo.Rotate(ctx, refreshToken)
	if err != nil {
		t.Fatalf("rotate session (tab A): %v", err)
	}

	// Tab B presents the same old token inside the grace window: it must
	// converge on the token tab A received, not start a second chain.
	_, tabBToken, err := repo.Rotate(ctx, refreshToken)
	if err != nil {
		t.Fatalf("rotate session (tab B): %v", err)
	}
	if tabAToken != tabBToken {
		t.Fatalf("tabs diverged: tab A = %q, tab B = %q", tabAToken, tabBToken)
	}
}

func TestSessionRotationReuseRevokesAllUserSessions(t *testing.T) {
	ctx := context.Background()

	grace := 100 * time.Millisecond
	repo := newSessionRepo(t, time.Hour, grace)
	userID := uuid.New()
	deviceA, deviceB := uuid.New(), uuid.New()

	_, tokenA, err := repo.Create(ctx, userID, deviceA)
	if err != nil {
		t.Fatalf("create session A: %v", err)
	}
	_, tokenB, err := repo.Create(ctx, userID, deviceB)
	if err != nil {
		t.Fatalf("create session B: %v", err)
	}

	_, newTokenA, err := repo.Rotate(ctx, tokenA)
	if err != nil {
		t.Fatalf("rotate session A: %v", err)
	}
	// Wait for the grace window to close, then replay the rotated-out token.
	time.Sleep(2 * grace)

	_, _, err = repo.Rotate(ctx, tokenA)
	if !errors.Is(err, errs.ErrTokenReuse) {
		t.Fatalf("rotate with a replayed token error = %v, want ErrTokenReuse", err)
	}

	// The whole session family must be revoked: the rotated token, the
	// current one and the other device's session. The replayed token keeps
	// reporting ErrTokenReuse as long as its tombstone lives.
	if _, _, err := repo.Rotate(ctx, newTokenA); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate after reuse with the current token error = %v, want ErrInvalidRefreshToken", err)
	}
	if _, _, err := repo.Rotate(ctx, tokenB); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate after reuse with the device B token error = %v, want ErrInvalidRefreshToken", err)
	}
	if _, _, err := repo.Rotate(ctx, tokenA); !errors.Is(err, errs.ErrTokenReuse) {
		t.Fatalf("replay after reuse error = %v, want ErrTokenReuse", err)
	}
}

func TestSessionRotateWithUnknownToken(t *testing.T) {
	ctx := context.Background()

	repo := newSessionRepo(t, time.Hour, 30*time.Second)

	if _, _, err := repo.Rotate(ctx, ""); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate with empty token error = %v, want ErrInvalidRefreshToken", err)
	}

	if _, _, err := repo.Rotate(ctx, "not-a-real-token"); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate with garbage token error = %v, want ErrInvalidRefreshToken", err)
	}
}

func TestSessionCreateReplacesSameDeviceSession(t *testing.T) {
	ctx := context.Background()

	repo := newSessionRepo(t, time.Hour, 30*time.Second)
	userID, deviceID := uuid.New(), uuid.New()

	_, oldToken, err := repo.Create(ctx, userID, deviceID)
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	sid, newToken, err := repo.Create(ctx, userID, deviceID)
	if err != nil {
		t.Fatalf("re-create session: %v", err)
	}

	if _, _, err := repo.Rotate(ctx, oldToken); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate with the replaced token error = %v, want ErrInvalidRefreshToken", err)
	}

	session, _, err := repo.Rotate(ctx, newToken)
	if err != nil {
		t.Fatalf("rotate with the fresh token: %v", err)
	}
	if session.ID != sid {
		t.Fatalf("session id = %s, want %s", session.ID, sid)
	}
}

func TestSessionLogoutDeletesSessions(t *testing.T) {
	ctx := context.Background()

	repo := newSessionRepo(t, time.Hour, 30*time.Second)
	userID := uuid.New()
	deviceA, deviceB := uuid.New(), uuid.New()

	_, tokenA, err := repo.Create(ctx, userID, deviceA)
	if err != nil {
		t.Fatalf("create session A: %v", err)
	}
	_, tokenB, err := repo.Create(ctx, userID, deviceB)
	if err != nil {
		t.Fatalf("create session B: %v", err)
	}

	// Per-device logout kills only that device's session.
	if err := repo.Delete(ctx, userID, deviceA); err != nil {
		t.Fatalf("delete session A: %v", err)
	}
	if _, _, err := repo.Rotate(ctx, tokenA); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate after logout error = %v, want ErrInvalidRefreshToken", err)
	}
	if _, _, err := repo.Rotate(ctx, tokenB); err != nil {
		t.Fatalf("rotate with the surviving session B: %v", err)
	}

	// Logout everywhere kills the rest; both logouts are idempotent.
	if err := repo.DeleteAll(ctx, userID); err != nil {
		t.Fatalf("delete all sessions: %v", err)
	}
	if err := repo.DeleteAll(ctx, userID); err != nil {
		t.Fatalf("delete all sessions again: %v", err)
	}
	if _, _, err := repo.Rotate(ctx, tokenB); !errors.Is(err, errs.ErrInvalidRefreshToken) {
		t.Fatalf("rotate after logout everywhere error = %v, want ErrInvalidRefreshToken", err)
	}
}

func TestDispatcherPublishesOutboxEventToKafka(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	truncateOutbox(t)

	user := createUser(t, uniqueLogin("kafka"))
	newLogin := uniqueLogin("kafkarenamed")
	if err := userrepo.New(testPool).UpdateLoginWithOutbox(ctx, user.ID, newLogin); err != nil {
		t.Fatalf("UpdateLoginWithOutbox() error = %v", err)
	}

	var evtID uuid.UUID
	if err := testPool.QueryRow(ctx, `
		SELECT id FROM outbox WHERE message_key = $1 ORDER BY created_at DESC LIMIT 1
	`, event.LoginUpdateMessageKey(user.ID)).Scan(&evtID); err != nil {
		t.Fatalf("query outbox event ID: %v", err)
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
		if decoded.ID == evtID {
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
	if payload.UserID != user.ID || payload.Login != newLogin || payload.LoginVersion != 1 {
		t.Fatalf("payload = %+v", payload)
	}

	waitFor(t, 10*time.Second, func() bool {
		var published bool
		err := testPool.QueryRow(ctx, "SELECT published_at IS NOT NULL FROM outbox WHERE id = $1", evtID).Scan(&published)
		return err == nil && published
	}, "outbox event was not marked as published")
}
