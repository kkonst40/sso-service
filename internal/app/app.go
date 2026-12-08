package app

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kkonst40/sso-service/internal/api/handler"
	"github.com/kkonst40/sso-service/internal/api/middleware"
	"github.com/kkonst40/sso-service/internal/config"
	pb "github.com/kkonst40/sso-service/internal/gen/user"
	outboxrepo "github.com/kkonst40/sso-service/internal/repo/outbox"
	sessionrepo "github.com/kkonst40/sso-service/internal/repo/session"
	userrepo "github.com/kkonst40/sso-service/internal/repo/user"
	"github.com/kkonst40/sso-service/internal/service/auth"
	"github.com/kkonst40/sso-service/internal/service/credvalidator"
	"github.com/kkonst40/sso-service/internal/service/eventbus"
	outboxservice "github.com/kkonst40/sso-service/internal/service/outbox"
	"github.com/kkonst40/sso-service/internal/service/pwdhasher"
	userservice "github.com/kkonst40/sso-service/internal/service/user"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

type App struct {
	httpServer       *http.Server
	grpcServer       *grpc.Server
	grpcPort         string
	db               *pgxpool.Pool
	redis            *redis.Client
	eventProducer    *eventbus.Producer
	outboxDispatcher *outboxservice.Dispatcher
	outboxCtx        context.Context
	outboxCancel     context.CancelFunc
	outboxDone       chan struct{}
}

func New(cfg *config.Config) (*App, error) {
	db, err := SetupDB(cfg.DB.User, cfg.DB.Password, cfg.DB.Host, cfg.DB.Port, cfg.DB.DBName)
	if err != nil {
		return nil, err
	}

	redisClient, err := SetupRedis(cfg.Redis.Host, cfg.Redis.Port, cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		db.Close()
		return nil, err
	}

	eventProducer := eventbus.NewProducer(cfg)

	var (
		jwtProvider   = auth.NewJWTProvider(cfg)
		pwdHasher     = pwdhasher.New()
		credValidator = credvalidator.New(cfg)
	)

	var (
		userRepo    = userrepo.New(db)
		sessionRepo = sessionrepo.New(redisClient, cfg.Refresh.TTL(), cfg.Refresh.GraceTTL())
		outboxRepo  = outboxrepo.New(db)
		userService = userservice.New(
			jwtProvider,
			pwdHasher,
			credValidator,
			userRepo,
			sessionRepo,
		)
		userHandler = handler.New(userService, cfg)
	)

	outboxDispatcher := outboxservice.New(
		outboxRepo,
		eventProducer,
		outboxservice.Config{
			PollInterval: time.Duration(cfg.Outbox.PollIntervalMillis) * time.Millisecond,
			BatchSize:    cfg.Outbox.BatchSize,
		},
	)

	outboxCtx, outboxCancel := context.WithCancel(context.Background())

	router := http.NewServeMux()

	noAuthStack := middleware.CreateStack(
		middleware.Recovery,
		middleware.Timeout(3*time.Second),
	)

	authStack := middleware.CreateStack(
		middleware.Recovery,
		middleware.Timeout(3*time.Second),
		middleware.Auth(jwtProvider),
	)

	router.Handle("POST /login", noAuthStack(http.HandlerFunc(userHandler.Login)))
	router.Handle("POST /register", noAuthStack(http.HandlerFunc(userHandler.Create)))
	router.Handle("POST /refresh", noAuthStack(http.HandlerFunc(userHandler.Refresh)))

	router.Handle("GET /me", authStack(http.HandlerFunc(userHandler.Me)))
	router.Handle("POST /logout", authStack(http.HandlerFunc(userHandler.Logout)))
	router.Handle("PUT /updatelogin", authStack(http.HandlerFunc(userHandler.UpdateLogin)))
	router.Handle("PUT /updatepassword", authStack(http.HandlerFunc(userHandler.UpdatePassword)))
	router.Handle("DELETE /{id}", authStack(http.HandlerFunc(userHandler.Delete)))

	httpServer := &http.Server{
		Addr:    ":" + cfg.RestPort,
		Handler: router,
	}

	grpcServer := grpc.NewServer()
	userGRPC := handler.NewUserGRPCHandler(userService)
	pb.RegisterUserServiceServer(grpcServer, userGRPC)

	return &App{
		httpServer:       httpServer,
		grpcServer:       grpcServer,
		grpcPort:         cfg.GrpcPort,
		db:               db,
		redis:            redisClient,
		eventProducer:    eventProducer,
		outboxDispatcher: outboxDispatcher,
		outboxCtx:        outboxCtx,
		outboxCancel:     outboxCancel,
		outboxDone:       make(chan struct{}),
	}, nil
}

func (a *App) Run() error {
	go func() {
		defer close(a.outboxDone)
		a.outboxDispatcher.Run(a.outboxCtx)
	}()

	errChan := make(chan error, 2)

	go func() {
		err := a.httpServer.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			errChan <- fmt.Errorf("HTTP serve error: %w", err)
			return
		}
		errChan <- nil
	}()

	go func() {
		grpcListener, err := net.Listen("tcp", ":"+a.grpcPort)
		if err != nil {
			errChan <- fmt.Errorf("gRPC listener error: %w", err)
			return
		}

		err = a.grpcServer.Serve(grpcListener)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errChan <- fmt.Errorf("gRPC serve error: %w", err)
			return
		}
		errChan <- nil
	}()

	if err := <-errChan; err != nil {
		return err
	}

	return <-errChan
}

func (a *App) Shutdown(ctx context.Context) {
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()

		if err := a.httpServer.Shutdown(ctx); err != nil {
			log.Println("HTTP server shutdown error", "error", err.Error())
			if closeErr := a.httpServer.Close(); closeErr != nil {
				log.Println("HTTP server force close error", "error", closeErr.Error())
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()

		stopped := make(chan struct{})
		go func() {
			a.grpcServer.GracefulStop()
			close(stopped)
		}()

		select {
		case <-stopped:
		case <-ctx.Done():
			log.Println("gRPC graceful stop timeout", "error", ctx.Err().Error())
			a.grpcServer.Stop()
			<-stopped
		}
	}()

	wg.Wait()

	if a.outboxCancel != nil {
		a.outboxCancel()
	}

	select {
	case <-a.outboxDone:
	case <-ctx.Done():
		log.Println("Outbox dispatcher shutdown timeout", "error", ctx.Err().Error())
	}

	if err := a.eventProducer.Close(); err != nil {
		log.Println("Kafka producer close error", "error", err.Error())
	}

	if err := a.redis.Close(); err != nil {
		log.Println("Redis client close error", "error", err.Error())
	}

	a.db.Close()
}

func SetupDB(user, pwd, host, port, dbName string) (*pgxpool.Pool, error) {
	dbUrl := fmt.Sprintf("postgres://%s:%s@%s:%s/%s", user, pwd, host, port, dbName)

	poolCfg, err := pgxpool.ParseConfig(dbUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to parse db config: %w", err)
	}

	poolCfg.MaxConns = 25
	poolCfg.MinConns = 5
	poolCfg.MaxConnLifetime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create db object: %w", err)
	}

	if err := pool.Ping(context.Background()); err != nil {
		pool.Close()
		return nil, fmt.Errorf("failed to connect to the database: %w", err)
	}

	return pool, nil
}

func SetupRedis(host, port, password string, db int) (*redis.Client, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%s", host, port),
		Password: password,
		DB:       db,
	})

	if err := client.Ping(context.Background()).Err(); err != nil {
		return nil, fmt.Errorf("failed to connect to redis %s:%s: %w", host, port, err)
	}

	return client, nil
}
