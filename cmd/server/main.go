package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/cluster"
	"github.com/GuruProger/trending-topk/internal/config"
	"github.com/GuruProger/trending-topk/internal/consumer"
	"github.com/GuruProger/trending-topk/internal/observability"
	"github.com/GuruProger/trending-topk/internal/storage"

	_ "github.com/GuruProger/trending-topk/internal/metrics"
)

const (
	shutdownTimeout         = 10 * time.Second
	consumerShutdownTimeout = 5 * time.Second
	consumerStopTimeout     = 2 * time.Second
	tracingShutdownTimeout  = 5 * time.Second
	redisPingTimeout        = 3 * time.Second
	snapshotRestoreTimeout  = 3 * time.Second
	snapshotFinalTimeout    = 2 * time.Second
)

// consumerRunner абстрагирует Kafka consumer для тестирования жизненного цикла сервера.
type consumerRunner interface {
	Start(ctx context.Context) error
	Stop() error
}

// appDeps позволяет подменить внешние зависимости в тестах.
type appDeps struct {
	logger       *slog.Logger
	listen       func(network, address string) (net.Listener, error)
	newStorage   func(cfg *config.Config, logger *slog.Logger) (storage.TrendingStorage, func(), error)
	newConsumer  func(cfg *config.Config, store storage.TrendingStorage) consumerRunner
	setupTracing func(ctx context.Context, cfg observability.TracingConfig) (func(context.Context) error, error)
}

func main() {
	cfg := config.Load()
	logger := observability.NewLogger(cfg.Server.LogLevel, os.Stdout)
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, appDeps{logger: logger}); err != nil {
		logger.Error("сервис завершился с ошибкой", "error", err)
		os.Exit(1)
	}
	logger.Info("сервис успешно остановлен")
}

func defaultDeps(logger *slog.Logger) appDeps {
	return appDeps{
		logger:     logger,
		listen:     net.Listen,
		newStorage: buildStorage,
		newConsumer: func(cfg *config.Config, store storage.TrendingStorage) consumerRunner {
			return consumer.NewKafkaConsumer(
				cfg.Kafka.Brokers,
				cfg.Kafka.Topic,
				cfg.Kafka.GroupID,
				cfg.Kafka.StartOffset,
				store,
				buildConsumerOptions(cfg, logger)...,
			)
		},
		setupTracing: observability.SetupTracing,
	}
}

// buildStorage создает локальное (in-process) или Redis-разделяемое хранилище.
// В локальном режиме стоп-лист и анти-бот общие для всех in-process шардов.
// В Redis-режиме проверяется доступность Redis (fail fast при старте) и
// возвращается cleanup для закрытия клиента при graceful shutdown.
func buildStorage(cfg *config.Config, logger *slog.Logger) (storage.TrendingStorage, func(), error) {
	opts := storage.Options{
		CacheTTL:         cfg.Storage.CacheTTL,
		StopListFile:     cfg.Storage.StopListFile,
		MaxQueryLength:   cfg.Storage.MaxQueryLength,
		MaxUniqueQueries: cfg.Storage.MaxUniqueQueries,
		Shards:           cfg.Storage.Shards,
		AntiBot: storage.AntiBotConfig{
			CacheSize:      cfg.Storage.AntiBot.CacheSize,
			MaxTokens:      cfg.Storage.AntiBot.MaxTokens,
			RefillInterval: cfg.Storage.AntiBot.RefillInterval,
			TTL:            cfg.Storage.AntiBot.TTL,
		},
	}

	if cfg.Storage.RedisURL == "" {
		return storage.NewStorage(cfg.Storage.WindowSize, cfg.Storage.BucketSize, opts), func() {}, nil
	}

	redisOpts, err := redis.ParseURL(cfg.Storage.RedisURL)
	if err != nil {
		return nil, nil, fmt.Errorf("разбор REDIS_URL: %w", err)
	}
	client := redis.NewClient(redisOpts)

	pingCtx, cancel := context.WithTimeout(context.Background(), redisPingTimeout)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, nil, fmt.Errorf("подключение к Redis: %w", err)
	}

	stopList := storage.NewRedisStopList(client, cfg.Storage.RedisKeyPrefix, cfg.Storage.RedisStopListSyncInterval)
	antiBot := storage.NewRedisAntiBot(client, cfg.Storage.RedisKeyPrefix, opts.AntiBot)
	store := storage.NewStorageWithDependencies(cfg.Storage.WindowSize, cfg.Storage.BucketSize, opts, storage.Dependencies{
		StopList: stopList,
		AntiBot:  antiBot,
	})

	logger.Info("стоп-лист и анти-бот используют общий Redis",
		"addr", redisOpts.Addr, "prefix", cfg.Storage.RedisKeyPrefix, "shards", cfg.Storage.Shards)

	cleanup := func() {
		if err := client.Close(); err != nil {
			logger.Error("ошибка закрытия Redis-клиента", "error", err)
		}
	}
	return store, cleanup, nil
}

// setupWindowSnapshot включает периодические снапшоты окна в Redis и прогрев
// состояния на старте (если задан REDIS_URL и STORAGE_SNAPSHOT_INTERVAL > 0).
// Возвращает функцию остановки: она дожидается фоновой горутины, делает
// финальный снапшот и закрывает Redis-клиент.
func setupWindowSnapshot(ctx context.Context, cfg *config.Config, store storage.TrendingStorage, logger *slog.Logger) func() {
	noop := func() {}
	if cfg.Storage.RedisURL == "" || cfg.Storage.SnapshotInterval <= 0 {
		return noop
	}
	redisOpts, err := redis.ParseURL(cfg.Storage.RedisURL)
	if err != nil {
		logger.Error("не удалось разобрать REDIS_URL для снапшотов окна", "error", err)
		return noop
	}
	client := redis.NewClient(redisOpts)
	snapStore := storage.NewRedisSnapshotStore(client, cfg.Storage.RedisKeyPrefix, cfg.Storage.ReplicaID, cfg.Storage.SnapshotTTL)
	manager := storage.NewWindowSnapshotManager(store, snapStore, cfg.Storage.SnapshotInterval, logger)

	restoreCtx, cancelRestore := context.WithTimeout(ctx, snapshotRestoreTimeout)
	restored, err := manager.Restore(restoreCtx)
	cancelRestore()
	if err != nil {
		logger.Warn("не удалось восстановить окно из снапшота (fail-open)",
			"key", snapStore.Key(), "error", err)
	} else if restored > 0 {
		logger.Info("окно прогрето из снапшота",
			"key", snapStore.Key(), "queries", restored)
	}

	runCtx, cancelRun := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		manager.Run(runCtx)
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			cancelRun()
			<-done
			finalCtx, cancelFinal := context.WithTimeout(context.Background(), snapshotFinalTimeout)
			defer cancelFinal()
			if err := manager.Snapshot(finalCtx); err != nil {
				logger.Warn("не удалось сохранить финальный снапшот окна (fail-open)", "error", err)
			}
			if err := client.Close(); err != nil {
				logger.Error("ошибка закрытия Redis-клиента снапшотов", "error", err)
			}
		})
	}
}

// buildConsumerOptions настраивает dedup (локальный LRU или Redis при REDIS_URL)
// и DLQ publisher (если KAFKA_DLQ_TOPIC не пуст). KafkaConsumer.Stop закрывает
// принадлежащие ему Redis-клиент и DLQ writer.
func buildConsumerOptions(cfg *config.Config, logger *slog.Logger) []consumer.Option {
	opts := []consumer.Option{consumer.WithDedupCacheSize(cfg.Kafka.DedupCacheSize)}
	if cfg.Storage.RedisURL != "" {
		redisOpts, err := redis.ParseURL(cfg.Storage.RedisURL)
		if err != nil {
			logger.Error("не удалось разобрать REDIS_URL для дедупликации", "error", err)
		} else {
			client := redis.NewClient(redisOpts)
			opts = append(opts, consumer.WithDedupStore(
				consumer.NewRedisDedup(client, cfg.Storage.RedisKeyPrefix, cfg.Kafka.DedupTTL),
			))
			logger.Info("дедупликация event_id использует Redis",
				"addr", redisOpts.Addr, "prefix", cfg.Storage.RedisKeyPrefix, "ttl", cfg.Kafka.DedupTTL.String())
		}
	}
	if cfg.Kafka.DLQTopic != "" {
		opts = append(opts, consumer.WithDLQPublisher(
			consumer.NewKafkaDLQPublisher(cfg.Kafka.Brokers, cfg.Kafka.DLQTopic),
		))
	}
	return opts
}

func normalizeDeps(deps appDeps) appDeps {
	defaults := defaultDeps(deps.logger)
	if deps.logger == nil {
		deps.logger = slog.Default()
		defaults.logger = deps.logger
	}
	if deps.listen == nil {
		deps.listen = defaults.listen
	}
	if deps.newStorage == nil {
		deps.newStorage = defaults.newStorage
	}
	if deps.newConsumer == nil {
		deps.newConsumer = defaults.newConsumer
	}
	if deps.setupTracing == nil {
		deps.setupTracing = defaults.setupTracing
	}
	return deps
}

// run запускает HTTP API и Kafka consumer и блокируется до сигнала отмены,
// ошибки сервера/consumer'а или завершения работы. При выходе выполняет
// graceful shutdown и освобождает ресурсы.
func run(ctx context.Context, cfg *config.Config, deps appDeps) error {
	deps = normalizeDeps(deps)
	logger := deps.logger

	if cfg == nil {
		return errors.New("некорректная конфигурация: конфигурация не задана")
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("некорректная конфигурация: %w", err)
	}

	shutdownTracing, err := deps.setupTracing(ctx, observability.TracingConfig{
		ServiceName: cfg.Observability.ServiceName,
		Endpoint:    cfg.Observability.TracingEndpoint,
		SampleRatio: cfg.Observability.TracingSampleRatio,
	})
	if err != nil {
		return fmt.Errorf("инициализация трейсинга: %w", err)
	}
	if shutdownTracing != nil {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), tracingShutdownTimeout)
			defer cancel()
			if err := shutdownTracing(shutdownCtx); err != nil {
				logger.Error("ошибка остановки трейсинга", "error", err)
			}
		}()
	}

	// Инициализация хранилища (локального или с разделяемым Redis-состоянием).
	store, cleanupStorage, err := deps.newStorage(cfg, logger)
	if err != nil {
		return fmt.Errorf("инициализация хранилища: %w", err)
	}
	if cleanupStorage != nil {
		defer cleanupStorage()
	}

	// Восстановление окна из последнего снапшота до старта consumer'а и
	// периодическое сохранение состояния (fail-open при ошибках Redis).
	stopWindowSnapshot := setupWindowSnapshot(ctx, cfg, store, logger)
	defer stopWindowSnapshot()

	// Настройка HTTP роутера
	r := chi.NewRouter()

	// Порядок middleware важен:
	// RequestID снаружи, чтобы ID был доступен логам, ошибкам и recovery;
	// MetricsMiddleware измеряет полное время обработки бизнес-запросов.
	r.Use(api.RequestID)
	r.Use(api.RequestLogger(logger))
	r.Use(api.Recoverer(logger))
	r.Use(api.CORS(cfg.Server.CORSAllowedOrigin))
	r.Use(api.MetricsMiddleware)
	if cfg.Server.RateLimitRPS > 0 {
		r.Use(api.RateLimit(api.RateLimitConfig{
			RPS:        cfg.Server.RateLimitRPS,
			Burst:      cfg.Server.RateLimitBurst,
			MaxClients: cfg.Server.RateLimitMaxClients,
		}))
		logger.Info("rate limiting API включён",
			"rps", cfg.Server.RateLimitRPS, "burst", cfg.Server.RateLimitBurst,
			"max_clients", cfg.Server.RateLimitMaxClients)
	}
	r.Use(middleware.Timeout(10 * time.Second))

	peerClient, err := buildPeerHTTPClient(
		cfg.Server.InternalTLSCertFile,
		cfg.Server.InternalTLSKeyFile,
		cfg.Server.InternalTLSClientCA,
		cfg.Server.MergeTimeout,
	)
	if err != nil {
		return fmt.Errorf("TLS клиента для пиров: %w", err)
	}
	merger := cluster.NewMerger(store, cluster.Options{
		Peers:   cfg.Server.PeerURLs,
		Timeout: cfg.Server.MergeTimeout,
		Token:   cfg.Server.InternalToken,
		Client:  peerClient,
	})
	if merger.PeerCount() > 0 {
		logger.Info("горизонтальный merge top-K включён",
			"peers", cfg.Server.PeerURLs, "timeout", cfg.Server.MergeTimeout.String())
	}
	handlerOpts := []api.Option{
		api.WithAPITokenRotation(cfg.Server.APIToken, cfg.Server.APITokenPrevious),
		api.WithReadTokenRotation(cfg.Server.APIReadToken, cfg.Server.APIReadTokenPrevious),
		api.WithInternalToken(cfg.Server.InternalToken),
	}
	if readyStore, ok := store.(interface{ Ready(context.Context) error }); ok {
		handlerOpts = append(handlerOpts, api.WithReadinessCheck(readyStore.Ready))
	}
	if merger.PeerCount() > 0 {
		handlerOpts = append(handlerOpts, api.WithGlobalTop(merger))
	}
	handler := api.NewHandler(store, handlerOpts...)
	handler.RegisterRoutes(r)

	// Эндпоинт для Prometheus.
	// promhttp.Handler() автоматически экспортирует все зарегистрированные метрики
	// плюс стандартные Go runtime метрики (goroutines, память, GC).
	r.Handle("/metrics", promhttp.Handler())

	if cfg.Server.EnablePprof {
		handler.RegisterPprof(r)
	}

	var root http.Handler = r
	if cfg.Observability.TracingEndpoint != "" {
		root = otelhttp.NewHandler(r, "http.server", otelhttp.WithSpanNameFormatter(
			func(operation string, req *http.Request) string {
				return operation + " " + req.Method
			},
		))
	}

	// Сначала занимаем порт, чтобы не запускать consumer при ошибке Listen.
	ln, err := deps.listen("tcp", ":"+cfg.Server.Port)
	if err != nil {
		return fmt.Errorf("HTTP сервер: %w", err)
	}

	// Отдельный internal-listener для /internal/top (и /health): публичный
	// порт его не обслуживает. Опционально TLS/mTLS через INTERNAL_TLS_*.
	var (
		internalLn     net.Listener
		internalServer *http.Server
	)
	if cfg.Server.InternalPort != "" {
		internalTLS, tlsErr := buildInternalServerTLSConfig(
			cfg.Server.InternalTLSCertFile,
			cfg.Server.InternalTLSKeyFile,
			cfg.Server.InternalTLSClientCA,
		)
		if tlsErr != nil {
			_ = ln.Close()
			return fmt.Errorf("TLS internal-listener: %w", tlsErr)
		}
		internalLn, err = deps.listen("tcp", ":"+cfg.Server.InternalPort)
		if err != nil {
			_ = ln.Close()
			return fmt.Errorf("internal HTTP сервер: %w", err)
		}
		if internalTLS != nil {
			internalLn = tls.NewListener(internalLn, internalTLS)
		}
		ir := chi.NewRouter()
		ir.Use(api.RequestID)
		ir.Use(api.RequestLogger(logger))
		ir.Use(api.Recoverer(logger))
		ir.Use(middleware.Timeout(5 * time.Second))
		handler.RegisterInternalRoutes(ir)
		internalServer = &http.Server{
			Addr:              ":" + cfg.Server.InternalPort,
			Handler:           ir,
			ReadTimeout:       5 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      10 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		logger.Info("internal HTTP сервер настроен",
			"port", cfg.Server.InternalPort, "tls", internalTLS != nil,
			"mtls", cfg.Server.InternalTLSClientCA != "")
	}

	runner := deps.newConsumer(cfg, store)

	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	defer cancelConsumer()

	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- runner.Start(consumerCtx)
	}()

	server := &http.Server{
		Addr:              ":" + cfg.Server.Port,
		Handler:           root,
		ReadTimeout:       5 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Ошибку HTTP-сервера возвращаем из run(), а не роняем процесс из горутины,
	// чтобы успеть корректно остановить consumer.
	type serveResult struct {
		name string
		err  error
	}
	serverErr := make(chan serveResult, 2)
	go func() {
		logger.Info("HTTP сервер запущен", "port", cfg.Server.Port)
		err := server.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serverErr <- serveResult{name: "HTTP сервер", err: err}
	}()
	if internalServer != nil {
		go func() {
			logger.Info("internal HTTP сервер запущен", "port", cfg.Server.InternalPort)
			err := internalServer.Serve(internalLn)
			if errors.Is(err, http.ErrServerClosed) {
				err = nil
			}
			serverErr <- serveResult{name: "internal HTTP сервер", err: err}
		}()
	}

	var runErr error
	consumerExited := false

	handleConsumerResult := func(err error) {
		if err != nil {
			logger.Error("Kafka consumer завершился с ошибкой", "error", err)
			if runErr == nil {
				runErr = fmt.Errorf("kafka consumer: %w", err)
			}
			return
		}
		// Если consumer завершился сам, без отмены контекста, это неожиданная остановка.
		if consumerCtx.Err() == nil {
			logger.Error("Kafka consumer неожиданно остановился")
			if runErr == nil {
				runErr = errors.New("kafka consumer неожиданно остановился")
			}
		}
	}

	select {
	case <-ctx.Done():
		logger.Info("получен сигнал завершения, начинаем graceful shutdown")
	case res := <-serverErr:
		if res.err != nil {
			runErr = fmt.Errorf("%s: %w", res.name, res.err)
		} else {
			runErr = errors.New(res.name + " неожиданно остановлен")
		}
		logger.Error("HTTP сервер завершился", "name", res.name, "error", runErr)
	case err := <-consumerDone:
		consumerExited = true
		handleConsumerResult(err)
	}

	// Останавливаем приём новых HTTP-запросов и Kafka consumer параллельно.
	cancelConsumer()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()

	var (
		shutdownErr         error
		internalShutdownErr error
		wg                  sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		shutdownErr = server.Shutdown(shutdownCtx)
	}()
	if internalServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			internalShutdownErr = internalServer.Shutdown(shutdownCtx)
		}()
	}

	if !consumerExited {
		select {
		case err := <-consumerDone:
			consumerExited = true
			handleConsumerResult(err)
		case <-time.After(consumerShutdownTimeout):
			logger.Warn("Kafka consumer не завершился вовремя, закрываем reader принудительно",
				"timeout", consumerShutdownTimeout.String())
		}
	}

	if err := runner.Stop(); err != nil {
		logger.Error("ошибка остановки Kafka consumer", "error", err)
		if runErr == nil {
			runErr = fmt.Errorf("остановка kafka consumer: %w", err)
		}
	}

	if !consumerExited {
		select {
		case err := <-consumerDone:
			handleConsumerResult(err)
		case <-time.After(consumerStopTimeout):
			logger.Error("Kafka consumer не завершился после закрытия reader")
		}
	}

	wg.Wait()
	if shutdownErr != nil {
		logger.Error("ошибка остановки HTTP сервера", "error", shutdownErr)
		if runErr == nil {
			runErr = fmt.Errorf("HTTP shutdown: %w", shutdownErr)
		}
	}
	if internalShutdownErr != nil {
		logger.Error("ошибка остановки internal HTTP сервера", "error", internalShutdownErr)
		if runErr == nil {
			runErr = fmt.Errorf("internal HTTP shutdown: %w", internalShutdownErr)
		}
	}

	logger.Info("сервер успешно остановлен")
	return runErr
}
