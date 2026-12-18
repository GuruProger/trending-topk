package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/GuruProger/trending-topk/internal/api"
	"github.com/GuruProger/trending-topk/internal/config"
	"github.com/GuruProger/trending-topk/internal/consumer"
	"github.com/GuruProger/trending-topk/internal/storage"

	_ "github.com/GuruProger/trending-topk/internal/metrics"
)

func main() {
	if err := run(); err != nil {
		log.Fatalf("Ошибка работы сервиса: %v", err)
	}
}

func run() error {
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("некорректная конфигурация: %w", err)
	}

	// Инициализация хранилища
	store := storage.NewStorage(cfg.Storage.WindowSize, cfg.Storage.BucketSize, storage.Options{
		CacheTTL:     cfg.Storage.CacheTTL,
		StopListFile: cfg.Storage.StopListFile,
		AntiBot: storage.AntiBotConfig{
			CacheSize:      cfg.Storage.AntiBot.CacheSize,
			MaxTokens:      cfg.Storage.AntiBot.MaxTokens,
			RefillInterval: cfg.Storage.AntiBot.RefillInterval,
			TTL:            cfg.Storage.AntiBot.TTL,
		},
	})

	// Инициализация Kafka consumer
	kafkaConsumer := consumer.NewKafkaConsumer(
		cfg.Kafka.Brokers,
		cfg.Kafka.Topic,
		cfg.Kafka.GroupID,
		cfg.Kafka.StartOffset,
		store,
		consumer.WithDedupCacheSize(cfg.Kafka.DedupCacheSize),
	)

	// Настройка HTTP роутера
	r := chi.NewRouter()

	// Порядок middleware важен
	// MetricsMiddleware ставится первым (самым внешним),
	// чтобы замерять полное время ответа сервера, включая все нижележащие слои.
	r.Use(api.MetricsMiddleware)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(10 * time.Second))

	handler := api.NewHandler(store, api.WithAPIToken(cfg.Server.APIToken))
	handler.RegisterRoutes(r)

	// Эндпоинт для Prometheus.
	// promhttp.Handler() автоматически экспортирует все зарегистрированные метрики
	// плюс стандартные Go runtime метрики (goroutines, память, GC).
	r.Handle("/metrics", promhttp.Handler())

	server := &http.Server{
		Addr:         ":" + cfg.Server.Port,
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	// Контекст отменяется по SIGINT/SIGTERM, запуская graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	defer cancelConsumer()

	consumerDone := make(chan error, 1)
	go func() {
		consumerDone <- kafkaConsumer.Start(consumerCtx)
	}()

	// Ошибку HTTP-сервера возвращаем из run(), а не роняем процесс из горутины
	// через log.Fatalf, чтобы успеть корректно остановить consumer.
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("HTTP сервер запущен на порту %s", cfg.Server.Port)
		err := server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serverErr <- err
	}()

	var runErr error
	select {
	case <-ctx.Done():
		log.Println("Получен сигнал завершения, начинаем graceful shutdown...")
	case err := <-serverErr:
		if err != nil {
			runErr = fmt.Errorf("HTTP сервер: %w", err)
		} else {
			runErr = errors.New("HTTP сервер неожиданно остановлен")
		}
		log.Printf("%v", runErr)
	}

	// Останавливаем приём новых HTTP-запросов и Kafka consumer параллельно.
	cancelConsumer()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	var (
		shutdownErr error
		wg          sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		shutdownErr = server.Shutdown(shutdownCtx)
	}()

	consumerStopped := false
	select {
	case err := <-consumerDone:
		consumerStopped = true
		if err != nil {
			log.Printf("Kafka consumer ошибка: %v", err)
			if runErr == nil {
				runErr = fmt.Errorf("kafka consumer: %w", err)
			}
		}
	case <-time.After(5 * time.Second):
		log.Println("Kafka consumer не завершился за 5с, закрываем reader принудительно")
	}

	if err := kafkaConsumer.Stop(); err != nil {
		log.Printf("Ошибка остановки Kafka consumer: %v", err)
	}
	if !consumerStopped {
		select {
		case err := <-consumerDone:
			if err != nil {
				log.Printf("Kafka consumer ошибка: %v", err)
				if runErr == nil {
					runErr = fmt.Errorf("kafka consumer: %w", err)
				}
			}
		case <-time.After(2 * time.Second):
			log.Println("Kafka consumer не завершился после закрытия reader")
		}
	}

	wg.Wait()
	if shutdownErr != nil {
		log.Printf("Ошибка при остановке сервера: %v", shutdownErr)
		if runErr == nil {
			runErr = fmt.Errorf("HTTP shutdown: %w", shutdownErr)
		}
	}

	log.Println("Сервер успешно остановлен")
	return runErr
}
