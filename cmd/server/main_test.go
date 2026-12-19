package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/GuruProger/trending-topk/internal/config"
	"github.com/GuruProger/trending-topk/internal/consumer"
	"github.com/GuruProger/trending-topk/internal/models"
	"github.com/GuruProger/trending-topk/internal/observability"
	"github.com/GuruProger/trending-topk/internal/storage"
)

type fakeConsumer struct {
	started   chan struct{}
	startFunc func(context.Context) error
	stopErr   error
	stopCalls atomic.Int32
}

func newFakeConsumer(startFn func(context.Context) error) *fakeConsumer {
	return &fakeConsumer{
		started:   make(chan struct{}),
		startFunc: startFn,
	}
}

func (c *fakeConsumer) Start(ctx context.Context) error {
	close(c.started)
	if c.startFunc != nil {
		return c.startFunc(ctx)
	}
	<-ctx.Done()
	return nil
}

func (c *fakeConsumer) Stop() error {
	c.stopCalls.Add(1)
	return c.stopErr
}

type failingListener struct {
	err error
}

func (l failingListener) Accept() (net.Conn, error) { return nil, l.err }
func (l failingListener) Close() error              { return nil }
func (l failingListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0}
}

func discardLogger() *slog.Logger {
	return observability.NewLogger("error", io.Discard)
}

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	return &config.Config{
		Server: config.ServerConfig{
			Port:                "8080",
			CORSAllowedOrigin:   "*",
			LogLevel:            "error",
			MergeTimeout:        2 * time.Second,
			RateLimitBurst:      200,
			RateLimitMaxClients: 10000,
		},
		Kafka: config.KafkaConfig{
			Brokers:        []string{"localhost:9092"},
			Topic:          "search_events",
			GroupID:        "test-group",
			StartOffset:    -2,
			DedupCacheSize: 1000,
			DedupTTL:       time.Hour,
			DLQTopic:       "search_events_dlq",
		},
		Storage: config.StorageConfig{
			WindowSize:                5 * time.Minute,
			BucketSize:                time.Second,
			CacheTTL:                  500 * time.Millisecond,
			StopListFile:              filepath.Join(t.TempDir(), "stoplist.json"),
			MaxQueryLength:            256,
			MaxUniqueQueries:          100000,
			Shards:                    1,
			RedisKeyPrefix:            "trending-topk",
			RedisStopListSyncInterval: time.Second,
			SnapshotInterval:          10 * time.Second,
			SnapshotTTL:               15 * time.Minute,
			ReplicaID:                 "test-replica",
			AntiBot: config.AntiBotConfig{
				CacheSize:      1000,
				MaxTokens:      3,
				RefillInterval: 2 * time.Second,
				TTL:            5 * time.Minute,
			},
		},
		Observability: config.ObservabilityConfig{
			ServiceName:        "test-service",
			TracingEndpoint:    "",
			TracingSampleRatio: 1,
		},
	}
}

func startRunWithListener(t *testing.T, cfg *config.Config, deps appDeps) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()

	deps.listen = func(network, address string) (net.Listener, error) {
		return ln, nil
	}
	if deps.logger == nil {
		deps.logger = discardLogger()
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, cfg, deps)
	}()
	t.Cleanup(cancel)
	return addr, cancel, errCh
}

func waitHealth(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{Timeout: 300 * time.Millisecond}
	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/health")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
			lastErr = errors.New(resp.Status)
		} else {
			lastErr = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("сервер не стал доступен по %s: %v", addr, lastErr)
}

func waitRunResult(t *testing.T, errCh <-chan error) error {
	t.Helper()
	select {
	case err := <-errCh:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("run не завершился за 5с")
		return nil
	}
}

func doHTTP(t *testing.T, method, url, body, auth string, headers map[string]string) (*http.Response, string) {
	t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, bodyReader)
	require.NoError(t, err)
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	require.NoError(t, err)
	return resp, string(data)
}

func TestRun_GracefulShutdown(t *testing.T) {
	cfg := testConfig(t)
	fc := newFakeConsumer(nil)

	addr, cancel, errCh := startRunWithListener(t, cfg, appDeps{
		logger:      discardLogger(),
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})

	waitHealth(t, addr)
	select {
	case <-fc.started:
	default:
		t.Fatal("consumer не был запущен")
	}

	// Ответ содержит сгенерированный X-Request-ID.
	resp, _ := doHTTP(t, http.MethodGet, "http://"+addr+"/health", "", "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.NotEmpty(t, resp.Header.Get("X-Request-ID"))

	cancel()
	require.NoError(t, waitRunResult(t, errCh))
	assert.Equal(t, int32(1), fc.stopCalls.Load())
}

func TestRun_ServerError(t *testing.T) {
	cfg := testConfig(t)
	sentinel := errors.New("accept failed")
	fc := newFakeConsumer(nil)

	err := run(context.Background(), cfg, appDeps{
		logger:      discardLogger(),
		listen:      func(string, string) (net.Listener, error) { return failingListener{err: sentinel}, nil },
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "HTTP сервер")
	assert.Equal(t, int32(1), fc.stopCalls.Load())
}

func TestRun_ListenErrorDoesNotStartConsumer(t *testing.T) {
	cfg := testConfig(t)
	sentinel := errors.New("port in use")
	var consumerCreated atomic.Bool

	err := run(context.Background(), cfg, appDeps{
		logger: discardLogger(),
		listen: func(string, string) (net.Listener, error) { return nil, sentinel },
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner {
			consumerCreated.Store(true)
			return newFakeConsumer(nil)
		},
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "HTTP сервер")
	assert.False(t, consumerCreated.Load())
}

func TestRun_InvalidConfigDoesNotStartResources(t *testing.T) {
	cfg := testConfig(t)
	cfg.Server.Port = "not-a-port"

	var listenCalled, consumerCalled atomic.Bool
	deps := appDeps{
		logger: discardLogger(),
		listen: func(string, string) (net.Listener, error) {
			listenCalled.Store(true)
			return nil, errors.New("unexpected")
		},
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner {
			consumerCalled.Store(true)
			return newFakeConsumer(nil)
		},
	}

	err := run(context.Background(), cfg, deps)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "некорректная конфигурация")
	assert.False(t, listenCalled.Load())
	assert.False(t, consumerCalled.Load())

	err = run(context.Background(), nil, deps)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "некорректная конфигурация")
}

func TestRun_TracingSetupError(t *testing.T) {
	cfg := testConfig(t)
	cfg.Observability.TracingEndpoint = "http://collector.example:4318"
	sentinel := errors.New("exporter init failed")
	var listenCalled atomic.Bool

	err := run(context.Background(), cfg, appDeps{
		logger: discardLogger(),
		listen: func(string, string) (net.Listener, error) {
			listenCalled.Store(true)
			return nil, errors.New("unexpected")
		},
		setupTracing: func(context.Context, observability.TracingConfig) (func(context.Context) error, error) {
			return nil, sentinel
		},
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "инициализация трейсинга")
	assert.False(t, listenCalled.Load())
}

func TestRun_ConsumerUnexpectedError(t *testing.T) {
	cfg := testConfig(t)
	sentinel := errors.New("kafka read failed")
	fc := newFakeConsumer(func(context.Context) error { return sentinel })

	addr, _, errCh := startRunWithListener(t, cfg, appDeps{
		logger:      discardLogger(),
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})
	_ = addr

	err := waitRunResult(t, errCh)
	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "kafka consumer")
	assert.Equal(t, int32(1), fc.stopCalls.Load())
}

func TestRun_ConsumerStopError(t *testing.T) {
	cfg := testConfig(t)
	sentinel := errors.New("close reader failed")
	fc := newFakeConsumer(nil)
	fc.stopErr = sentinel

	addr, cancel, errCh := startRunWithListener(t, cfg, appDeps{
		logger:      discardLogger(),
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
	})
	waitHealth(t, addr)
	cancel()

	err := waitRunResult(t, errCh)
	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "остановка kafka consumer")
}

func TestRun_FullWiring(t *testing.T) {
	cfg := testConfig(t)
	cfg.Server.APIToken = "write-new"
	cfg.Server.APITokenPrevious = "write-old"
	cfg.Server.APIReadToken = "read-new"
	cfg.Server.APIReadTokenPrevious = "read-old"
	cfg.Server.CORSAllowedOrigin = "https://app.example"
	cfg.Server.EnablePprof = true
	cfg.Observability.ServiceName = "trending-test"
	cfg.Observability.TracingEndpoint = "http://collector.example:4318"
	cfg.Observability.TracingSampleRatio = 0.25

	fc := newFakeConsumer(nil)
	var (
		gotTracingCfg     observability.TracingConfig
		shutdownCalled    atomic.Bool
		storageCleanupRan atomic.Bool
	)
	addr, cancel, errCh := startRunWithListener(t, cfg, appDeps{
		logger: discardLogger(),
		newStorage: func(cfg *config.Config, logger *slog.Logger) (storage.TrendingStorage, func(), error) {
			store, cleanup, err := buildStorage(cfg, logger)
			if err != nil {
				return nil, nil, err
			}
			return store, func() {
				storageCleanupRan.Store(true)
				cleanup()
			}, nil
		},
		newConsumer: func(*config.Config, storage.TrendingStorage) consumerRunner { return fc },
		setupTracing: func(_ context.Context, tracingCfg observability.TracingConfig) (func(context.Context) error, error) {
			gotTracingCfg = tracingCfg
			return func(context.Context) error {
				shutdownCalled.Store(true)
				return nil
			}, nil
		},
	})
	waitHealth(t, addr)
	base := "http://" + addr

	// CORS + request ID на бизнес-эндпоинте.
	resp, _ := doHTTP(t, http.MethodGet, base+"/api/v1/trending?limit=5", "", "", map[string]string{
		"Origin": "https://app.example",
	})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, "https://app.example", resp.Header.Get("Access-Control-Allow-Origin"))
	assert.NotEmpty(t, resp.Header.Get("X-Request-ID"))

	// Read-роль защищает GET стоп-листа и принимает предыдущий токен.
	resp, _ = doHTTP(t, http.MethodGet, base+"/api/v1/stoplist/", "", "", nil)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	resp, _ = doHTTP(t, http.MethodGet, base+"/api/v1/stoplist/", "", "Bearer read-old", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// Write-ротация принимает предыдущий write-токен.
	resp, _ = doHTTP(t, http.MethodPost, base+"/api/v1/stoplist/", `{"word":"spam"}`, "Bearer write-old", nil)
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	// pprof доступен только с write-токеном.
	resp, _ = doHTTP(t, http.MethodGet, base+"/debug/pprof/", "", "", nil)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	resp, body := doHTTP(t, http.MethodGet, base+"/debug/pprof/", "", "Bearer write-new", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Contains(t, body, "pprof")

	cancel()
	require.NoError(t, waitRunResult(t, errCh))
	assert.Equal(t, int32(1), fc.stopCalls.Load())
	assert.True(t, shutdownCalled.Load())
	assert.True(t, storageCleanupRan.Load())
	assert.Equal(t, observability.TracingConfig{
		ServiceName: "trending-test",
		Endpoint:    "http://collector.example:4318",
		SampleRatio: 0.25,
	}, gotTracingCfg)
}

func TestBuildStorage_LocalSharded(t *testing.T) {
	cfg := testConfig(t)
	cfg.Storage.Shards = 4

	store, cleanup, err := buildStorage(cfg, discardLogger())
	require.NoError(t, err)
	require.NotNil(t, store)
	require.NotNil(t, cleanup)
	t.Cleanup(cleanup)

	require.NoError(t, store.GetStopList().Add("spam"))
	now := time.Now().UnixMilli()
	for i, q := range []string{"iphone", "samsung", "pixel", "macbook"} {
		store.Add(models.SearchEvent{Query: q, Timestamp: now, UserID: "", EventID: "e" + string(rune('a'+i))})
	}

	top := store.GetTop(10)
	require.Len(t, top, 4)
	assert.Len(t, store.GetTopEntries(10), 4)
	assert.True(t, store.GetStopList().IsBlocked("spam"))
}

func TestBuildStorage_Redis(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := testConfig(t)
	cfg.Storage.RedisURL = "redis://" + mr.Addr() + "/0"
	cfg.Storage.RedisKeyPrefix = "it-prefix"
	cfg.Storage.Shards = 4
	cfg.Storage.WindowSize = time.Minute
	cfg.Storage.BucketSize = time.Second

	store, cleanup, err := buildStorage(cfg, discardLogger())
	require.NoError(t, err)
	require.NotNil(t, store)
	t.Cleanup(cleanup)

	require.NoError(t, store.GetStopList().Add("casino"))
	assert.True(t, mr.Exists("it-prefix:stoplist:words"))
	assert.True(t, store.GetStopList().IsBlocked("casino"))

	store.Add(models.SearchEvent{
		Query:     "iphone",
		Timestamp: time.Now().UnixMilli(),
		UserID:    "user-redis",
	})
	assert.True(t, mr.Exists("it-prefix:stoplist:words"))
	var antiBotKeys int
	for _, key := range mr.Keys() {
		if strings.HasPrefix(key, "it-prefix:antibot:") {
			antiBotKeys++
		}
	}
	assert.Equal(t, 1, antiBotKeys, "анти-бот в Redis-режиме пишет ключ по паре user_id+query")
	assert.Equal(t, []string{"iphone"}, store.GetTop(10))
}

func TestBuildStorage_RedisPingFailure(t *testing.T) {
	mr := miniredis.RunT(t)
	addr := mr.Addr()
	mr.Close()

	cfg := testConfig(t)
	cfg.Storage.RedisURL = "redis://" + addr + "/0"

	store, cleanup, err := buildStorage(cfg, discardLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Redis")
	assert.Nil(t, store)
	assert.Nil(t, cleanup)
}

func TestRun_StorageInitError(t *testing.T) {
	cfg := testConfig(t)
	sentinel := errors.New("redis unavailable")
	var listenCalled atomic.Bool

	err := run(context.Background(), cfg, appDeps{
		logger: discardLogger(),
		newStorage: func(*config.Config, *slog.Logger) (storage.TrendingStorage, func(), error) {
			return nil, nil, sentinel
		},
		listen: func(string, string) (net.Listener, error) {
			listenCalled.Store(true)
			return nil, errors.New("unexpected")
		},
	})

	require.Error(t, err)
	assert.ErrorIs(t, err, sentinel)
	assert.Contains(t, err.Error(), "инициализация хранилища")
	assert.False(t, listenCalled.Load())
}

func TestBuildConsumerOptions_WithRedisAndDLQ(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := testConfig(t)
	cfg.Storage.RedisURL = "redis://" + mr.Addr() + "/0"
	cfg.Storage.RedisKeyPrefix = "opt-prefix"
	cfg.Kafka.DLQTopic = "dlq-topic"

	opts := buildConsumerOptions(cfg, discardLogger())
	assert.Len(t, opts, 3, "local dedup fallback + Redis dedup + DLQ")

	store := storage.NewRingBufferStorage(5*time.Minute, time.Second)
	runner := consumer.NewKafkaConsumer(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, cfg.Kafka.StartOffset, store, opts...)
	require.NotNil(t, runner)
	t.Cleanup(func() { _ = runner.Stop() })
}

func TestBuildConsumerOptions_LocalNoDLQ(t *testing.T) {
	cfg := testConfig(t)
	cfg.Storage.RedisURL = ""
	cfg.Kafka.DLQTopic = ""

	opts := buildConsumerOptions(cfg, discardLogger())
	assert.Len(t, opts, 1)
}
